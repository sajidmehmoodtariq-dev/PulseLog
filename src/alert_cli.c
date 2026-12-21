/*
 * alert_cli.c - PulseLog Phase 2 Alert Engine (Cooldown Rate-Limiter) & Simple CLI
 * Assigned to: Adeel Masih
 *
 * Phase 2 Scope:
 *   1. Read AlertMsg structs from alert_pipe_read_fd (alert_fd[0]).
 *   2. Enforce a 3-second per-service cooldown using sem_wait(alert_sem) and
 *      clock_gettime(CLOCK_MONOTONIC, ...), counting suppressed duplicates and
 *      writing approved alerts to alerts.log.
 *   3. Provide a simple non-blocking text CLI supporting: stats, quit.
 */

#include "shared_defs.h"
#include <sys/select.h>

#define MAX_TRACKED_SERVICES 16

typedef struct {
    char            service[MAX_SOURCE_LEN];
    struct timespec last_alert_mono;
    int             has_alerted;
} ServiceCooldown;

static ServiceCooldown g_cooldowns[MAX_TRACKED_SERVICES];
static int             g_cooldown_count    = 0;
static uint64_t        g_suppressed_alerts = 0;

static void extract_service_name(const AlertMsg *alert, char *out, size_t out_sz) {
    const char *marker = strstr(alert->summary, "from ");
    if (marker != NULL) {
        snprintf(out, out_sz, "%s", marker + 5);
    } else {
        snprintf(out, out_sz, "worker-%d", (int)alert->worker_pid);
    }
}

static ServiceCooldown *get_service_cooldown(const char *service) {
    for (int i = 0; i < g_cooldown_count; i++) {
        if (strcmp(g_cooldowns[i].service, service) == 0) {
            return &g_cooldowns[i];
        }
    }
    if (g_cooldown_count < MAX_TRACKED_SERVICES) {
        ServiceCooldown *slot = &g_cooldowns[g_cooldown_count++];
        memset(slot, 0, sizeof(*slot));
        snprintf(slot->service, sizeof(slot->service), "%s", service);
        return slot;
    }
    return &g_cooldowns[0];
}

int write_alert_with_cooldown(SharedState *state, sem_t *alert_sem, const AlertMsg *alert) {
    while (sem_wait(alert_sem) == -1) {
        if (errno == EINTR) {
            if (!state->metrics.running) {
                return -1;
            }
            continue;
        }
        perror("sem_wait(alert_sem)");
        return -1;
    }

    struct timespec now_mono;
    if (clock_gettime(CLOCK_MONOTONIC, &now_mono) == -1) {
        perror("clock_gettime(CLOCK_MONOTONIC)");
        sem_post(alert_sem);
        return -1;
    }

    char service[MAX_SOURCE_LEN];
    extract_service_name(alert, service, sizeof(service));
    ServiceCooldown *cd = get_service_cooldown(service);

    if (cd->has_alerted) {
        double elapsed = (double)(now_mono.tv_sec - cd->last_alert_mono.tv_sec) +
                         (double)(now_mono.tv_nsec - cd->last_alert_mono.tv_nsec) / 1e9;
        if (elapsed < (double)ALERT_COOLDOWN_SEC) {
            g_suppressed_alerts++;
            sem_post(alert_sem);
            return 0;
        }
    }

    cd->last_alert_mono = now_mono;
    cd->has_alerted = 1;

    int fd = open(ALERTS_LOG_PATH, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd == -1) {
        perror("open(alerts.log)");
        sem_post(alert_sem);
        return -1;
    }

    struct tm tm_info;
    localtime_r(&alert->timestamp.tv_sec, &tm_info);
    char time_buf[32];
    strftime(time_buf, sizeof(time_buf), "%Y-%m-%d %H:%M:%S", &tm_info);

    const char *sev = (alert->severity == LOG_CRIT) ? "CRIT" : "ERROR";
    char line[MAX_LOG_LINE + 128];
    int len = snprintf(line, sizeof(line),
                       "[%s.%03ld] [ALERT:%-5s] [service=%s] %s\n",
                       time_buf,
                       alert->timestamp.tv_nsec / 1000000L,
                       sev,
                       service,
                       alert->summary);

    if (len > 0) {
        size_t to_write = (size_t)len;
        if (to_write >= sizeof(line)) {
            to_write = sizeof(line) - 1;
        }
        if (write(fd, line, to_write) == -1) {
            perror("write(alerts.log)");
        }
    }

    if (close(fd) == -1) {
        perror("close(alerts.log)");
    }

    if (state->metrics.sync_enabled) {
        if (pthread_mutex_lock(&state->metrics_mutex) == 0) {
            state->metrics.total_alerts++;
            pthread_mutex_unlock(&state->metrics_mutex);
        }
    } else {
        state->metrics.total_alerts++;
    }

    if (sem_post(alert_sem) == -1) {
        perror("sem_post(alert_sem)");
        return -1;
    }

    return 1;
}

void render_dashboard(SharedState *state, const AlertMsg *last_alert) {
    (void)last_alert;
    printf("[Stats] produced=%lu consumed=%lu errors=%lu alerts=%lu suppressed=%lu rotations=%lu buffer=%d/%d\n",
           (unsigned long)state->metrics.total_produced,
           (unsigned long)state->metrics.total_consumed,
           (unsigned long)state->metrics.total_errors,
           (unsigned long)state->metrics.total_alerts,
           (unsigned long)g_suppressed_alerts,
           (unsigned long)state->metrics.rotations_count,
           state->ring.count,
           BUFFER_SIZE);
    fflush(stdout);
}

void process_cli_command(SharedState *state, const char *cmd) {
    if (strcmp(cmd, "stats") == 0) {
        render_dashboard(state, NULL);
    } else if (strcmp(cmd, "quit") == 0) {
        printf("[Alert/CLI] Initiating shutdown...\n");
        state->metrics.running = 0;
        if (pthread_mutex_lock(&state->ring.mutex) == 0) {
            pthread_cond_broadcast(&state->ring.not_full);
            pthread_cond_broadcast(&state->ring.not_empty);
            pthread_mutex_unlock(&state->ring.mutex);
        }
    } else if (cmd[0] != '\0') {
        printf("[Alert/CLI] Unknown command '%s'. Use: stats | quit\n", cmd);
        fflush(stdout);
    }
}

void run_alert_cli_process(SharedState *state, int alert_pipe_read_fd, sem_t *alert_sem) {
    int stdin_open = 1;
    int pipe_open = 1;

    printf("[Alert/CLI %d] Phase 2 Alert Engine ready. Commands: stats | quit\n",
           (int)getpid());
    fflush(stdout);

    while (state->metrics.running) {
        fd_set readfds;
        FD_ZERO(&readfds);
        int max_fd = -1;

        if (pipe_open) {
            FD_SET(alert_pipe_read_fd, &readfds);
            if (alert_pipe_read_fd > max_fd) {
                max_fd = alert_pipe_read_fd;
            }
        }
        if (stdin_open) {
            FD_SET(STDIN_FILENO, &readfds);
            if (STDIN_FILENO > max_fd) {
                max_fd = STDIN_FILENO;
            }
        }

        if (max_fd == -1) {
            struct timespec ts = {0, 200000000L};
            nanosleep(&ts, NULL);
            continue;
        }

        struct timeval tv = {0, 500000};
        int ready = select(max_fd + 1, &readfds, NULL, NULL, &tv);
        if (ready == -1) {
            if (errno == EINTR) {
                continue;
            }
            perror("select(alert_cli)");
            break;
        }

        if (pipe_open && FD_ISSET(alert_pipe_read_fd, &readfds)) {
            AlertMsg incoming;
            ssize_t n = read(alert_pipe_read_fd, &incoming, sizeof(incoming));
            if (n == (ssize_t)sizeof(incoming)) {
                int written = write_alert_with_cooldown(state, alert_sem, &incoming);
                if (written == 1) {
                    printf("[ALERT] %s\n", incoming.summary);
                    fflush(stdout);
                }
            } else if (n == 0) {
                pipe_open = 0;
            } else if (n == -1 && errno != EINTR) {
                perror("read(alert_pipe)");
                pipe_open = 0;
            }
        }

        if (stdin_open && FD_ISSET(STDIN_FILENO, &readfds)) {
            char cmd_buf[64];
            ssize_t n = read(STDIN_FILENO, cmd_buf, sizeof(cmd_buf) - 1);
            if (n > 0) {
                cmd_buf[n] = '\0';
                size_t len = strlen(cmd_buf);
                while (len > 0 && (cmd_buf[len - 1] == '\n' ||
                                   cmd_buf[len - 1] == '\r' ||
                                   cmd_buf[len - 1] == ' ')) {
                    cmd_buf[--len] = '\0';
                }
                process_cli_command(state, cmd_buf);
            } else if (n == 0) {
                stdin_open = 0;
            } else if (errno != EINTR) {
                perror("read(stdin)");
                stdin_open = 0;
            }
        }
    }
}
