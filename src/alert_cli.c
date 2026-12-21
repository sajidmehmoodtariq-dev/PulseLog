/*
 * alert_cli.c - Alert Engine (Rate-Limiter) & Non-Blocking ANSI CLI Dashboard
 * Assigned to: Adeel Masih
 *
 * Responsibilities:
 *   1. Read AlertMsg structs from alert_pipe_read_fd (alert_fd[0]).
 *   2. Enforce a 3-second per-service cooldown using sem_wait(alert_sem) and
 *      clock_gettime(CLOCK_MONOTONIC, ...), counting suppressed duplicates and
 *      persisting approved alerts to alerts.log.
 *   3. Monitor STDIN_FILENO and alert_pipe_read_fd concurrently with select().
 *   4. Render a live ANSI terminal dashboard (buffer occupancy bar, throughput/sec,
 *      worker PIDs, severity/error metrics, suppressed alerts) and handle
 *      commands: pause, resume, spike, flush, stats, quit.
 */

#include "shared_defs.h"
#include <sys/select.h>

#define MAX_TRACKED_SERVICES 16
#define MAX_TRACKED_WORKERS  8

typedef struct {
    char            service[MAX_SOURCE_LEN];
    struct timespec last_alert_mono;
    int             has_alerted;
} ServiceCooldown;

/* Module-local telemetry displayed on the ANSI dashboard */
static ServiceCooldown g_cooldowns[MAX_TRACKED_SERVICES];
static int             g_cooldown_count   = 0;
static uint64_t        g_suppressed_alerts = 0;
static pid_t           g_seen_workers[MAX_TRACKED_WORKERS];
static int             g_seen_worker_count = 0;
static double          g_throughput_per_sec = 0.0;
static char            g_status_msg[128]  = "Ready. Type a command and press Enter.";

/*
 * Extract the originating service name from AlertMsg::summary ("... from <svc>").
 */
static void extract_service_name(const AlertMsg *alert, char *out, size_t out_sz) {
    const char *marker = strstr(alert->summary, "from ");
    if (marker != NULL) {
        snprintf(out, out_sz, "%s", marker + 5);
    } else {
        snprintf(out, out_sz, "worker-%d", (int)alert->worker_pid);
    }
}

/*
 * Record distinct worker PIDs observed via AlertMsg for dashboard display.
 */
static void track_worker_pid(pid_t pid) {
    for (int i = 0; i < g_seen_worker_count; i++) {
        if (g_seen_workers[i] == pid) {
            return;
        }
    }
    if (g_seen_worker_count < MAX_TRACKED_WORKERS) {
        g_seen_workers[g_seen_worker_count++] = pid;
    }
}

/*
 * Find or allocate a per-service cooldown slot.
 */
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

/*
 * Enforce a 3-second per-service cooldown using sem_wait(alert_sem) and
 * CLOCK_MONOTONIC, writing approved alerts to alerts.log.
 * Returns 1 if written, 0 if suppressed by cooldown, -1 on error.
 */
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
            if (sem_post(alert_sem) == -1) {
                perror("sem_post(alert_sem)");
            }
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
        ssize_t written = 0;
        while (written < (ssize_t)to_write) {
            ssize_t n = write(fd, line + written, to_write - (size_t)written);
            if (n == -1) {
                if (errno == EINTR) {
                    continue;
                }
                perror("write(alerts.log)");
                break;
            }
            written += n;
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

/*
 * Render live ANSI terminal dashboard using SharedState metrics.
 */
void render_dashboard(SharedState *state, const AlertMsg *last_alert) {
    int count = state->ring.count;
    if (count < 0) {
        count = 0;
    } else if (count > BUFFER_SIZE) {
        count = BUFFER_SIZE;
    }

    int bar_width = 24;
    int filled = (count * bar_width) / BUFFER_SIZE;
    char bar[32];
    for (int i = 0; i < bar_width; i++) {
        bar[i] = (i < filled) ? '#' : '-';
    }
    bar[bar_width] = '\0';

    double occ_pct = ((double)count / (double)BUFFER_SIZE) * 100.0;

    /* Clear screen and move cursor to top-left using ANSI escape codes */
    printf("\033[2J\033[H");
    printf("========================================================================\n");
    printf("  PulseLog - Multi-Client Log Aggregator & Anomaly Alert Engine\n");
    printf("========================================================================\n");
    printf("  Mode      : %-18s | State     : %s\n",
           state->metrics.sync_enabled ? "SYNC ENABLED" : "NO-SYNC DEMO",
           state->metrics.paused ? "\033[33mPAUSED\033[0m" : "\033[32mRUNNING\033[0m");
    printf("  Coord PID : %-18d | Alert PID : %d\n",
           (int)getppid(), (int)getpid());

    printf("  Workers   : %d configured", DEFAULT_WORKERS);
    if (g_seen_worker_count > 0) {
        printf(" (alerting PIDs:");
        for (int i = 0; i < g_seen_worker_count; i++) {
            printf(" %d", (int)g_seen_workers[i]);
        }
        printf(")");
    }
    printf("\n");

    printf("------------------------------------------------------------------------\n");
    printf("  RingBuffer: [%s] %2d/%d (%.1f%%)\n",
           bar, count, BUFFER_SIZE, occ_pct);
    printf("  Throughput: %.1f logs/sec\n", g_throughput_per_sec);
    printf("------------------------------------------------------------------------\n");
    printf("  Produced  : %-12lu | Consumed  : %lu\n",
           (unsigned long)state->metrics.total_produced,
           (unsigned long)state->metrics.total_consumed);
    printf("  Err/Crit  : %-12lu | Error Rate: %.1f%%\n",
           (unsigned long)state->metrics.total_errors,
           state->metrics.current_error_rate);
    printf("  Alerts    : %-12lu | Suppressed: %lu\n",
           (unsigned long)state->metrics.total_alerts,
           (unsigned long)g_suppressed_alerts);
    printf("  Rotations : %-12lu | Race Anom.: %lu\n",
           (unsigned long)state->metrics.rotations_count,
           (unsigned long)state->metrics.dropped_or_corrupted);
    printf("------------------------------------------------------------------------\n");

    if (last_alert != NULL && last_alert->summary[0] != '\0') {
        printf("  Last Alert: \033[31m%s\033[0m\n", last_alert->summary);
    } else {
        printf("  Last Alert: (none)\n");
    }

    printf("  Status    : %s\n", g_status_msg);
    printf("------------------------------------------------------------------------\n");
    printf("  Commands  : pause | resume | spike | flush | stats | quit\n");
    printf("> ");
    fflush(stdout);
}

/*
 * Handle interactive CLI commands from STDIN_FILENO.
 */
void process_cli_command(SharedState *state, const char *cmd) {
    if (strcmp(cmd, "pause") == 0) {
        state->metrics.paused = 1;
        snprintf(g_status_msg, sizeof(g_status_msg), "Producers PAUSED.");
    } else if (strcmp(cmd, "resume") == 0) {
        state->metrics.paused = 0;
        snprintf(g_status_msg, sizeof(g_status_msg), "Producers RESUMED.");
    } else if (strcmp(cmd, "spike") == 0) {
        if (state->metrics.sync_enabled) {
            if (pthread_mutex_lock(&state->metrics_mutex) == 0) {
                state->metrics.spike_requested += 25;
                pthread_mutex_unlock(&state->metrics_mutex);
            }
        } else {
            state->metrics.spike_requested += 25;
        }
        snprintf(g_status_msg, sizeof(g_status_msg),
                 "Injected burst spike (+25 ERROR/CRIT logs).");
    } else if (strcmp(cmd, "flush") == 0) {
        state->metrics.flush_requested = 1;
        snprintf(g_status_msg, sizeof(g_status_msg),
                 "Flush requested for system.log.");
    } else if (strcmp(cmd, "stats") == 0) {
        snprintf(g_status_msg, sizeof(g_status_msg),
                 "Stats: prod=%lu cons=%lu err=%lu alerts=%lu suppr=%lu rot=%lu",
                 (unsigned long)state->metrics.total_produced,
                 (unsigned long)state->metrics.total_consumed,
                 (unsigned long)state->metrics.total_errors,
                 (unsigned long)state->metrics.total_alerts,
                 (unsigned long)g_suppressed_alerts,
                 (unsigned long)state->metrics.rotations_count);
    } else if (strcmp(cmd, "quit") == 0) {
        snprintf(g_status_msg, sizeof(g_status_msg), "Initiating shutdown...");
        state->metrics.running = 0;
        if (pthread_mutex_lock(&state->ring.mutex) == 0) {
            pthread_cond_broadcast(&state->ring.not_full);
            pthread_cond_broadcast(&state->ring.not_empty);
            pthread_mutex_unlock(&state->ring.mutex);
        }
    } else if (cmd[0] != '\0') {
        snprintf(g_status_msg, sizeof(g_status_msg),
                 "Unknown command '%s'. Use: pause, resume, spike, flush, stats, quit",
                 cmd);
    }
}

/*
 * Alert Engine & Interactive CLI child process entry point.
 * Uses select() to multiplex alert_pipe_read_fd and STDIN_FILENO without blocking.
 */
void run_alert_cli_process(SharedState *state, int alert_pipe_read_fd, sem_t *alert_sem) {
    AlertMsg last_alert;
    memset(&last_alert, 0, sizeof(last_alert));

    int stdin_open = 1;
    int pipe_open = 1;

    struct timespec last_rate_ts;
    if (clock_gettime(CLOCK_MONOTONIC, &last_rate_ts) == -1) {
        perror("clock_gettime(init rate)");
    }
    uint64_t prev_consumed = state->metrics.total_consumed;

    render_dashboard(state, NULL);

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

        struct timeval tv;
        tv.tv_sec = 0;
        tv.tv_usec = 500000; /* 500 ms dashboard refresh interval */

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
                track_worker_pid(incoming.worker_pid);
                last_alert = incoming;
                write_alert_with_cooldown(state, alert_sem, &incoming);
            } else if (n == 0) {
                pipe_open = 0;
            } else if (n == -1 && errno != EINTR) {
                perror("read(alert_pipe)");
                pipe_open = 0;
            }
        }

        if (stdin_open && FD_ISSET(STDIN_FILENO, &readfds)) {
            char cmd_buf[128];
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

        /* Update throughput/sec estimate */
        struct timespec now_ts;
        if (clock_gettime(CLOCK_MONOTONIC, &now_ts) == 0) {
            double dt = (double)(now_ts.tv_sec - last_rate_ts.tv_sec) +
                        (double)(now_ts.tv_nsec - last_rate_ts.tv_nsec) / 1e9;
            if (dt >= 0.5) {
                uint64_t curr_consumed = state->metrics.total_consumed;
                g_throughput_per_sec = (double)(curr_consumed - prev_consumed) / dt;
                prev_consumed = curr_consumed;
                last_rate_ts = now_ts;
                render_dashboard(state, &last_alert);
            }
        }
    }

    printf("\n[Alert/CLI] Exiting dashboard.\n");
}
