/*
 * alert_cli.c - PulseLog Phase 1 Basic Alert Stub & Text CLI
 * Assigned to: Adeel Masih
 *
 * Phase 1 Scope:
 *   Wait on shutdown while providing a simple text CLI supporting:
 *     - stats : print produced/consumed/error counters
 *     - quit  : trigger graceful multi-process shutdown
 */

#include "shared_defs.h"
#include <sys/select.h>

void run_alert_cli_process(SharedState *state) {
    printf("[Alert/CLI %d] Phase 1 CLI ready. Commands: stats | quit\n", (int)getpid());
    fflush(stdout);

    int stdin_open = 1;
    while (state->metrics.running) {
        if (!stdin_open) {
            struct timespec ts = {0, 200000000L};
            nanosleep(&ts, NULL);
            continue;
        }

        fd_set readfds;
        FD_ZERO(&readfds);
        FD_SET(STDIN_FILENO, &readfds);

        struct timeval tv = {0, 500000};
        int ready = select(STDIN_FILENO + 1, &readfds, NULL, NULL, &tv);
        if (ready == -1) {
            if (errno == EINTR) {
                continue;
            }
            perror("select(stdin)");
            break;
        }

        if (ready > 0 && FD_ISSET(STDIN_FILENO, &readfds)) {
            char cmd[64];
            ssize_t n = read(STDIN_FILENO, cmd, sizeof(cmd) - 1);
            if (n > 0) {
                cmd[n] = '\0';
                size_t len = strlen(cmd);
                while (len > 0 && (cmd[len - 1] == '\n' || cmd[len - 1] == '\r' || cmd[len - 1] == ' ')) {
                    cmd[--len] = '\0';
                }

                if (strcmp(cmd, "stats") == 0) {
                    printf("[Stats] produced=%lu consumed=%lu errors=%lu buffer=%d/%d\n",
                           (unsigned long)state->metrics.total_produced,
                           (unsigned long)state->metrics.total_consumed,
                           (unsigned long)state->metrics.total_errors,
                           state->ring.count,
                           BUFFER_SIZE);
                    fflush(stdout);
                } else if (strcmp(cmd, "quit") == 0) {
                    printf("[Alert/CLI] Initiating shutdown...\n");
                    state->metrics.running = 0;
                    if (pthread_mutex_lock(&state->ring.mutex) == 0) {
                        pthread_cond_broadcast(&state->ring.not_full);
                        pthread_cond_broadcast(&state->ring.not_empty);
                        pthread_mutex_unlock(&state->ring.mutex);
                    }
                    break;
                } else if (cmd[0] != '\0') {
                    printf("[Alert/CLI] Unknown command '%s'. Use: stats | quit\n", cmd);
                    fflush(stdout);
                }
            } else if (n == 0) {
                stdin_open = 0;
            }
        }
    }
}
