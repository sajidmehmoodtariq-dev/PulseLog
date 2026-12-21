/*
 * worker_rotator.c - PulseLog Phase 1 Basic Worker Consumer
 * Assigned to: Muhammad Junaid
 *
 * Phase 1 Scope:
 *   1. Pop LogEntry items from the shared RingBuffer.
 *   2. Print worker PID and append formatted log lines to system.log
 *      using POSIX open() and write() (no log rotation or alert pipe yet).
 */

#include "shared_defs.h"

static const char *level_to_str(LogLevel lvl) {
    switch (lvl) {
        case LOG_INFO:  return "INFO";
        case LOG_WARN:  return "WARN";
        case LOG_ERROR: return "ERROR";
        case LOG_CRIT:  return "CRIT";
        default:        return "UNKNOWN";
    }
}

int ringbuf_pop(SharedState *state, LogEntry *out_entry) {
    RingBuffer *rb = &state->ring;

    if (pthread_mutex_lock(&rb->mutex) != 0) {
        perror("pthread_mutex_lock(ringbuf_pop)");
        return -1;
    }

    while (rb->count == 0 && state->metrics.running) {
        if (pthread_cond_wait(&rb->not_empty, &rb->mutex) != 0) {
            perror("pthread_cond_wait(not_empty)");
            pthread_mutex_unlock(&rb->mutex);
            return -1;
        }
    }

    if (rb->count == 0 && !state->metrics.running) {
        pthread_mutex_unlock(&rb->mutex);
        return -1;
    }

    *out_entry = rb->entries[rb->tail];
    rb->tail = (rb->tail + 1) % BUFFER_SIZE;
    rb->count--;

    pthread_cond_signal(&rb->not_full);
    pthread_mutex_unlock(&rb->mutex);

    if (pthread_mutex_lock(&state->metrics_mutex) == 0) {
        state->metrics.total_consumed++;
        if (out_entry->level == LOG_ERROR || out_entry->level == LOG_CRIT) {
            state->metrics.total_errors++;
        }
        pthread_mutex_unlock(&state->metrics_mutex);
    }

    return 0;
}

void run_worker_process(SharedState *state) {
    pid_t my_pid = getpid();
    printf("[Worker %d] Started Phase 1 worker loop.\n", (int)my_pid);

    while (state->metrics.running) {
        LogEntry entry;
        if (ringbuf_pop(state, &entry) != 0) {
            break;
        }

        int fd = open(SYSTEM_LOG_PATH, O_WRONLY | O_CREAT | O_APPEND, 0644);
        if (fd == -1) {
            perror("open(system.log)");
            continue;
        }

        char line[MAX_LOG_LINE + 96];
        int len = snprintf(line, sizeof(line),
                           "[pid=%d] [%-5s] [%-11s] [seq=%lu] %s\n",
                           (int)my_pid,
                           level_to_str(entry.level),
                           entry.source,
                           (unsigned long)entry.seq_id,
                           entry.message);

        if (len > 0) {
            size_t to_write = (size_t)len;
            if (to_write >= sizeof(line)) {
                to_write = sizeof(line) - 1;
            }
            if (write(fd, line, to_write) == -1) {
                perror("write(system.log)");
            }
        }

        if (close(fd) == -1) {
            perror("close(system.log)");
        }
    }

    printf("[Worker %d] Exiting.\n", (int)my_pid);
}
