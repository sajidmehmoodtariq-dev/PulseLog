/*
 * worker_rotator.c - Worker Consumer, Sliding-Window Anomaly Detector & Log Rotator
 * Assigned to: Muhammad Junaid
 *
 * Responsibilities:
 *   1. Implement ringbuf_pop() using pthread_mutex_lock(), pthread_cond_wait()
 *      on not_empty, circular extraction, and pthread_cond_signal(&rb->not_full).
 *   2. Maintain a sliding window of the last ERROR_WINDOW_SIZE (20) severities
 *      and send an AlertMsg over alert_pipe_write_fd when ERROR/CRIT > 20%.
 *   3. Write formatted logs to system.log using POSIX open()/write() protected
 *      by sem_wait(log_sem) / sem_post(log_sem).
 *   4. Check file size with fstat() and rotate system.log -> .1 -> .2 -> .3
 *      with rename() whenever size >= MAX_LOG_SIZE (51200 bytes).
 */

#include "shared_defs.h"

#define ANOMALY_ERROR_PCT_THRESHOLD 20.0
#define MIN_WINDOW_SAMPLES          5

static const char *level_to_str(LogLevel lvl) {
    switch (lvl) {
        case LOG_INFO:  return "INFO";
        case LOG_WARN:  return "WARN";
        case LOG_ERROR: return "ERROR";
        case LOG_CRIT:  return "CRIT";
        default:        return "UNKNOWN";
    }
}

static int is_error_severity(LogLevel lvl) {
    return (lvl == LOG_ERROR || lvl == LOG_CRIT);
}

/*
 * Pop a LogEntry from the bounded RingBuffer.
 * Returns 0 on success, or -1 on shutdown.
 */
int ringbuf_pop(SharedState *state, LogEntry *out_entry) {
    RingBuffer *rb = &state->ring;
    int no_sync_mode = (state->metrics.sync_enabled == 0);

    if (no_sync_mode) {
        /* Intentional unsynchronized pop for --no-sync race demo */
        while (rb->count <= 0 && state->metrics.running) {
            struct timespec ts = {0, 10000000L}; /* 10 ms */
            nanosleep(&ts, NULL);
        }
        if (!state->metrics.running && rb->count <= 0) {
            return -1;
        }
        int idx = rb->tail;
        if (idx < 0 || idx >= BUFFER_SIZE) {
            idx = 0;
        }
        *out_entry = rb->entries[idx];
        rb->tail = (idx + 1) % BUFFER_SIZE;
        rb->count--;

        state->metrics.total_consumed++;
        if (is_error_severity(out_entry->level)) {
            state->metrics.total_errors++;
        }
        return 0;
    }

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

    if (pthread_cond_signal(&rb->not_full) != 0) {
        perror("pthread_cond_signal(not_full)");
    }

    if (pthread_mutex_unlock(&rb->mutex) != 0) {
        perror("pthread_mutex_unlock(ringbuf_pop)");
        return -1;
    }

    if (pthread_mutex_lock(&state->metrics_mutex) == 0) {
        state->metrics.total_consumed++;
        if (is_error_severity(out_entry->level)) {
            state->metrics.total_errors++;
        }
        pthread_mutex_unlock(&state->metrics_mutex);
    } else {
        perror("pthread_mutex_lock(metrics in pop)");
    }

    return 0;
}

/*
 * Rotate system.log -> system.log.1 -> system.log.2 -> ... using rename().
 * Caller must hold log_sem and have closed the active file descriptor.
 */
static void rotate_system_logs(SharedState *state) {
    char src_path[64];
    char dst_path[64];

    for (int i = MAX_ROTATED_FILES - 1; i >= 1; i--) {
        snprintf(src_path, sizeof(src_path), "%s.%d", SYSTEM_LOG_PATH, i);
        snprintf(dst_path, sizeof(dst_path), "%s.%d", SYSTEM_LOG_PATH, i + 1);
        if (rename(src_path, dst_path) == -1 && errno != ENOENT) {
            perror("rename(rotated log)");
        }
    }

    snprintf(dst_path, sizeof(dst_path), "%s.1", SYSTEM_LOG_PATH);
    if (rename(SYSTEM_LOG_PATH, dst_path) == -1 && errno != ENOENT) {
        perror("rename(system.log -> system.log.1)");
        return;
    }

    if (state->metrics.sync_enabled) {
        if (pthread_mutex_lock(&state->metrics_mutex) == 0) {
            state->metrics.rotations_count++;
            pthread_mutex_unlock(&state->metrics_mutex);
        }
    } else {
        state->metrics.rotations_count++;
    }
}

/*
 * Append a formatted LogEntry to system.log using POSIX open()/write() under
 * log_sem, then inspect file size via fstat() and rotate if >= MAX_LOG_SIZE.
 */
int write_system_log_with_rotation(SharedState *state, sem_t *log_sem, const LogEntry *entry) {
    while (sem_wait(log_sem) == -1) {
        if (errno == EINTR) {
            if (!state->metrics.running) {
                return -1;
            }
            continue;
        }
        perror("sem_wait(log_sem)");
        return -1;
    }

    int fd = open(SYSTEM_LOG_PATH, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd == -1) {
        perror("open(system.log)");
        sem_post(log_sem);
        return -1;
    }

    struct tm tm_info;
    localtime_r(&entry->timestamp.tv_sec, &tm_info);
    char time_buf[32];
    strftime(time_buf, sizeof(time_buf), "%Y-%m-%d %H:%M:%S", &tm_info);

    char line_buf[MAX_LOG_LINE + 128];
    int len = snprintf(line_buf, sizeof(line_buf),
                       "[%s.%03ld] [%-5s] [%-11s] [pid=%d seq=%lu] %s\n",
                       time_buf,
                       entry->timestamp.tv_nsec / 1000000L,
                       level_to_str(entry->level),
                       entry->source,
                       (int)getpid(),
                       (unsigned long)entry->seq_id,
                       entry->message);

    if (len > 0) {
        size_t to_write = (size_t)len;
        if (to_write >= sizeof(line_buf)) {
            to_write = sizeof(line_buf) - 1;
        }
        ssize_t written = 0;
        while (written < (ssize_t)to_write) {
            ssize_t n = write(fd, line_buf + written, to_write - (size_t)written);
            if (n == -1) {
                if (errno == EINTR) {
                    continue;
                }
                perror("write(system.log)");
                break;
            }
            written += n;
        }
    }

    if (state->metrics.flush_requested) {
        if (fsync(fd) == -1) {
            perror("fsync(system.log)");
        }
        state->metrics.flush_requested = 0;
    }

    struct stat st;
    int need_rotate = 0;
    if (fstat(fd, &st) == -1) {
        perror("fstat(system.log)");
    } else if (st.st_size >= (off_t)MAX_LOG_SIZE) {
        need_rotate = 1;
    }

    if (close(fd) == -1) {
        perror("close(system.log)");
    }

    if (need_rotate) {
        rotate_system_logs(state);
    }

    if (sem_post(log_sem) == -1) {
        perror("sem_post(log_sem)");
        return -1;
    }

    return 0;
}

/*
 * Worker child process entry point:
 * Pops LogEntry items, evaluates a 20-log sliding error-rate window, emits
 * AlertMsg structs over alert_pipe_write_fd when ERROR/CRIT > 20%, and writes
 * formatted logs to system.log with rotation.
 */
void run_worker_process(SharedState *state, int alert_pipe_write_fd, sem_t *log_sem) {
    LogLevel window[ERROR_WINDOW_SIZE];
    int win_idx = 0;
    int win_filled = 0;
    int error_count = 0;
    LogLevel highest_sev = LOG_ERROR;

    memset(window, 0, sizeof(window));

    while (state->metrics.running) {
        LogEntry entry;
        if (ringbuf_pop(state, &entry) != 0) {
            break;
        }

        /* Update sliding window of last ERROR_WINDOW_SIZE (20) severities */
        if (win_filled == ERROR_WINDOW_SIZE) {
            if (is_error_severity(window[win_idx])) {
                error_count--;
            }
        } else {
            win_filled++;
        }

        window[win_idx] = entry.level;
        win_idx = (win_idx + 1) % ERROR_WINDOW_SIZE;

        if (is_error_severity(entry.level)) {
            error_count++;
            if (entry.level == LOG_CRIT) {
                highest_sev = LOG_CRIT;
            }
        } else if (error_count == 0) {
            highest_sev = LOG_ERROR;
        }

        double error_rate_pct = ((double)error_count / (double)win_filled) * 100.0;

        if (state->metrics.sync_enabled) {
            if (pthread_mutex_lock(&state->metrics_mutex) == 0) {
                state->metrics.current_error_rate = error_rate_pct;
                pthread_mutex_unlock(&state->metrics_mutex);
            }
        } else {
            state->metrics.current_error_rate = error_rate_pct;
        }

        /* Emit AlertMsg over IPC pipe if ERROR/CRIT exceed 20% */
        if (win_filled >= MIN_WINDOW_SAMPLES &&
            error_rate_pct > ANOMALY_ERROR_PCT_THRESHOLD) {
            AlertMsg alert;
            memset(&alert, 0, sizeof(alert));
            alert.worker_pid = getpid();
            if (clock_gettime(CLOCK_REALTIME, &alert.timestamp) == -1) {
                perror("clock_gettime(worker alert)");
            }
            alert.error_rate_pct = error_rate_pct;
            alert.error_count = error_count;
            alert.window_size = win_filled;
            alert.severity = highest_sev;
            snprintf(alert.summary, sizeof(alert.summary),
                     "Worker %d detected %.1f%% error rate (%d/%d) from %s",
                     (int)alert.worker_pid,
                     error_rate_pct,
                     error_count,
                     win_filled,
                     entry.source);

            ssize_t n = write(alert_pipe_write_fd, &alert, sizeof(alert));
            if (n == -1) {
                if (errno != EPIPE && errno != EINTR) {
                    perror("write(alert_pipe)");
                }
            }
        }

        write_system_log_with_rotation(state, log_sem, &entry);
    }
}
