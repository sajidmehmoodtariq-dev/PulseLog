/*
 * producer_ringbuf.c - Multi-Threaded Log Producers & Bounded Ring Buffer
 * Assigned to: Mian Saadullah
 *
 * Responsibilities:
 *   1. Initialize and destroy the process-shared RingBuffer (mutex + condvars).
 *   2. Load real Linux log lines from data/real_logs.txt.
 *   3. Spawn 4 producer threads (auth-svc, payment-api, db-shard, gateway)
 *      using pthread_create().
 *   4. Implement ringbuf_push() with pthread_mutex_lock(), while-loop
 *      pthread_cond_wait(&rb->not_full, &rb->mutex), circular insertion,
 *      pthread_cond_signal(&rb->not_empty), and unlock.
 *   5. Support --no-sync mode (no_sync_mode == 1) to demonstrate race conditions,
 *      and respect paused / spike_requested flags in SystemMetrics.
 */

#include "shared_defs.h"

#define PRODUCER_THREAD_COUNT 4

static const char *PRODUCER_SOURCES[PRODUCER_THREAD_COUNT] = {
    "auth-svc",
    "payment-api",
    "db-shard",
    "gateway"
};

typedef struct {
    int          producer_id;
    const char  *source_name;
    SharedState *state;
    char       (*real_logs)[MAX_LOG_LINE];
    int          real_log_count;
} ProducerThreadArg;

/*
 * Initialize the RingBuffer synchronization primitives with PTHREAD_PROCESS_SHARED
 * so both producer threads and forked worker child processes can coordinate.
 */
int ringbuf_init(RingBuffer *rb) {
    pthread_mutexattr_t mattr;
    pthread_condattr_t cattr;

    if (pthread_mutexattr_init(&mattr) != 0) {
        perror("pthread_mutexattr_init");
        return -1;
    }
    if (pthread_mutexattr_setpshared(&mattr, PTHREAD_PROCESS_SHARED) != 0) {
        perror("pthread_mutexattr_setpshared");
        pthread_mutexattr_destroy(&mattr);
        return -1;
    }
    if (pthread_mutex_init(&rb->mutex, &mattr) != 0) {
        perror("pthread_mutex_init(ring)");
        pthread_mutexattr_destroy(&mattr);
        return -1;
    }
    pthread_mutexattr_destroy(&mattr);

    if (pthread_condattr_init(&cattr) != 0) {
        perror("pthread_condattr_init");
        return -1;
    }
    if (pthread_condattr_setpshared(&cattr, PTHREAD_PROCESS_SHARED) != 0) {
        perror("pthread_condattr_setpshared");
        pthread_condattr_destroy(&cattr);
        return -1;
    }
    if (pthread_cond_init(&rb->not_full, &cattr) != 0) {
        perror("pthread_cond_init(not_full)");
        pthread_condattr_destroy(&cattr);
        return -1;
    }
    if (pthread_cond_init(&rb->not_empty, &cattr) != 0) {
        perror("pthread_cond_init(not_empty)");
        pthread_condattr_destroy(&cattr);
        return -1;
    }
    pthread_condattr_destroy(&cattr);

    rb->head = 0;
    rb->tail = 0;
    rb->count = 0;
    return 0;
}

/*
 * Destroy RingBuffer mutex and condition variables during coordinator teardown.
 */
void ringbuf_destroy(RingBuffer *rb) {
    if (pthread_cond_destroy(&rb->not_empty) != 0) {
        perror("pthread_cond_destroy(not_empty)");
    }
    if (pthread_cond_destroy(&rb->not_full) != 0) {
        perror("pthread_cond_destroy(not_full)");
    }
    if (pthread_mutex_destroy(&rb->mutex) != 0) {
        perror("pthread_mutex_destroy(ring)");
    }
}

/*
 * Classify a log line's severity based on common Linux/syslog keywords.
 */
static LogLevel classify_log_level(const char *line) {
    if (strstr(line, "Out of memory") != NULL ||
        strstr(line, "Killed process") != NULL ||
        strstr(line, "CRIT") != NULL) {
        return LOG_CRIT;
    }
    if (strstr(line, "ERROR") != NULL ||
        strstr(line, "[error]") != NULL ||
        strstr(line, "level=error") != NULL ||
        strstr(line, "Failed password") != NULL ||
        strstr(line, "Connection refused") != NULL) {
        return LOG_ERROR;
    }
    if (strstr(line, "WARN") != NULL ||
        strstr(line, "[warn]") != NULL ||
        strstr(line, "Possible SYN") != NULL) {
        return LOG_WARN;
    }
    return LOG_INFO;
}

/*
 * Load up to MAX_REAL_LOG_LINES from data/real_logs.txt into memory.
 * Falls back to a built-in line if the file cannot be opened.
 */
int load_real_logs(char lines[MAX_REAL_LOG_LINES][MAX_LOG_LINE]) {
    FILE *fp = fopen(REAL_LOGS_PATH, "r");
    if (fp == NULL) {
        perror("fopen(data/real_logs.txt)");
        snprintf(lines[0], MAX_LOG_LINE,
                 "localhost systemd[1]: Fallback heartbeat log entry");
        return 1;
    }

    int count = 0;
    char buf[MAX_LOG_LINE];
    while (count < MAX_REAL_LOG_LINES && fgets(buf, sizeof(buf), fp) != NULL) {
        size_t len = strlen(buf);
        while (len > 0 && (buf[len - 1] == '\n' || buf[len - 1] == '\r')) {
            buf[--len] = '\0';
        }
        if (len == 0) {
            continue;
        }
        snprintf(lines[count], MAX_LOG_LINE, "%s", buf);
        count++;
    }

    if (fclose(fp) != 0) {
        perror("fclose(data/real_logs.txt)");
    }

    if (count == 0) {
        snprintf(lines[0], MAX_LOG_LINE,
                 "localhost systemd[1]: Empty real_logs.txt fallback entry");
        return 1;
    }
    return count;
}

/*
 * Bounded RingBuffer push.
 * - Normal mode (no_sync_mode == 0): acquires rb->mutex, waits in a while loop on
 *   rb->not_full to guard against spurious wakeups, inserts LogEntry, signals
 *   rb->not_empty, and unlocks.
 * - --no-sync mode (no_sync_mode == 1): skips locking to demonstrate data races
 *   (lost updates, buffer overflow count, overwritten unread slots).
 */
int ringbuf_push(SharedState *state, const LogEntry *entry) {
    RingBuffer *rb = &state->ring;
    int no_sync_mode = (state->metrics.sync_enabled == 0);

    if (no_sync_mode) {
        /* Intentional unsynchronized access for --no-sync race demo */
        int idx = rb->head;
        if (idx < 0 || idx >= BUFFER_SIZE) {
            idx = 0;
        }
        rb->entries[idx] = *entry;
        rb->head = (idx + 1) % BUFFER_SIZE;
        rb->count++;

        if (rb->count > BUFFER_SIZE || rb->count < 0) {
            state->metrics.dropped_or_corrupted++;
        }
        state->metrics.total_produced++;
        return 0;
    }

    if (pthread_mutex_lock(&rb->mutex) != 0) {
        perror("pthread_mutex_lock(ringbuf_push)");
        return -1;
    }

    /* Always use while() to re-check predicate after spurious or shutdown wakeups */
    while (rb->count == BUFFER_SIZE && state->metrics.running) {
        if (pthread_cond_wait(&rb->not_full, &rb->mutex) != 0) {
            perror("pthread_cond_wait(not_full)");
            pthread_mutex_unlock(&rb->mutex);
            return -1;
        }
    }

    if (!state->metrics.running) {
        pthread_mutex_unlock(&rb->mutex);
        return -1;
    }

    rb->entries[rb->head] = *entry;
    rb->head = (rb->head + 1) % BUFFER_SIZE;
    rb->count++;

    /* Wake one waiting worker process */
    if (pthread_cond_signal(&rb->not_empty) != 0) {
        perror("pthread_cond_signal(not_empty)");
    }

    if (pthread_mutex_unlock(&rb->mutex) != 0) {
        perror("pthread_mutex_unlock(ringbuf_push)");
        return -1;
    }

    if (pthread_mutex_lock(&state->metrics_mutex) == 0) {
        state->metrics.total_produced++;
        pthread_mutex_unlock(&state->metrics_mutex);
    } else {
        perror("pthread_mutex_lock(metrics in push)");
    }

    return 0;
}

/*
 * Producer thread routine: streams real log lines from data/real_logs.txt
 * or injects ERROR/CRIT entries when spike_requested > 0.
 */
static void *producer_thread_fn(void *arg) {
    ProducerThreadArg *parg = (ProducerThreadArg *)arg;
    SharedState *state = parg->state;
    int line_idx = parg->producer_id % parg->real_log_count;
    uint64_t local_seq = 0;
    int stress_quota = state->metrics.stress_mode
        ? (STRESS_TOTAL_LOGS / PRODUCER_THREAD_COUNT)
        : 0;

    while (state->metrics.running) {
        if (state->metrics.stress_mode && (int)local_seq >= stress_quota) {
            break;
        }

        /* Respect CLI pause command (unless in --stress mode) */
        if (!state->metrics.stress_mode && state->metrics.paused) {
            struct timespec pause_ts = {0, 100000000L}; /* 100 ms */
            nanosleep(&pause_ts, NULL);
            continue;
        }

        int in_spike = 0;
        if (state->metrics.sync_enabled) {
            if (pthread_mutex_lock(&state->metrics_mutex) == 0) {
                if (state->metrics.spike_requested > 0) {
                    state->metrics.spike_requested--;
                    in_spike = 1;
                }
                pthread_mutex_unlock(&state->metrics_mutex);
            }
        } else if (state->metrics.spike_requested > 0) {
            state->metrics.spike_requested--;
            in_spike = 1;
        }

        LogEntry entry;
        memset(&entry, 0, sizeof(entry));
        entry.seq_id = ++local_seq;
        entry.producer_id = parg->producer_id;
        snprintf(entry.source, MAX_SOURCE_LEN, "%s", parg->source_name);

        if (clock_gettime(CLOCK_REALTIME, &entry.timestamp) == -1) {
            perror("clock_gettime(producer)");
        }

        if (in_spike) {
            entry.level = (local_seq % 3 == 0) ? LOG_CRIT : LOG_ERROR;
            snprintf(entry.message, MAX_LOG_LINE,
                     "SPIKE ALERT [%s]: upstream timeout / connection pool exhausted (seq=%lu)",
                     parg->source_name, (unsigned long)local_seq);
        } else {
            const char *raw = parg->real_logs[line_idx];
            entry.level = classify_log_level(raw);
            snprintf(entry.message, MAX_LOG_LINE, "%s", raw);
            line_idx = (line_idx + 1) % parg->real_log_count;
        }

        if (ringbuf_push(state, &entry) != 0) {
            break;
        }

        /* Pace production: full speed in --stress mode, fast burst in spike */
        if (!state->metrics.stress_mode) {
            struct timespec delay = in_spike
                ? (struct timespec){0, 25000000L}   /* 25 ms */
                : (struct timespec){0, 200000000L}; /* 200 ms */
            nanosleep(&delay, NULL);
        }
    }

    return NULL;
}

/*
 * Spawn 4 producer threads for auth-svc, payment-api, db-shard, and gateway,
 * and join them cleanly on shutdown.
 */
void run_producer_subsystem(SharedState *state) {
    static char real_logs[MAX_REAL_LOG_LINES][MAX_LOG_LINE];
    int real_log_count = load_real_logs(real_logs);

    pthread_t threads[PRODUCER_THREAD_COUNT];
    ProducerThreadArg args[PRODUCER_THREAD_COUNT];
    int created = 0;

    printf("[Producers] Loaded %d real log lines from %s. Spawning %d threads...\n",
           real_log_count, REAL_LOGS_PATH, PRODUCER_THREAD_COUNT);

    for (int i = 0; i < PRODUCER_THREAD_COUNT; i++) {
        args[i].producer_id = i + 1;
        args[i].source_name = PRODUCER_SOURCES[i];
        args[i].state = state;
        args[i].real_logs = real_logs;
        args[i].real_log_count = real_log_count;

        int rc = pthread_create(&threads[i], NULL, producer_thread_fn, &args[i]);
        if (rc != 0) {
            errno = rc;
            perror("pthread_create(producer)");
            state->metrics.running = 0;
            break;
        }
        created++;
    }

    for (int i = 0; i < created; i++) {
        int rc = pthread_join(threads[i], NULL);
        if (rc != 0) {
            errno = rc;
            perror("pthread_join(producer)");
        }
    }

    if (state->metrics.stress_mode) {
        state->metrics.flush_requested = 1;
        state->metrics.stress_done = 1;
    }

    printf("[Producers] All %d producer threads joined.\n", created);
}
