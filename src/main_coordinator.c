/*
 * main_coordinator.c - PulseLog Process Coordinator & IPC Lifecycle Manager
 * Assigned to: Sajid Mahmood Tariq
 *
 * Responsibilities:
 *   1. Parse CLI arguments (--no-sync demo flag).
 *   2. Create and zero-initialize POSIX shared memory (shm_open, ftruncate, mmap).
 *   3. Initialize process-shared pthread_mutex_t, pthread_cond_t, and named sem_t.
 *   4. Create the unnamed alert IPC pipe(alert_fd).
 *   5. Fork 2 worker child processes and 1 alert/CLI child process, closing unused pipe ends.
 *   6. Trap SIGINT/SIGTERM via sigaction() to trigger graceful shutdown, wake blocked
 *      waiters, reap all children with waitpid(), and unlink all IPC resources.
 */

#include "shared_defs.h"

/* Set asynchronously by SIGINT/SIGTERM handler; checked in coordinator loop */
static volatile sig_atomic_t shutdown_flag = 0;

/*
 * Signal handler for SIGINT (Ctrl+C) and SIGTERM.
 * Only sets a sig_atomic_t flag (async-signal-safe).
 */
static void handle_shutdown_signal(int sig) {
    (void)sig;
    shutdown_flag = 1;
}

/*
 * Install POSIX sigaction() traps for SIGINT and SIGTERM.
 * SA_RESTART is intentionally omitted so blocking syscalls return EINTR on signal.
 */
int setup_signal_handlers(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_shutdown_signal;

    if (sigemptyset(&sa.sa_mask) == -1) {
        perror("sigemptyset");
        return -1;
    }
    sa.sa_flags = 0;

    if (sigaction(SIGINT, &sa, NULL) == -1) {
        perror("sigaction(SIGINT)");
        return -1;
    }
    if (sigaction(SIGTERM, &sa, NULL) == -1) {
        perror("sigaction(SIGTERM)");
        return -1;
    }
    return 0;
}

/*
 * Weak stub implementations for Phase 1 standalone compilation.
 * When producer_ringbuf.c, worker_rotator.c, and alert_cli.c are added,
 * their strong definitions automatically override these stubs at link time.
 */
__attribute__((weak)) int ringbuf_init(RingBuffer *rb) {
    pthread_mutexattr_t mattr;
    pthread_condattr_t cattr;

    if (pthread_mutexattr_init(&mattr) != 0) {
        perror("pthread_mutexattr_init");
        return -1;
    }
    /* PTHREAD_PROCESS_SHARED allows forked child processes to lock this mutex */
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
    /* PTHREAD_PROCESS_SHARED allows condition variables to work across fork() */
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

__attribute__((weak)) void ringbuf_destroy(RingBuffer *rb) {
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

__attribute__((weak)) void run_producer_subsystem(SharedState *state) {
    printf("[Coordinator] Producer stub active (waiting for SIGINT / Ctrl+C)...\n");
    while (!shutdown_flag && state->metrics.running) {
        sleep(1);
    }
}

__attribute__((weak)) void run_worker_process(SharedState *state, int alert_pipe_write_fd, sem_t *log_sem) {
    (void)alert_pipe_write_fd;
    (void)log_sem;
    printf("[Worker %d] Worker stub started.\n", (int)getpid());
    while (state->metrics.running) {
        sleep(1);
    }
    printf("[Worker %d] Worker stub exiting.\n", (int)getpid());
}

__attribute__((weak)) void run_alert_cli_process(SharedState *state, int alert_pipe_read_fd, sem_t *alert_sem) {
    (void)alert_pipe_read_fd;
    (void)alert_sem;
    printf("[Alert/CLI %d] Alert/CLI stub started.\n", (int)getpid());
    while (state->metrics.running) {
        sleep(1);
    }
    printf("[Alert/CLI %d] Alert/CLI stub exiting.\n", (int)getpid());
}

/*
 * Allocate, zero-initialize, and map POSIX shared memory, then configure
 * process-shared synchronization primitives.
 */
SharedState *init_shared_memory(int sync_enabled) {
    /* Remove any stale shared memory object left by an unclean exit */
    if (shm_unlink(SHM_NAME) == -1 && errno != ENOENT) {
        perror("shm_unlink(stale)");
    }

    int shm_fd = shm_open(SHM_NAME, O_CREAT | O_EXCL | O_RDWR, 0666);
    if (shm_fd == -1) {
        perror("shm_open");
        return NULL;
    }

    /* Size the backing memory object to hold SharedState */
    if (ftruncate(shm_fd, (off_t)sizeof(SharedState)) == -1) {
        perror("ftruncate");
        close(shm_fd);
        shm_unlink(SHM_NAME);
        return NULL;
    }

    /* Map shared memory into virtual address space so fork() children share it */
    SharedState *state = mmap(NULL, sizeof(SharedState),
                              PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    if (state == MAP_FAILED) {
        perror("mmap");
        close(shm_fd);
        shm_unlink(SHM_NAME);
        return NULL;
    }

    /* File descriptor is no longer needed once mmap() succeeds */
    if (close(shm_fd) == -1) {
        perror("close(shm_fd)");
    }

    /* Zero-initialize the entire shared region */
    memset(state, 0, sizeof(SharedState));
    state->metrics.sync_enabled = sync_enabled;
    state->metrics.running = 1;

    /* Initialize process-shared mutex for SystemMetrics */
    pthread_mutexattr_t mattr;
    if (pthread_mutexattr_init(&mattr) != 0) {
        perror("pthread_mutexattr_init(metrics)");
        munmap(state, sizeof(SharedState));
        shm_unlink(SHM_NAME);
        return NULL;
    }
    if (pthread_mutexattr_setpshared(&mattr, PTHREAD_PROCESS_SHARED) != 0) {
        perror("pthread_mutexattr_setpshared(metrics)");
        pthread_mutexattr_destroy(&mattr);
        munmap(state, sizeof(SharedState));
        shm_unlink(SHM_NAME);
        return NULL;
    }
    if (pthread_mutex_init(&state->metrics_mutex, &mattr) != 0) {
        perror("pthread_mutex_init(metrics)");
        pthread_mutexattr_destroy(&mattr);
        munmap(state, sizeof(SharedState));
        shm_unlink(SHM_NAME);
        return NULL;
    }
    pthread_mutexattr_destroy(&mattr);

    if (ringbuf_init(&state->ring) != 0) {
        pthread_mutex_destroy(&state->metrics_mutex);
        munmap(state, sizeof(SharedState));
        shm_unlink(SHM_NAME);
        return NULL;
    }

    return state;
}

/*
 * Destroy process-shared mutexes/condvars, unmap memory, and unlink SHM.
 */
void cleanup_shared_memory(SharedState *state) {
    if (state == NULL) {
        return;
    }
    ringbuf_destroy(&state->ring);
    if (pthread_mutex_destroy(&state->metrics_mutex) != 0) {
        perror("pthread_mutex_destroy(metrics)");
    }
    if (munmap(state, sizeof(SharedState)) == -1) {
        perror("munmap");
    }
    if (shm_unlink(SHM_NAME) == -1 && errno != ENOENT) {
        perror("shm_unlink");
    }
}

/*
 * Broadcast on condition variables so any worker/producer blocked in
 * pthread_cond_wait() wakes up and observes metrics.running == 0.
 */
static void wake_blocked_waiters(SharedState *state) {
    state->metrics.running = 0;

    if (pthread_mutex_lock(&state->ring.mutex) == 0) {
        if (pthread_cond_broadcast(&state->ring.not_full) != 0) {
            perror("pthread_cond_broadcast(not_full)");
        }
        if (pthread_cond_broadcast(&state->ring.not_empty) != 0) {
            perror("pthread_cond_broadcast(not_empty)");
        }
        if (pthread_mutex_unlock(&state->ring.mutex) != 0) {
            perror("pthread_mutex_unlock(ring)");
        }
    } else {
        perror("pthread_mutex_lock(ring during wake)");
    }
}

/*
 * Count total newline-delimited log entries across system.log and rotated backups.
 */
static uint64_t count_file_lines(const char *path) {
    FILE *fp = fopen(path, "r");
    if (fp == NULL) {
        return 0;
    }
    uint64_t lines = 0;
    int ch;
    while ((ch = fgetc(fp)) != EOF) {
        if (ch == '\n') {
            lines++;
        }
    }
    fclose(fp);
    return lines;
}

static uint64_t count_all_system_log_lines(void) {
    uint64_t total = count_file_lines(SYSTEM_LOG_PATH);
    char rot_path[64];
    for (int i = 1; i <= MAX_ROTATED_FILES; i++) {
        snprintf(rot_path, sizeof(rot_path), "%s.%d", SYSTEM_LOG_PATH, i);
        total += count_file_lines(rot_path);
    }
    return total;
}

static void clear_previous_system_logs(void) {
    unlink(SYSTEM_LOG_PATH);
    char rot_path[64];
    for (int i = 1; i <= MAX_ROTATED_FILES; i++) {
        snprintf(rot_path, sizeof(rot_path), "%s.%d", SYSTEM_LOG_PATH, i);
        unlink(rot_path);
    }
}

int main(int argc, char *argv[]) {
    int sync_enabled = 1;
    int stress_mode = 0;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--no-sync") == 0) {
            sync_enabled = 0;
        } else if (strcmp(argv[i], "--stress") == 0) {
            stress_mode = 1;
        } else {
            fprintf(stderr, "Usage: %s [--no-sync] [--stress]\n", argv[0]);
            return EXIT_FAILURE;
        }
    }

    printf("[PulseLog] Starting coordinator (sync=%s, stress=%s)...\n",
           sync_enabled ? "ENABLED" : "DISABLED (--no-sync)",
           stress_mode ? "ON (5000 logs)" : "OFF");

    if (stress_mode) {
        clear_previous_system_logs();
    }

    if (setup_signal_handlers() != 0) {
        return EXIT_FAILURE;
    }

    SharedState *state = init_shared_memory(sync_enabled);
    if (state == NULL) {
        return EXIT_FAILURE;
    }
    state->metrics.stress_mode = stress_mode;

    /* Clean up any stale named semaphores before creating fresh ones */
    if (sem_unlink(SEM_LOG_NAME) == -1 && errno != ENOENT) {
        perror("sem_unlink(stale log)");
    }
    if (sem_unlink(SEM_ALERT_NAME) == -1 && errno != ENOENT) {
        perror("sem_unlink(stale alert)");
    }

    sem_t *log_file_sem = sem_open(SEM_LOG_NAME, O_CREAT | O_EXCL, 0666, 1);
    if (log_file_sem == SEM_FAILED) {
        perror("sem_open(log_file_sem)");
        cleanup_shared_memory(state);
        return EXIT_FAILURE;
    }

    sem_t *alert_sem = sem_open(SEM_ALERT_NAME, O_CREAT | O_EXCL, 0666, 1);
    if (alert_sem == SEM_FAILED) {
        perror("sem_open(alert_sem)");
        sem_close(log_file_sem);
        sem_unlink(SEM_LOG_NAME);
        cleanup_shared_memory(state);
        return EXIT_FAILURE;
    }

    /* Unnamed pipe for worker -> alert_cli AlertMsg IPC */
    int alert_fd[2];
    if (pipe(alert_fd) == -1) {
        perror("pipe(alert_fd)");
        sem_close(alert_sem);
        sem_close(log_file_sem);
        sem_unlink(SEM_ALERT_NAME);
        sem_unlink(SEM_LOG_NAME);
        cleanup_shared_memory(state);
        return EXIT_FAILURE;
    }

    const int total_children = DEFAULT_WORKERS + 2;
    pid_t child_pids[DEFAULT_WORKERS + 2];
    int spawned = 0;

    /* Fork 1 producer child process (runs the 4 producer pthreads) */
    pid_t prod_pid = fork();
    if (prod_pid == -1) {
        perror("fork(producer)");
        wake_blocked_waiters(state);
    } else if (prod_pid == 0) {
        /* Producer child: does not use the alert pipe */
        close(alert_fd[0]);
        close(alert_fd[1]);
        run_producer_subsystem(state);
        sem_close(alert_sem);
        sem_close(log_file_sem);
        munmap(state, sizeof(SharedState));
        _exit(EXIT_SUCCESS);
    } else {
        child_pids[spawned++] = prod_pid;
    }

    /* Fork 2 worker child processes */
    if (spawned == 1) {
        for (int i = 0; i < DEFAULT_WORKERS; i++) {
            pid_t pid = fork();
            if (pid == -1) {
                perror("fork(worker)");
                wake_blocked_waiters(state);
                break;
            }
            if (pid == 0) {
                /* Worker child: close unused read end of alert pipe */
                if (close(alert_fd[0]) == -1) {
                    perror("worker close(alert_fd[0])");
                }
                run_worker_process(state, alert_fd[1], log_file_sem);
                if (close(alert_fd[1]) == -1) {
                    perror("worker close(alert_fd[1])");
                }
                sem_close(alert_sem);
                sem_close(log_file_sem);
                munmap(state, sizeof(SharedState));
                _exit(EXIT_SUCCESS);
            }
            child_pids[spawned++] = pid;
        }
    }

    /* Fork 1 alert/CLI child process */
    if (spawned == DEFAULT_WORKERS + 1) {
        pid_t alert_pid = fork();
        if (alert_pid == -1) {
            perror("fork(alert_cli)");
            wake_blocked_waiters(state);
        } else if (alert_pid == 0) {
            /* Alert child: close unused write end of alert pipe */
            if (close(alert_fd[1]) == -1) {
                perror("alert close(alert_fd[1])");
            }
            run_alert_cli_process(state, alert_fd[0], alert_sem);
            if (close(alert_fd[0]) == -1) {
                perror("alert close(alert_fd[0])");
            }
            sem_close(alert_sem);
            sem_close(log_file_sem);
            munmap(state, sizeof(SharedState));
            _exit(EXIT_SUCCESS);
        } else {
            child_pids[spawned++] = alert_pid;
        }
    }

    /* Coordinator parent does not read or write the alert pipe directly */
    if (close(alert_fd[0]) == -1) {
        perror("parent close(alert_fd[0])");
    }
    if (close(alert_fd[1]) == -1) {
        perror("parent close(alert_fd[1])");
    }

    /* Coordinator waits for SIGINT, CLI 'quit', or --stress completion + drain */
    if (spawned == total_children) {
        struct timespec drain_start = {0, 0};
        int draining = 0;

        while (!shutdown_flag && state->metrics.running) {
            if (stress_mode && state->metrics.stress_done) {
                if (state->ring.count <= 0) {
                    break;
                }
                if (!draining) {
                    clock_gettime(CLOCK_MONOTONIC, &drain_start);
                    draining = 1;
                } else {
                    struct timespec now_ts;
                    clock_gettime(CLOCK_MONOTONIC, &now_ts);
                    if ((now_ts.tv_sec - drain_start.tv_sec) >= 2) {
                        break;
                    }
                }
            }
            struct timespec ts = {0, 50000000L}; /* 50 ms */
            nanosleep(&ts, NULL);
        }
    }

    /* Graceful shutdown: signal all processes & wake any blocked condition waiters */
    printf("\n[PulseLog] Shutting down coordinator...\n");
    wake_blocked_waiters(state);

    /* Reap all forked child processes to prevent zombies */
    for (int i = 0; i < spawned; i++) {
        int status = 0;
        while (waitpid(child_pids[i], &status, 0) == -1) {
            if (errno == EINTR) {
                continue;
            }
            perror("waitpid");
            break;
        }
    }

    if (stress_mode) {
        uint64_t total_lines = count_all_system_log_lines();
        uint64_t prod = state->metrics.total_produced;
        uint64_t cons = state->metrics.total_consumed;
        uint64_t rots = state->metrics.rotations_count;
        int retained_capped = (rots > MAX_ROTATED_FILES);
        int ok = (prod == STRESS_TOTAL_LOGS && cons == prod &&
                  (retained_capped || total_lines == prod));

        printf("\n========================================================================\n");
        printf("  PulseLog --stress Integrity Summary (Target: %d logs)\n", STRESS_TOTAL_LOGS);
        printf("========================================================================\n");
        printf("  total_produced        : %lu\n", (unsigned long)prod);
        printf("  total_consumed        : %lu\n", (unsigned long)cons);
        printf("  system.log* lines     : %lu%s\n",
               (unsigned long)total_lines,
               retained_capped ? " (capped by MAX_ROTATED_FILES=5 retention)" : "");
        printf("  rotations_count       : %lu\n", (unsigned long)rots);
        printf("  dropped_or_corrupted  : %lu\n", (unsigned long)state->metrics.dropped_or_corrupted);
        printf("  Integrity Check       : %s\n", ok ? "PASS (100%% lossless)" : "MISMATCH");
        printf("========================================================================\n");
    }

    /* Close and unlink named POSIX semaphores */
    if (sem_close(alert_sem) == -1) {
        perror("sem_close(alert_sem)");
    }
    if (sem_close(log_file_sem) == -1) {
        perror("sem_close(log_file_sem)");
    }
    if (sem_unlink(SEM_ALERT_NAME) == -1 && errno != ENOENT) {
        perror("sem_unlink(alert_sem)");
    }
    if (sem_unlink(SEM_LOG_NAME) == -1 && errno != ENOENT) {
        perror("sem_unlink(log_file_sem)");
    }

    /* Unmap and unlink POSIX shared memory */
    cleanup_shared_memory(state);

    printf("[PulseLog] Clean shutdown complete.\n");
    return EXIT_SUCCESS;
}
