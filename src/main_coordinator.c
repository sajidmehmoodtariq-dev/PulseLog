/*
 * main_coordinator.c - PulseLog Phase 1 Coordinator & Lifecycle Manager
 * Assigned to: Sajid Mahmood Tariq
 *
 * Phase 1 Scope:
 *   1. Create and zero-initialize POSIX shared memory (shm_open, ftruncate, mmap).
 *   2. Fork producer, worker, and alert/CLI child processes.
 *   3. Trap SIGINT/SIGTERM via sigaction() to set shutdown_flag = 1, wake blocked
 *      waiters, reap children with waitpid(), and tear down shared memory (munmap, shm_unlink).
 */

#include "shared_defs.h"

static volatile sig_atomic_t shutdown_flag = 0;

static void handle_shutdown_signal(int sig) {
    (void)sig;
    shutdown_flag = 1;
}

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

SharedState *init_shared_memory(void) {
    if (shm_unlink(SHM_NAME) == -1 && errno != ENOENT) {
        perror("shm_unlink(stale)");
    }

    int shm_fd = shm_open(SHM_NAME, O_CREAT | O_EXCL | O_RDWR, 0666);
    if (shm_fd == -1) {
        perror("shm_open");
        return NULL;
    }

    if (ftruncate(shm_fd, (off_t)sizeof(SharedState)) == -1) {
        perror("ftruncate");
        close(shm_fd);
        shm_unlink(SHM_NAME);
        return NULL;
    }

    SharedState *state = mmap(NULL, sizeof(SharedState),
                              PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    if (state == MAP_FAILED) {
        perror("mmap");
        close(shm_fd);
        shm_unlink(SHM_NAME);
        return NULL;
    }

    if (close(shm_fd) == -1) {
        perror("close(shm_fd)");
    }

    memset(state, 0, sizeof(SharedState));
    state->metrics.running = 1;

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

static void wake_blocked_waiters(SharedState *state) {
    state->metrics.running = 0;
    if (pthread_mutex_lock(&state->ring.mutex) == 0) {
        pthread_cond_broadcast(&state->ring.not_full);
        pthread_cond_broadcast(&state->ring.not_empty);
        pthread_mutex_unlock(&state->ring.mutex);
    }
}

int main(void) {
    printf("[PulseLog Phase 1] Starting coordinator (PID=%d)...\n", (int)getpid());

    if (setup_signal_handlers() != 0) {
        return EXIT_FAILURE;
    }

    SharedState *state = init_shared_memory();
    if (state == NULL) {
        return EXIT_FAILURE;
    }

    const int total_children = DEFAULT_WORKERS + 2;
    pid_t child_pids[DEFAULT_WORKERS + 2];
    int spawned = 0;

    /* Fork producer child process */
    pid_t prod_pid = fork();
    if (prod_pid == -1) {
        perror("fork(producer)");
        wake_blocked_waiters(state);
    } else if (prod_pid == 0) {
        run_producer_subsystem(state);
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
                run_worker_process(state);
                munmap(state, sizeof(SharedState));
                _exit(EXIT_SUCCESS);
            }
            child_pids[spawned++] = pid;
        }
    }

    /* Fork alert/CLI stub child process */
    if (spawned == DEFAULT_WORKERS + 1) {
        pid_t alert_pid = fork();
        if (alert_pid == -1) {
            perror("fork(alert_cli)");
            wake_blocked_waiters(state);
        } else if (alert_pid == 0) {
            run_alert_cli_process(state);
            munmap(state, sizeof(SharedState));
            _exit(EXIT_SUCCESS);
        } else {
            child_pids[spawned++] = alert_pid;
        }
    }

    if (spawned == total_children) {
        while (!shutdown_flag && state->metrics.running) {
            struct timespec ts = {0, 100000000L};
            nanosleep(&ts, NULL);
        }
    }

    printf("\n[PulseLog Phase 1] Shutting down coordinator...\n");
    wake_blocked_waiters(state);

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

    cleanup_shared_memory(state);
    printf("[PulseLog Phase 1] Clean shutdown complete.\n");
    return EXIT_SUCCESS;
}
