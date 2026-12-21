#ifndef SHARED_DEFS_H
#define SHARED_DEFS_H

/*
 * Expose POSIX.1-2008 APIs (shm_open, sigaction, clock_gettime, fstat,
 * nanosleep, pthread_mutexattr_setpshared, etc.) cleanly under -Wall -Wextra -Werror.
 */
#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

/* ============================================================================
 * System-Wide Constants & Tunables
 * ============================================================================ */

#define BUFFER_SIZE          64          /* Bounded ring-buffer capacity (entries) */
#define MAX_LOG_SIZE         51200       /* 50 KB threshold before system.log rotation */
#define MAX_LOG_LINE         256         /* Max characters per log message */
#define MAX_SOURCE_LEN       32          /* Max characters for producer/source name */
#define MAX_REAL_LOG_LINES   200         /* Max lines cached from data/real_logs.txt */

#define ERROR_WINDOW_SIZE    20          /* Rolling window size for anomaly detection */
#define ERROR_THRESHOLD_PCT  30.0        /* Trigger alert if rolling error rate >= 30% */
#define ALERT_COOLDOWN_SEC   3           /* Minimum seconds between persisted alerts */

#define DEFAULT_PRODUCERS    3           /* Default producer threads in producer process */
#define DEFAULT_WORKERS      2           /* Default worker child processes */
#define MAX_ROTATED_FILES    5           /* Keep up to 5 rotated system.log backups */
#define STRESS_TOTAL_LOGS    5000        /* Total log entries produced in --stress mode */

/* POSIX IPC object names (visible under /dev/shm on Linux) */
#define SHM_NAME             "/pulselog_shm"
#define SEM_LOG_NAME         "/pulselog_sem_log"
#define SEM_ALERT_NAME       "/pulselog_sem_alert"

/* File paths relative to project root */
#define REAL_LOGS_PATH       "data/real_logs.txt"
#define SYSTEM_LOG_PATH      "system.log"
#define ALERTS_LOG_PATH      "alerts.log"

/* ============================================================================
 * Enumerations & Shared Data Structures
 * ============================================================================ */

typedef enum {
    LOG_INFO = 0,
    LOG_WARN = 1,
    LOG_ERROR = 2,
    LOG_CRIT = 3
} LogLevel;

/*
 * Single log event stored inside the shared-memory RingBuffer.
 */
typedef struct {
    uint64_t        seq_id;                      /* Monotonic sequence number */
    struct timespec timestamp;                   /* CLOCK_REALTIME capture time */
    int             producer_id;                 /* Logical producer thread ID */
    LogLevel        level;                       /* Severity classification */
    char            source[MAX_SOURCE_LEN];      /* Originating service/tag */
    char            message[MAX_LOG_LINE];       /* Sanitized log payload */
} LogEntry;

/*
 * Bounded circular buffer placed in POSIX shared memory.
 * Uses PTHREAD_PROCESS_SHARED mutex & condition variables so producer threads
 * and forked worker processes synchronize safely across address spaces.
 */
typedef struct {
    LogEntry        entries[BUFFER_SIZE];
    int             head;                        /* Next write index (producers) */
    int             tail;                        /* Next read index (workers) */
    int             count;                       /* Current occupancy [0..BUFFER_SIZE] */
    pthread_mutex_t mutex;                       /* Protects head, tail, count, entries */
    pthread_cond_t  not_full;                    /* Signaled when a worker pops an item */
    pthread_cond_t  not_empty;                   /* Signaled when a producer pushes an item */
} RingBuffer;

/*
 * Global telemetry & runtime control flags stored in POSIX shared memory.
 * Enables lock-free/coordinated visibility across coordinator, producers,
 * workers, and the ANSI CLI dashboard.
 */
typedef struct {
    uint64_t        total_produced;              /* Total log entries pushed */
    uint64_t        total_consumed;              /* Total log entries popped by workers */
    uint64_t        total_errors;                /* Total ERROR/CRIT logs observed */
    uint64_t        total_alerts;                /* Total alerts emitted to alerts.log */
    uint64_t        rotations_count;             /* Number of system.log rotations */
    uint64_t        dropped_or_corrupted;        /* Counter for --no-sync race anomalies */

    double          current_error_rate;          /* Latest rolling 20-log error % */
    struct timespec last_alert_time;             /* Used by cooldown rate-limiter */

    int             sync_enabled;                /* 1 = normal mutex/cond; 0 = --no-sync demo */
    int             stress_mode;                 /* 1 = --stress 5000-log benchmark */
    int             stress_done;                 /* 1 = producers finished 5000 entries */
    int             paused;                      /* 1 = producers paused via CLI */
    int             spike_requested;             /* >0 = inject burst of ERROR logs */
    int             flush_requested;             /* 1 = CLI requested immediate log flush */
    volatile sig_atomic_t running;               /* 1 = active; 0 = graceful shutdown */
} SystemMetrics;

/*
 * Unified POSIX shared-memory layout mapped via shm_open() + mmap().
 */
typedef struct {
    RingBuffer      ring;
    SystemMetrics   metrics;
    pthread_mutex_t metrics_mutex;               /* Process-shared mutex for SystemMetrics */
} SharedState;

/*
 * Fixed-size message written to the anonymous IPC pipe() by worker processes
 * and read by the Alert Engine child process (alert_cli.c).
 * Kept <= PIPE_BUF (4096 bytes) to guarantee atomic POSIX pipe writes.
 */
typedef struct {
    pid_t           worker_pid;                  /* PID of the detecting worker */
    struct timespec timestamp;                   /* Time anomaly was detected */
    double          error_rate_pct;              /* Rolling error percentage */
    int             error_count;                 /* Errors in rolling window */
    int             window_size;                 /* Rolling window size (ERROR_WINDOW_SIZE) */
    LogLevel        severity;                    /* Highest severity in burst */
    char            summary[MAX_LOG_LINE];       /* Human-readable alert description */
} AlertMsg;

/* ============================================================================
 * Module 1: src/main_coordinator.c (Sajid Mahmood Tariq)
 * ============================================================================ */

/*
 * Allocates and maps POSIX shared memory (shm_open + ftruncate + mmap) and
 * initializes process-shared synchronization primitives and named semaphores.
 */
SharedState *init_shared_memory(int sync_enabled);

/*
 * Unmaps and unlinks POSIX shared memory and named semaphores on shutdown.
 */
void cleanup_shared_memory(SharedState *state);

/*
 * Installs sigaction() handlers for SIGINT, SIGTERM, and SIGCHLD.
 */
int setup_signal_handlers(void);

/* ============================================================================
 * Module 2: src/producer_ringbuf.c (Mian Saadullah)
 * ============================================================================ */

/*
 * Initializes the RingBuffer with PTHREAD_PROCESS_SHARED mutex & condvars.
 */
int ringbuf_init(RingBuffer *rb);

/*
 * Destroys RingBuffer synchronization primitives during coordinator teardown.
 */
void ringbuf_destroy(RingBuffer *rb);

/*
 * Pushes a LogEntry into the bounded RingBuffer (blocks on not_full when sync_enabled=1,
 * or intentionally races without locks when --no-sync is active).
 */
int ringbuf_push(SharedState *state, const LogEntry *entry);

/*
 * Loads up to MAX_REAL_LOG_LINES from data/real_logs.txt into memory.
 * Returns number of lines loaded, or -1 on error.
 */
int load_real_logs(char lines[MAX_REAL_LOG_LINES][MAX_LOG_LINE]);

/*
 * Entry point for the Producer child process: spawns DEFAULT_PRODUCERS pthreads,
 * streams real log lines, and handles burst spike injection.
 */
void run_producer_subsystem(SharedState *state);

/* ============================================================================
 * Module 3: src/worker_rotator.c (Muhammad Junaid)
 * ============================================================================ */

/*
 * Pops a LogEntry from the bounded RingBuffer (blocks on not_empty when sync_enabled=1).
 * Returns 0 on success, -1 on shutdown.
 */
int ringbuf_pop(SharedState *state, LogEntry *out_entry);

/*
 * Appends a formatted LogEntry to system.log under a named POSIX semaphore,
 * checking fstat() size and performing rename() rotation if >= MAX_LOG_SIZE.
 */
int write_system_log_with_rotation(SharedState *state, sem_t *log_sem, const LogEntry *entry);

/*
 * Entry point for each Worker child process: pops logs, maintains a rolling
 * ERROR_WINDOW_SIZE detector, writes AlertMsg to alert_pipe_fd, and logs to disk.
 */
void run_worker_process(SharedState *state, int alert_pipe_write_fd, sem_t *log_sem);

/* ============================================================================
 * Module 4: src/alert_cli.c (Adeel Masih)
 * ============================================================================ */

/*
 * Writes an AlertMsg to alerts.log protected by a named semaphore and a
 * clock_gettime() cooldown rate-limiter (ALERT_COOLDOWN_SEC).
 */
int write_alert_with_cooldown(SharedState *state, sem_t *alert_sem, const AlertMsg *alert);

/*
 * Renders the live ANSI terminal dashboard using current SystemMetrics.
 */
void render_dashboard(SharedState *state, const AlertMsg *last_alert);

/*
 * Processes a non-blocking CLI command: pause, resume, spike, flush, stats, quit.
 */
void process_cli_command(SharedState *state, const char *cmd);

/*
 * Entry point for the Alert Engine & Interactive CLI child process:
 * reads AlertMsg structs from alert_pipe_read_fd and polls stdin non-blockingly.
 */
void run_alert_cli_process(SharedState *state, int alert_pipe_read_fd, sem_t *alert_sem);

#endif /* SHARED_DEFS_H */
