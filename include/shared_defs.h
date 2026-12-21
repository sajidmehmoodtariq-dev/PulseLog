#ifndef SHARED_DEFS_H
#define SHARED_DEFS_H

/*
 * Expose POSIX.1-2008 APIs (shm_open, sigaction, clock_gettime, nanosleep)
 * cleanly under -Wall -Wextra -Werror.
 */
#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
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
 * Phase 1 Constants
 * ============================================================================ */

#define BUFFER_SIZE         64
#define MAX_LOG_LINE        256
#define MAX_SOURCE_LEN      32
#define MAX_REAL_LOG_LINES  200
#define DEFAULT_WORKERS     2

#define SHM_NAME            "/pulselog_shm"
#define REAL_LOGS_PATH      "data/real_logs.txt"
#define SYSTEM_LOG_PATH     "system.log"

/* ============================================================================
 * Phase 1 Shared Data Structures
 * ============================================================================ */

typedef enum {
    LOG_INFO = 0,
    LOG_WARN = 1,
    LOG_ERROR = 2,
    LOG_CRIT = 3
} LogLevel;

typedef struct {
    uint64_t        seq_id;
    struct timespec timestamp;
    int             producer_id;
    LogLevel        level;
    char            source[MAX_SOURCE_LEN];
    char            message[MAX_LOG_LINE];
} LogEntry;

typedef struct {
    LogEntry        entries[BUFFER_SIZE];
    int             head;
    int             tail;
    int             count;
    pthread_mutex_t mutex;
    pthread_cond_t  not_full;
    pthread_cond_t  not_empty;
} RingBuffer;

typedef struct {
    uint64_t              total_produced;
    uint64_t              total_consumed;
    uint64_t              total_errors;
    volatile sig_atomic_t running;
} SystemMetrics;

typedef struct {
    RingBuffer      ring;
    SystemMetrics   metrics;
    pthread_mutex_t metrics_mutex;
} SharedState;

/* ============================================================================
 * Module Prototypes (Phase 1)
 * ============================================================================ */

/* src/main_coordinator.c (Sajid Mahmood Tariq) */
SharedState *init_shared_memory(void);
void cleanup_shared_memory(SharedState *state);
int setup_signal_handlers(void);

/* src/producer_ringbuf.c (Mian Saadullah) */
int ringbuf_init(RingBuffer *rb);
void ringbuf_destroy(RingBuffer *rb);
int ringbuf_push(SharedState *state, const LogEntry *entry);
int load_real_logs(char lines[MAX_REAL_LOG_LINES][MAX_LOG_LINE]);
void run_producer_subsystem(SharedState *state);

/* src/worker_rotator.c (Muhammad Junaid) */
int ringbuf_pop(SharedState *state, LogEntry *out_entry);
void run_worker_process(SharedState *state);

/* src/alert_cli.c (Adeel Masih) */
void run_alert_cli_process(SharedState *state);

#endif /* SHARED_DEFS_H */
