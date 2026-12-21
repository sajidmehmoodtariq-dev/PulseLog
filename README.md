# PulseLog — Phase 2 (Synchronization, IPC Pipe & File Rotation)

**Phase 2** builds on Phase 1 by adding full cross-process synchronization, IPC anomaly alerting, size-based log rotation, and an unsynchronized race-condition demo (`--no-sync`).

---

## Group 4 Team & Phase 2 Responsibilities

| Team Member | Assigned File | Phase 2 Responsibilities |
| :--- | :--- | :--- |
| **Sajid Mahmood Tariq** | `src/main_coordinator.c` | Manages POSIX shared memory (`shm_open`, `ftruncate`, `mmap`), named semaphores (`log_file_sem`, `alert_sem`), unnamed IPC `pipe(alert_fd)`, `--no-sync` flag, `sigaction()` shutdown, `waitpid()`, and IPC cleanup. |
| **Mian Saadullah** | `src/producer_ringbuf.c` | Runs 4 producer threads (`pthread_create`) pushing `data/real_logs.txt` lines into `RingBuffer` with `PTHREAD_PROCESS_SHARED` mutex & `not_full`/`not_empty` condition variables, plus `--no-sync` mode. |
| **Muhammad Junaid** | `src/worker_rotator.c` | Pops entries via `ringbuf_pop()`, evaluates a rolling 20-log error-rate window (`ERROR`/`CRIT > 20%`) to send `AlertMsg` structs over `alert_fd[1]`, and writes `system.log` under `log_file_sem` with `fstat()` + `rename()` rotation at `51200` bytes. |
| **Adeel Masih** | `src/alert_cli.c` | Reads `AlertMsg` structs from `alert_fd[0]`, enforces a 3-second per-service cooldown using `sem_wait(alert_sem)` and `clock_gettime(CLOCK_MONOTONIC, ...)` before writing `alerts.log`, and provides a simple `stats` / `quit` CLI. |

---

## Synchronization & IPC Primitives Used

- **POSIX Shared Memory (`shm_open`, `ftruncate`, `mmap`):** Shares `RingBuffer` and `SystemMetrics` across coordinator, producer, worker, and alert processes.
- **Process-Shared Mutex & Condition Variables (`PTHREAD_PROCESS_SHARED`):** `rb->mutex`, `rb->not_full`, and `rb->not_empty` coordinate bounded buffer access across processes.
- **Named POSIX Semaphores (`sem_open`):** `log_file_sem` serializes `system.log` writes and rotations; `alert_sem` serializes `alerts.log` cooldown checks and writes.
- **Unnamed IPC Pipe (`pipe(alert_fd)`):** Streams fixed-size `AlertMsg` structs from workers to the Alert Engine.

---

## Build & Manual Verification (Ubuntu / WSL)

1. **Compile:**
   ```bash
   make clean && make
   ```

2. **Run:**
   ```bash
   ./pulselog
   # Or demonstrate unsynchronized race anomalies:
   ./pulselog --no-sync
   ```
   Use `stats` to inspect counters and `quit` (or `Ctrl+C`) to exit.

3. **Verify Log Rotation & Alert Rate-Limiting:**
   ```bash
   ls -lh system.log*
   cat alerts.log
   ```
