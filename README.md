# PulseLog — Multi-Client Log Aggregator & Anomaly Alert Engine

**PulseLog** is a pure C (POSIX / Linux) multi-process and multi-threaded log ingestion, anomaly detection, and log rotation engine built for our 5th-semester Operating Systems course project on Ubuntu / WSL.

It demonstrates core OS primitives—POSIX shared memory (`shm_open`, `mmap`), process-shared mutexes and condition variables (`pthread_mutex_t`, `pthread_cond_t`), named semaphores (`sem_open`), anonymous IPC pipes (`pipe`), process lifecycle (`fork`, `waitpid`), signal handling (`sigaction`), `select()` I/O multiplexing, and size-based log rotation (`fstat`, `rename`)—with zero external libraries or GUI frameworks.

---

## Group 4 Team & File-per-Student Architecture

| Team Member | Assigned File | Responsibilities & OS Primitives |
| :--- | :--- | :--- |
| **Sajid Mahmood Tariq** | `src/main_coordinator.c` | Creates and maps POSIX shared memory (`shm_open`, `ftruncate`, `mmap`), initializes named semaphores (`sem_open`) and the unnamed IPC `pipe()`, forks the producer, worker, and alert/CLI child processes, traps `SIGINT`/`SIGTERM` via `sigaction()`, orchestrates `--stress` and `--no-sync` modes, and performs deterministic teardown (`waitpid`, `munmap`, `shm_unlink`, `sem_close`, `sem_unlink`). |
| **Mian Saadullah** | `src/producer_ringbuf.c` | Spawns 4 producer threads (`pthread_create`) simulating `auth-svc`, `payment-api`, `db-shard`, and `gateway`, loads real Linux log lines from `data/real_logs.txt`, implements bounded `ringbuf_push()` using `PTHREAD_PROCESS_SHARED` mutex/condvars (`not_full` / `not_empty`), supports `--no-sync` race-condition demonstration, and runs the 5,000-log `--stress` burst. |
| **Muhammad Junaid** | `src/worker_rotator.c` | Runs inside 2 forked worker child processes, implements `ringbuf_pop()`, tracks a rolling 20-log error-rate sliding window (`ERROR`/`CRIT > 20%`) to emit `AlertMsg` structs over `alert_fd[1]`, and writes formatted logs to `system.log` via POSIX `open()`/`write()` under `sem_wait()`/`sem_post()` with `fstat()` + `rename()` rotation at `51200` bytes. |
| **Adeel Masih** | `src/alert_cli.c` | Runs the Alert Engine & Interactive CLI child process, multiplexes `alert_fd[0]` and `STDIN_FILENO` with `select()`, enforces a 3-second per-service cooldown rate-limiter using `sem_wait()` + `clock_gettime(CLOCK_MONOTONIC, ...)` before writing `alerts.log`, renders a live ANSI terminal dashboard, and handles `pause`, `resume`, `spike`, `flush`, `stats`, and `quit`. |

**Shared Infrastructure:**
- `include/shared_defs.h` — Shared structs (`LogEntry`, `RingBuffer`, `SystemMetrics`, `SharedState`, `AlertMsg`), constants (`BUFFER_SIZE 64`, `MAX_LOG_SIZE 51200`), and module prototypes.
- `Makefile` — Strict build using `gcc -Wall -Wextra -Werror -pthread -Iinclude` and `-pthread -lrt`.
- `data/real_logs.txt` — Real Linux log lines (pre-seeded; refreshable via `make logs`).

---

## Repository Branches

| Branch | Scope |
| :--- | :--- |
| `phase-1` | **Phase 1:** Core processes (`fork`), producer threads (`pthread_create`), POSIX shared memory (`shm_open`/`mmap`), `sigaction()` cleanup, and basic file logging. |
| `phase-2` | **Phase 2:** Phase 1 + `PTHREAD_PROCESS_SHARED` mutex/condvar synchronization, named semaphores, IPC `pipe()` alerts with 3-second cooldown, `fstat()`/`rename()` log rotation, and `--no-sync` demo. |
| `main` | **Full Project (Phases 1–3):** Complete Phase 1 & 2 features + live ANSI terminal dashboard (`select()`), interactive CLI commands (`pause`, `resume`, `spike`, `flush`, `stats`, `quit`), and `--stress` 5,000-log integrity benchmark. |

---

## Build & Run (Ubuntu / WSL)

1. **(Optional) Refresh `data/real_logs.txt` from local Linux logs:**
   ```bash
   make logs
   ```

2. **Compile with strict flags:**
   ```bash
   make
   ```

3. **Run Interactive Mode (Live ANSI Dashboard + CLI):**
   ```bash
   ./pulselog
   ```
   Interactive commands: `pause`, `resume`, `spike`, `flush`, `stats`, `quit`.

4. **Run 5,000-Log Stress Benchmark:**
   ```bash
   ./pulselog --stress
   ```

5. **Run Unsynchronized Race-Condition Demo:**
   ```bash
   ./pulselog --no-sync
   ```
