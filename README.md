# PulseLog — Multi-Client Log Aggregator & Anomaly Alert Engine

**PulseLog** is a pure C (POSIX / Linux) multi-process and multi-threaded log aggregation, anomaly detection, and log rotation engine built for a 5th-semester Operating Systems project on Ubuntu / WSL.

It demonstrates core OS primitives—POSIX shared memory (`shm_open`, `mmap`), process-shared mutexes and condition variables (`pthread_mutex_t`, `pthread_cond_t`), named semaphores (`sem_open`), anonymous IPC pipes (`pipe`), process lifecycle (`fork`, `waitpid`), signal handling (`sigaction`), and file metadata rotation (`fstat`, `rename`)—without any external libraries or GUI frameworks.

---

## Team & Modular Ownership

Each team member owns a dedicated `.c` module so responsibilities are cleanly separated and independently defensible:

| Team Member | Assigned File | Responsibilities & OS Concepts |
| :--- | :--- | :--- |
| **Sajid Mahmood Tariq** | `src/main_coordinator.c` | Creates and maps POSIX shared memory (`shm_open` + `ftruncate` + `mmap`), initializes named semaphores (`sem_open`) and IPC `pipe()`, forks the producer, worker, and alert/CLI child processes, installs `sigaction()` signal traps (`SIGINT`, `SIGTERM`, `SIGCHLD`), and performs deterministic teardown (`munmap`, `shm_unlink`, `sem_close`, `sem_unlink`, `waitpid`). |
| **Mian Saadullah** | `src/producer_ringbuf.c` | Spawns multi-threaded log producers (`pthread_create`), ingests real Linux log lines from `data/real_logs.txt`, implements the bounded `RingBuffer` push using `PTHREAD_PROCESS_SHARED` `pthread_mutex_t` and `pthread_cond_t` (`not_full` / `not_empty`), supports burst error-spike injection, and provides the `--no-sync` toggle to demonstrate race conditions when synchronization is disabled. |
| **Muhammad Junaid** | `src/worker_rotator.c` | Runs inside forked worker child processes, pops entries from the shared `RingBuffer`, maintains a rolling 20-log error-rate window (`ERROR_WINDOW_SIZE`) to detect anomaly spikes (`>= 30%` errors), writes `AlertMsg` structs to the IPC pipe, and writes formatted entries to `system.log` under a named semaphore with size-based log rotation (`fstat` + `rename` at `51200` bytes). |
| **Adeel Masih** | `src/alert_cli.c` | Runs the Alert Engine & Interactive CLI child process, reads `AlertMsg` structs from the IPC pipe, enforces a `clock_gettime()` cooldown rate-limiter (`ALERT_COOLDOWN_SEC`) before persisting to `alerts.log` under a named semaphore, renders a live ANSI terminal dashboard, and handles non-blocking CLI commands (`pause`, `resume`, `spike`, `flush`, `stats`, `quit`). |

**Shared Infrastructure:**
- `include/shared_defs.h` — Shared structs (`LogEntry`, `RingBuffer`, `SystemMetrics`, `SharedState`, `AlertMsg`), system constants (`BUFFER_SIZE 64`, `MAX_LOG_SIZE 51200`), and module prototypes.
- `Makefile` — Strict compilation with `gcc -Wall -Wextra -Werror -pthread -lrt`.
- `data/real_logs.txt` — Pre-seeded real Linux log dataset (optionally refreshed via `make logs` using `/bin/sh`).

---

## Project Structure

```text
PulseLog/
├── include/
│   └── shared_defs.h          # Shared structs, constants, and prototypes
├── src/
│   ├── main_coordinator.c     # Sajid Mahmood Tariq
│   ├── producer_ringbuf.c     # Mian Saadullah
│   ├── worker_rotator.c       # Muhammad Junaid
│   └── alert_cli.c            # Adeel Masih
├── data/
│   └── real_logs.txt          # Real Linux log lines (pre-seeded; refreshable via make logs)
├── Makefile
└── README.md
```

---

## Build & Run (Ubuntu / WSL)

1. **(Optional) Refresh `data/real_logs.txt` from local system logs:**
   ```bash
   make logs
   ```
   *(If `journalctl`, `/var/log/syslog`, or `/var/log/dpkg.log` are unavailable in a minimal WSL environment, the pre-seeded `data/real_logs.txt` is used automatically.)*

2. **Compile with strict flags:**
   ```bash
   make
   ```

3. **Run PulseLog:**
   ```bash
   ./pulselog
   ```
   Or run the `--no-sync` race-condition demonstration mode:
   ```bash
   ./pulselog --no-sync
   ```

4. **Interactive CLI Commands:**
   - `pause` — Pause log production
   - `resume` — Resume log production
   - `spike` — Inject a burst of `ERROR`/`CRIT` logs to trigger anomaly alerts
   - `flush` — Request an immediate log flush
   - `stats` — Print detailed throughput and error-rate metrics
   - `quit` — Trigger graceful multi-process shutdown and IPC cleanup
