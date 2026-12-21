# PulseLog — Phase 1 (Core Processes, Threads & Basic Flow)

**Phase 1** establishes the foundational multi-process and multi-threaded architecture of **PulseLog** in pure POSIX C: process creation (`fork`), producer threads (`pthread_create`), POSIX shared memory (`shm_open`, `ftruncate`, `mmap`), `sigaction()` signal handling, and basic file logging to `system.log`.

---

## Group 4 Team & Phase 1 Responsibilities

| Team Member | Assigned File | Phase 1 Responsibilities |
| :--- | :--- | :--- |
| **Sajid Mahmood Tariq** | `src/main_coordinator.c` | Allocates and maps POSIX shared memory (`shm_open`, `ftruncate`, `mmap`), forks the producer, worker, and alert/CLI child processes, traps `SIGINT`/`SIGTERM` via `sigaction()`, reaps children with `waitpid()`, and unlinks shared memory (`munmap`, `shm_unlink`). |
| **Mian Saadullah** | `src/producer_ringbuf.c` | Loads real Linux log lines from `data/real_logs.txt` and spawns 4 producer threads (`auth-svc`, `payment-api`, `db-shard`, `gateway`) via `pthread_create()` pushing `LogEntry` items into the shared `RingBuffer`. |
| **Muhammad Junaid** | `src/worker_rotator.c` | Runs 2 forked worker processes popping entries from the `RingBuffer`, printing worker PIDs, and appending formatted log lines to `system.log` via POSIX `open()`/`write()`. |
| **Adeel Masih** | `src/alert_cli.c` | Runs the Phase 1 alert/CLI child process waiting on shutdown with a simple text CLI supporting `stats` and `quit`. |

---

## Build, Run & Cleanup Verification (Ubuntu / WSL)

1. **Compile:**
   ```bash
   make clean && make
   ```

2. **Run:**
   ```bash
   ./pulselog
   ```
   Type `stats` to view live counters, or `quit` (or press `Ctrl+C`) to trigger graceful shutdown.

3. **Verify OS Cleanup after Exit:**
   ```bash
   ls /dev/shm
   ps aux | grep pulselog
   ```
   Confirm `/dev/shm/pulselog_shm` is unlinked and no zombie `pulselog` processes remain.
