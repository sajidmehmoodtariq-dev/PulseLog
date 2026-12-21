# PulseLog - Multi-Client Log Aggregator & Anomaly Alert Engine
# Pure C (POSIX / Linux) build configuration

CC      := gcc
CFLAGS  := -Wall -Wextra -Werror -pthread -Iinclude
LDFLAGS := -pthread -lrt

SRC_DIR := src
OBJ_DIR := build
INC_DIR := include

SRCS := \
	$(SRC_DIR)/main_coordinator.c \
	$(SRC_DIR)/producer_ringbuf.c \
	$(SRC_DIR)/worker_rotator.c \
	$(SRC_DIR)/alert_cli.c

OBJS := $(patsubst $(SRC_DIR)/%.c,$(OBJ_DIR)/%.o,$(SRCS))
DEPS := $(INC_DIR)/shared_defs.h

TARGET := pulselog

.PHONY: all clean logs run nosync

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $^ $(LDFLAGS)

$(OBJ_DIR)/%.o: $(SRC_DIR)/%.c $(DEPS) | $(OBJ_DIR)
	$(CC) $(CFLAGS) -c -o $@ $<

$(OBJ_DIR):
	mkdir -p $(OBJ_DIR)

# Optional: refresh data/real_logs.txt from local Linux logs using POSIX /bin/sh
logs:
	@mkdir -p data
	@if command -v journalctl >/dev/null 2>&1 && journalctl -n 200 --no-pager >/dev/null 2>&1; then \
		journalctl -n 200 --no-pager > data/real_logs.txt; \
	elif [ -r /var/log/syslog ]; then \
		tail -n 200 /var/log/syslog > data/real_logs.txt; \
	elif [ -r /var/log/dpkg.log ]; then \
		tail -n 200 /var/log/dpkg.log > data/real_logs.txt; \
	else \
		echo "Using existing data/real_logs.txt seed."; \
	fi

run: all
	./$(TARGET)

nosync: all
	./$(TARGET) --no-sync

clean:
	rm -rf $(OBJ_DIR) $(TARGET) system.log system.log.* alerts.log
