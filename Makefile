# PulseLog - Multi-Client Log Aggregator & Anomaly Alert Engine
# Pure C (POSIX / Linux) build configuration

CC      := gcc
CFLAGS  := -Wall -Wextra -Werror -pthread -Iinclude
LDFLAGS := -pthread -lrt

SRC_DIR := src
OBJ_DIR := build
INC_DIR := include

SRCS := $(wildcard $(SRC_DIR)/*.c)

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
	@HOST="$$(hostname 2>/dev/null || uname -n)"; \
	TMP_FILE="data/.real_logs.tmp"; \
	: > "$$TMP_FILE"; \
	if command -v journalctl >/dev/null 2>&1; then \
		journalctl -b --no-pager 2>/dev/null | grep -F "$$HOST" | tail -n 200 > "$$TMP_FILE"; \
		if [ "$$(wc -l < "$$TMP_FILE")" -lt 20 ]; then \
			journalctl --no-pager 2>/dev/null | grep -F "$$HOST" | tail -n 200 > "$$TMP_FILE"; \
		fi; \
		if [ "$$(wc -l < "$$TMP_FILE")" -lt 20 ]; then \
			journalctl -b -n 200 --no-pager 2>/dev/null > "$$TMP_FILE"; \
		fi; \
	fi; \
	if [ ! -s "$$TMP_FILE" ] && [ -r /var/log/syslog ]; then \
		grep -F "$$HOST" /var/log/syslog 2>/dev/null | tail -n 200 > "$$TMP_FILE"; \
	fi; \
	if [ ! -s "$$TMP_FILE" ] && [ -r /var/log/dpkg.log ]; then \
		tail -n 200 /var/log/dpkg.log 2>/dev/null > "$$TMP_FILE"; \
	fi; \
	if [ -s "$$TMP_FILE" ]; then \
		mv "$$TMP_FILE" data/real_logs.txt; \
		echo "[PulseLog] Exported $$(wc -l < data/real_logs.txt | tr -d '[:space:]') lines to data/real_logs.txt (host: $$HOST)."; \
	else \
		rm -f "$$TMP_FILE"; \
		echo "[PulseLog] Using existing data/real_logs.txt seed."; \
	fi

run: all
	./$(TARGET)

nosync: all
	./$(TARGET) --no-sync

clean:
	rm -rf $(OBJ_DIR) $(TARGET) system.log system.log.* alerts.log
