CC := gcc
CFLAGS := -Wall -Wextra -Wpedantic -g
LDFLAGS := -pthread
INCLUDES := -Iinclude

BUILD_DIR := build
BIN_DIR := $(BUILD_DIR)/bin
PROFILE_DIR := $(BUILD_DIR)/profiling

RUNTIME_SRCS := src/GreenThread.c src/RunQueue.c src/GlobalRunQueue.c src/VM.c src/Worker.c
RUNTIME_HEADERS := $(wildcard include/mnscheduler/*.h)
APP_SRCS := app/main.c
TEST_SRCS := tests/scheduler_tests.c $(RUNTIME_SRCS)
BENCH_SRCS := benchmarks/scheduler_benchmark.c benchmarks/benchmark_workloads.c $(RUNTIME_SRCS)
SCALING_SRCS := benchmarks/scaling_benchmark.c benchmarks/benchmark_workloads.c $(RUNTIME_SRCS)
SRCS := $(APP_SRCS) $(RUNTIME_SRCS)

APP_BIN := $(BIN_DIR)/mnscheduler
TEST_BIN := $(BIN_DIR)/scheduler_tests
DEQUE_PROBE_BIN := $(BIN_DIR)/run_queue_probes
VM_PROBE_BIN := $(BIN_DIR)/vm_probes
BENCH_BIN := $(BIN_DIR)/scheduler_benchmark
BENCH_FIB_N := 10
SCALING_BIN := $(BIN_DIR)/scaling_benchmark
SCALING_ARGS ?=
PYTHON ?= python3
APP_OBJS := $(patsubst %.c,$(BUILD_DIR)/obj/%.o,$(APP_SRCS) $(RUNTIME_SRCS))
TEST_OBJS := $(patsubst %.c,$(BUILD_DIR)/obj/%.o,$(TEST_SRCS))
VM_PROBE_OBJS := $(patsubst %.c,$(BUILD_DIR)/obj/%.o,$(filter-out src/VM.c,$(RUNTIME_SRCS)))
BENCH_OBJS := $(patsubst %.c,$(BUILD_DIR)/obj/%.o,$(BENCH_SRCS))
PROFILE_FLAGS := -pg

.PHONY: all clean run test bench bench-scaling flamegraph-main flamegraph-bench flamegraph-test flamegraph-all

all: $(APP_BIN)

$(APP_BIN): $(APP_OBJS)
	@mkdir -p $(@D)
	$(CC) $^ $(LDFLAGS) -o $@

$(TEST_BIN): $(TEST_OBJS)
	@mkdir -p $(@D)
	$(CC) $^ $(LDFLAGS) -o $@

$(DEQUE_PROBE_BIN): tests/run_queue_probes.c src/RunQueue.c $(RUNTIME_HEADERS)
	@mkdir -p $(@D)
	$(CC) $(CPPFLAGS) $(INCLUDES) $(CFLAGS) $< $(LDFLAGS) -o $@

$(VM_PROBE_BIN): tests/vm_probes.c $(VM_PROBE_OBJS) $(RUNTIME_HEADERS) src/VM.c
	@mkdir -p $(@D)
	$(CC) $(CPPFLAGS) $(INCLUDES) $(CFLAGS) $< $(VM_PROBE_OBJS) $(LDFLAGS) -o $@

$(BENCH_BIN): $(BENCH_OBJS)
	@mkdir -p $(@D)
	$(CC) $^ $(LDFLAGS) -o $@

$(SCALING_BIN): $(SCALING_SRCS) $(RUNTIME_HEADERS) benchmarks/benchmark_workloads.h Makefile
	@mkdir -p $(@D)
	$(CC) $(CPPFLAGS) $(INCLUDES) $(CFLAGS) -O2 -DMAX_WORKERS=32 $(SCALING_SRCS) $(LDFLAGS) -o $@

$(BUILD_DIR)/obj/%.o: %.c $(RUNTIME_HEADERS)
	@mkdir -p $(@D)
	$(CC) $(CPPFLAGS) $(INCLUDES) $(CFLAGS) -c $< -o $@

run: $(APP_BIN)
	./$(APP_BIN)

test: $(TEST_BIN) $(DEQUE_PROBE_BIN) $(VM_PROBE_BIN)
	./$(TEST_BIN)
	./$(DEQUE_PROBE_BIN)
	./$(VM_PROBE_BIN)

bench: $(BENCH_BIN)
	./$(BENCH_BIN) green switch 32 1000 4
	./$(BENCH_BIN) pthread switch 32 1000
	./$(BENCH_BIN) green sleep 128 1 4
	./$(BENCH_BIN) pthread sleep 128 1
	./$(BENCH_BIN) green fib 4 $(BENCH_FIB_N) 4
	./$(BENCH_BIN) pthread fib 4 $(BENCH_FIB_N)
	./$(BENCH_BIN) green io 8 64 4096 4
	./$(BENCH_BIN) pthread io 8 64 4096

bench-scaling: $(SCALING_BIN)
	$(PYTHON) benchmarks/run_scaling.py $(SCALING_BIN) $(BUILD_DIR)/benchmarks/scaling $(SCALING_ARGS)

flamegraph-main:
	@mkdir -p $(PROFILE_DIR)
	$(CC) $(CPPFLAGS) $(INCLUDES) $(CFLAGS) $(PROFILE_FLAGS) $(SRCS) $(LDFLAGS) -o $(PROFILE_DIR)/mnscheduler_prof
	python3 tools/scripts/generate_flamegraph.py --binary ./$(PROFILE_DIR)/mnscheduler_prof --output $(PROFILE_DIR)/flamegraph_main.svg --title "MNScheduler Main execution"

flamegraph-bench:
	@mkdir -p $(PROFILE_DIR)
	$(CC) $(CPPFLAGS) $(INCLUDES) $(CFLAGS) $(PROFILE_FLAGS) $(BENCH_SRCS) $(LDFLAGS) -o $(PROFILE_DIR)/scheduler_benchmark_prof
	python3 tools/scripts/generate_flamegraph.py --binary ./$(PROFILE_DIR)/scheduler_benchmark_prof --output $(PROFILE_DIR)/flamegraph_bench_switch.svg --title "MNScheduler Benchmark - Switch" green switch 32 100000 4
	python3 tools/scripts/generate_flamegraph.py --binary ./$(PROFILE_DIR)/scheduler_benchmark_prof --output $(PROFILE_DIR)/flamegraph_bench_fib.svg --title "MNScheduler Benchmark - Fibonacci" green fib 4 25 4
	python3 tools/scripts/generate_flamegraph.py --binary ./$(PROFILE_DIR)/scheduler_benchmark_prof --output $(PROFILE_DIR)/flamegraph_bench_io.svg --title "MNScheduler Benchmark - IO" green io 8 64 4096 4

flamegraph-test:
	@mkdir -p $(PROFILE_DIR)
	$(CC) $(CPPFLAGS) $(INCLUDES) $(CFLAGS) $(PROFILE_FLAGS) $(TEST_SRCS) $(LDFLAGS) -o $(PROFILE_DIR)/scheduler_tests_prof
	python3 tools/scripts/generate_flamegraph.py --binary ./$(PROFILE_DIR)/scheduler_tests_prof --output $(PROFILE_DIR)/flamegraph_test.svg --title "MNScheduler Unit Tests"

flamegraph-all: flamegraph-main flamegraph-bench flamegraph-test

clean:
	rm -rf $(BUILD_DIR)
