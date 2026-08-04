CC := gcc
CFLAGS := -Wall -Wextra -Wpedantic -g -I.
LDFLAGS := -pthread

RUNTIME_SRCS := GreenThread.c RunQueue.c VM.c Worker.c
SRCS := main.c $(RUNTIME_SRCS)
OBJS := $(SRCS:.c=.o)
TARGET := mnscheduler
TEST_TARGET := scheduler_tests
TEST_SRCS := tests/scheduler_tests.c $(RUNTIME_SRCS)
TEST_OBJS := $(TEST_SRCS:.c=.o)
BENCH_TARGET := scheduler_benchmark
BENCH_SRCS := benchmarks/scheduler_benchmark.c benchmarks/benchmark_workloads.c $(RUNTIME_SRCS)
BENCH_OBJS := $(BENCH_SRCS:.c=.o)

.PHONY: all clean run test bench

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(OBJS) $(LDFLAGS) -o $(TARGET)

%.o: %.c
	$(CC) $(CFLAGS) -c $< -o $@

run: $(TARGET)
	./$(TARGET)

test: $(TEST_TARGET)
	./$(TEST_TARGET)

$(TEST_TARGET): $(TEST_OBJS)
	$(CC) $(TEST_OBJS) $(LDFLAGS) -o $(TEST_TARGET)

bench: $(BENCH_TARGET)
	./$(BENCH_TARGET) green switch 32 1000 4
	./$(BENCH_TARGET) pthread switch 32 1000
	./$(BENCH_TARGET) green sleep 128 1 4
	./$(BENCH_TARGET) pthread sleep 128 1
	./$(BENCH_TARGET) green fib 4 10 4
	./$(BENCH_TARGET) pthread fib 4 20
	./$(BENCH_TARGET) green io 8 64 4096 4
	./$(BENCH_TARGET) pthread io 8 64 4096

$(BENCH_TARGET): $(BENCH_OBJS)
	$(CC) $(BENCH_OBJS) $(LDFLAGS) -o $(BENCH_TARGET)

clean:
	rm -f $(OBJS) $(TEST_OBJS) $(BENCH_OBJS) $(TARGET) $(TEST_TARGET) $(BENCH_TARGET)
