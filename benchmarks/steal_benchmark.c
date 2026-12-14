#define _POSIX_C_SOURCE 200809L

#include "mnscheduler/VM.h"

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

struct Job {
    uint64_t result;
    int worker;
    int iterations;
};

static void runJob(void* arg){
    struct Job* job = arg;
    uint64_t value = job->result;
    for (int i = 0; i < job->iterations; i++) {
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
    }
    job->result = value;
    job->worker = gt_current_worker_id();
}

static double nowMs(void){
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
        perror("clock_gettime");
        exit(EXIT_FAILURE);
    }
    return now.tv_sec * 1000.0 + now.tv_nsec / 1000000.0;
}

int main(int argc, char** argv){
    if (argc != 3 || (strcmp(argv[1], "balanced") != 0 && strcmp(argv[1], "concentrated") != 0)) {
        fprintf(stderr, "usage: %s balanced|concentrated iterations_per_job\n", argv[0]);
        return 2;
    }
    char* end;
    errno = 0;
    long iterations = strtol(argv[2], &end, 10);
    if (errno != 0 || end == argv[2] || *end != '\0' || iterations < 0 || iterations > INT_MAX) {
        fprintf(stderr, "invalid iteration count: %s\n", argv[2]);
        return 2;
    }

    bool concentrated = strcmp(argv[1], "concentrated") == 0;
    struct Job jobs[MAX_QUEUE_SIZE];
    struct VM vm;
    if (vm_init(&vm, MAX_WORKERS) != 0) {
        perror("vm_init");
        return 1;
    }
    for (int i = 0; i < MAX_QUEUE_SIZE; i++) {
        jobs[i] = (struct Job){.result = (uint64_t)i + 1, .worker = -1, .iterations = (int)iterations};
        if (concentrated) {
            // Seed only worker 0 before any worker can run.
            atomic_store_explicit(&vm.nextSpawnWorker, 0, memory_order_relaxed);
        }
        if (vm_spawn(&vm, runJob, &jobs[i]) == -1) {
            perror("vm_spawn");
            vm_destroy(&vm);
            return 1;
        }
    }

    double start = nowMs();
    if (vm_run(&vm) != 0) {
        perror("vm_run");
        vm_destroy(&vm);
        return 1;
    }
    double elapsed = nowMs() - start;
    vm_destroy(&vm);

    uint64_t checksum = 0;
    int completed[MAX_WORKERS] = {0};
    for (int i = 0; i < MAX_QUEUE_SIZE; i++) {
        if (jobs[i].worker < 0 || jobs[i].worker >= MAX_WORKERS) {
            fprintf(stderr, "job %d did not complete\n", i);
            return 1;
        }
        completed[jobs[i].worker]++;
        checksum += jobs[i].result;
    }
    printf("layout=%s jobs=%d workers=%d iterations=%ld elapsed_ms=%.3f checksum=%" PRIu64,
           argv[1], MAX_QUEUE_SIZE, MAX_WORKERS, iterations, elapsed, checksum);
    for (int i = 0; i < MAX_WORKERS; i++) {
        printf(" worker_%d_jobs=%d", i, completed[i]);
    }
    putchar('\n');
    return 0;
}
