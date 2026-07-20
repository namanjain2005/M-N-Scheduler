#if !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include "GreenThread.h"
#include "VM.h"

#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

#define DEFAULT_WORKERS 4
#define DEFAULT_TASKS 256
#define DEFAULT_SWITCHES_PER_TASK 1000

struct Workload {
    int switchesPerTask;
    atomic_long completedSteps;
};

struct PthreadJob {
    struct Workload* workload;
};

static long long nowNs(void){
    struct timespec ts;

    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0;
    }

    return (long long)ts.tv_sec * 1000000000ll + (long long)ts.tv_nsec;
}

static long readStatusKb(const char* fieldName){
    FILE* file = fopen("/proc/self/status", "r");
    char line[256];
    size_t fieldLength = strlen(fieldName);

    if (file == NULL) {
        return -1;
    }

    while (fgets(line, sizeof(line), file) != NULL) {
        if (strncmp(line, fieldName, fieldLength) == 0 && line[fieldLength] == ':') {
            long value = -1;
            if (sscanf(line + fieldLength + 1, "%ld", &value) != 1) {
                value = -1;
            }
            fclose(file);
            return value;
        }
    }

    fclose(file);
    return -1;
}

static size_t defaultPthreadStackSize(void){
    pthread_attr_t attr;
    size_t stackSize = 0;

    if (pthread_attr_init(&attr) != 0) {
        return 0;
    }

    if (pthread_attr_getstacksize(&attr, &stackSize) != 0) {
        stackSize = 0;
    }

    pthread_attr_destroy(&attr);
    return stackSize;
}

static void greenSwitchTask(void* arg){
    struct Workload* workload = arg;

    for (int i = 0; i < workload->switchesPerTask; i++) {
        atomic_fetch_add(&workload->completedSteps, 1);
        gt_yield();
    }
}

static void* pthreadSwitchTask(void* arg){
    struct PthreadJob* job = arg;
    struct Workload* workload = job->workload;

    for (int i = 0; i < workload->switchesPerTask; i++) {
        atomic_fetch_add(&workload->completedSteps, 1);
        sched_yield();
    }

    return NULL;
}

static int parsePositiveInt(const char* text, const char* name){
    char* end = NULL;
    long value;

    errno = 0;
    value = strtol(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || value <= 0 || value > 1000000) {
        fprintf(stderr, "invalid %s: %s\n", name, text);
        return -1;
    }

    return (int)value;
}

static int runGreenBenchmark(int workers, int tasks, int switchesPerTask){
    struct VM vm;
    struct Workload workload;
    long long startNs;
    long long elapsedNs;
    long expectedSteps = (long)tasks * switchesPerTask;
    int result = 0;

    atomic_init(&workload.completedSteps, 0);
    workload.switchesPerTask = switchesPerTask;

    if (vm_init(&vm, workers) != 0) {
        fprintf(stderr, "vm_init failed\n");
        return 1;
    }

    for (int i = 0; i < tasks; i++) {
        if (vm_spawn(&vm, greenSwitchTask, &workload) <= 0) {
            fprintf(stderr, "vm_spawn failed at task %d\n", i);
            vm_destroy(&vm);
            return 1;
        }
    }

    startNs = nowNs();
    if (vm_run(&vm) != 0) {
        fprintf(stderr, "vm_run failed\n");
        result = 1;
    }
    elapsedNs = nowNs() - startNs;
    vm_destroy(&vm);

    if (atomic_load(&workload.completedSteps) != expectedSteps) {
        fprintf(stderr,
            "green workload mismatch: got %ld expected %ld\n",
            atomic_load(&workload.completedSteps),
            expectedSteps);
        result = 1;
    }

    printf("mode=green workers=%d tasks=%d switches_per_task=%d steps=%ld "
        "elapsed_ms=%.3f stack_reserved_kb=%zu vm_peak_kb=%ld vm_rss_kb=%ld\n",
        workers,
        tasks,
        switchesPerTask,
        atomic_load(&workload.completedSteps),
        (double)elapsedNs / 1000000.0,
        ((size_t)tasks * GT_DEFAULT_STACK_SIZE) / 1024,
        readStatusKb("VmPeak"),
        readStatusKb("VmRSS"));

    return result;
}

static int runPthreadBenchmark(int tasks, int switchesPerTask){
    pthread_t* threads = NULL;
    struct PthreadJob* jobs = NULL;
    struct Workload workload;
    long long startNs;
    long long elapsedNs;
    long expectedSteps = (long)tasks * switchesPerTask;
    size_t stackSize = defaultPthreadStackSize();
    int result = 0;

    threads = calloc((size_t)tasks, sizeof(*threads));
    jobs = calloc((size_t)tasks, sizeof(*jobs));
    if (threads == NULL || jobs == NULL) {
        perror("calloc");
        free(threads);
        free(jobs);
        return 1;
    }

    atomic_init(&workload.completedSteps, 0);
    workload.switchesPerTask = switchesPerTask;

    startNs = nowNs();
    for (int i = 0; i < tasks; i++) {
        jobs[i].workload = &workload;
        if (pthread_create(&threads[i], NULL, pthreadSwitchTask, &jobs[i]) != 0) {
            fprintf(stderr, "pthread_create failed at task %d\n", i);
            tasks = i;
            result = 1;
            break;
        }
    }

    for (int i = 0; i < tasks; i++) {
        if (pthread_join(threads[i], NULL) != 0) {
            perror("pthread_join");
            result = 1;
        }
    }
    elapsedNs = nowNs() - startNs;

    if (atomic_load(&workload.completedSteps) != expectedSteps && result == 0) {
        fprintf(stderr,
            "pthread workload mismatch: got %ld expected %ld\n",
            atomic_load(&workload.completedSteps),
            expectedSteps);
        result = 1;
    }

    printf("mode=pthread os_threads=%d tasks=%d switches_per_task=%d steps=%ld "
        "elapsed_ms=%.3f stack_reserved_kb=%zu vm_peak_kb=%ld vm_rss_kb=%ld\n",
        tasks,
        tasks,
        switchesPerTask,
        atomic_load(&workload.completedSteps),
        (double)elapsedNs / 1000000.0,
        ((size_t)tasks * stackSize) / 1024,
        readStatusKb("VmPeak"),
        readStatusKb("VmRSS"));

    free(threads);
    free(jobs);
    return result;
}

static void printUsage(const char* programName){
    fprintf(stderr,
        "usage: %s green|pthread [tasks] [switches_per_task] [workers]\n",
        programName);
}

int main(int argc, char** argv){
    const char* mode;
    int tasks = DEFAULT_TASKS;
    int switchesPerTask = DEFAULT_SWITCHES_PER_TASK;
    int workers = DEFAULT_WORKERS;

    if (argc < 2 || argc > 5) {
        printUsage(argv[0]);
        return 2;
    }

    mode = argv[1];
    if (argc >= 3) {
        tasks = parsePositiveInt(argv[2], "tasks");
        if (tasks < 0) {
            return 2;
        }
    }

    if (argc >= 4) {
        switchesPerTask = parsePositiveInt(argv[3], "switches_per_task");
        if (switchesPerTask < 0) {
            return 2;
        }
    }

    if (argc >= 5) {
        workers = parsePositiveInt(argv[4], "workers");
        if (workers < 0 || workers > MAX_WORKERS) {
            fprintf(stderr, "workers must be between 1 and %d\n", MAX_WORKERS);
            return 2;
        }
    }

    if (strcmp(mode, "green") == 0) {
        return runGreenBenchmark(workers, tasks, switchesPerTask);
    }

    if (strcmp(mode, "pthread") == 0) {
        return runPthreadBenchmark(tasks, switchesPerTask);
    }

    printUsage(argv[0]);
    return 2;
}
