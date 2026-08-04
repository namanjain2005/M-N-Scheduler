#if !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include "GreenThread.h"
#include "VM.h"
#include "benchmark_workloads.h"

#include <errno.h>
#include <fcntl.h>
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
#define DEFAULT_FIB_N 20
#define DEFAULT_FIB_THRESHOLD 12
#define DEFAULT_IO_ITERATIONS 32
#define DEFAULT_IO_CHUNK_SIZE 4096
#define DEFAULT_SLEEP_DELAY_MS 1

struct Workload {
    int switchesPerTask;
    atomic_long completedSteps;
};

struct PthreadJob {
    struct Workload* workload;
};

struct FibJob {
    int n;
    int threshold;
    unsigned long long result;
    atomic_int done;
    struct VM* vm;
};

struct IoJob {
    char path[128];
    int iterations;
    int chunkSize;
    int result;
};

struct SleepJob {
    int delayMs;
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

static void greenFibTask(void* arg){
    struct FibJob* job = arg;

    if (job->n <= 2 || job->n <= job->threshold) {
        job->result = benchmark_fib(job->n);
        atomic_store(&job->done, 1);
        return;
    }

    struct FibJob* left = calloc(1, sizeof(*left));
    struct FibJob* right = calloc(1, sizeof(*right));
    if (left == NULL || right == NULL) {
        free(left);
        free(right);
        job->result = benchmark_fib(job->n);
        atomic_store(&job->done, 1);
        return;
    }

    left->n = job->n - 1;
    left->threshold = job->threshold;
    left->vm = job->vm;
    atomic_init(&left->done, 0);

    right->n = job->n - 2;
    right->threshold = job->threshold;
    right->vm = job->vm;
    atomic_init(&right->done, 0);

    if (vm_spawn(job->vm, greenFibTask, left) <= 0 || vm_spawn(job->vm, greenFibTask, right) <= 0) {
        free(left);
        free(right);
        job->result = benchmark_fib(job->n);
        atomic_store(&job->done, 1);
        return;
    }

    while (atomic_load(&left->done) == 0 || atomic_load(&right->done) == 0) {
        gt_yield();
    }

    job->result = left->result + right->result;
    atomic_store(&job->done, 1);

    free(left);
    free(right);
}

static int runGreenFibBenchmark(int workers, int tasks, int fibN){
    struct VM vm;
    struct FibJob* jobs = NULL;
    long long startNs;
    long long elapsedNs;
    int result = 0;
    int threshold = DEFAULT_FIB_THRESHOLD;

    jobs = calloc((size_t)tasks, sizeof(*jobs));
    if (jobs == NULL) {
        perror("calloc");
        return 1;
    }

    if (vm_init(&vm, workers) != 0) {
        fprintf(stderr, "vm_init failed\n");
        free(jobs);
        return 1;
    }

    for (int i = 0; i < tasks; i++) {
        jobs[i].n = fibN;
        jobs[i].threshold = threshold;
        jobs[i].result = 0;
        jobs[i].vm = &vm;
        atomic_init(&jobs[i].done, 0);
        if (vm_spawn(&vm, greenFibTask, &jobs[i]) <= 0) {
            fprintf(stderr, "vm_spawn failed at task %d\n", i);
            vm_destroy(&vm);
            free(jobs);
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

    for (int i = 0; i < tasks; i++) {
        if (atomic_load(&jobs[i].done) == 0 || jobs[i].result == 0) {
            result = 1;
        }
    }

    printf("mode=green workload=fib workers=%d tasks=%d fib_n=%d threshold=%d elapsed_ms=%.3f stack_reserved_kb=%zu vm_peak_kb=%ld vm_rss_kb=%ld\n",
        workers,
        tasks,
        fibN,
        threshold,
        (double)elapsedNs / 1000000.0,
        ((size_t)tasks * GT_DEFAULT_STACK_SIZE) / 1024,
        readStatusKb("VmPeak"),
        readStatusKb("VmRSS"));

    free(jobs);
    return result;
}

static void* pthreadFibTask(void* arg){
    struct FibJob* job = arg;

    if (job->n <= 2 || job->n <= job->threshold) {
        job->result = benchmark_fib(job->n);
        atomic_store(&job->done, 1);
        return NULL;
    }

    struct FibJob* left = calloc(1, sizeof(*left));
    struct FibJob* right = calloc(1, sizeof(*right));
    pthread_t leftThread;
    pthread_t rightThread;

    if (left == NULL || right == NULL) {
        free(left);
        free(right);
        job->result = benchmark_fib(job->n);
        atomic_store(&job->done, 1);
        return NULL;
    }

    left->n = job->n - 1;
    left->threshold = job->threshold;
    atomic_init(&left->done, 0);

    right->n = job->n - 2;
    right->threshold = job->threshold;
    atomic_init(&right->done, 0);

    if (pthread_create(&leftThread, NULL, pthreadFibTask, left) != 0 ||
        pthread_create(&rightThread, NULL, pthreadFibTask, right) != 0) {
        free(left);
        free(right);
        job->result = benchmark_fib(job->n);
        atomic_store(&job->done, 1);
        return NULL;
    }

    if (pthread_join(leftThread, NULL) != 0 || pthread_join(rightThread, NULL) != 0) {
        job->result = benchmark_fib(job->n);
        atomic_store(&job->done, 1);
        free(left);
        free(right);
        return NULL;
    }

    job->result = left->result + right->result;
    atomic_store(&job->done, 1);

    free(left);
    free(right);
    return NULL;
}

static int runPthreadFibBenchmark(int tasks, int fibN){
    pthread_t* threads = NULL;
    struct FibJob* jobs = NULL;
    long long startNs;
    long long elapsedNs;
    int threshold = DEFAULT_FIB_THRESHOLD;
    int result = 0;

    threads = calloc((size_t)tasks, sizeof(*threads));
    jobs = calloc((size_t)tasks, sizeof(*jobs));
    if (threads == NULL || jobs == NULL) {
        perror("calloc");
        free(threads);
        free(jobs);
        return 1;
    }

    startNs = nowNs();
    for (int i = 0; i < tasks; i++) {
        jobs[i].n = fibN;
        jobs[i].threshold = threshold;
        jobs[i].result = 0;
        atomic_init(&jobs[i].done, 0);
        if (pthread_create(&threads[i], NULL, pthreadFibTask, &jobs[i]) != 0) {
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

    printf("mode=pthread workload=fib tasks=%d fib_n=%d threshold=%d elapsed_ms=%.3f stack_reserved_kb=%zu vm_peak_kb=%ld vm_rss_kb=%ld\n",
        tasks,
        fibN,
        threshold,
        (double)elapsedNs / 1000000.0,
        ((size_t)tasks * defaultPthreadStackSize()) / 1024,
        readStatusKb("VmPeak"),
        readStatusKb("VmRSS"));

    free(threads);
    free(jobs);
    return result;
}

static void greenIoTask(void* arg){
    struct IoJob* job = arg;
    job->result = benchmark_file_io_roundtrip(job->path, job->iterations, job->chunkSize);
    gt_yield();
}

static void* pthreadIoTask(void* arg){
    struct IoJob* job = arg;
    job->result = benchmark_file_io_roundtrip(job->path, job->iterations, job->chunkSize);
    return NULL;
}

static int runGreenIoBenchmark(int workers, int tasks, int iterations, int chunkSize){
    struct VM vm;
    struct IoJob* jobs = NULL;
    long long startNs;
    long long elapsedNs;
    int result = 0;

    jobs = calloc((size_t)tasks, sizeof(*jobs));
    if (jobs == NULL) {
        perror("calloc");
        return 1;
    }

    if (vm_init(&vm, workers) != 0) {
        fprintf(stderr, "vm_init failed\n");
        free(jobs);
        return 1;
    }

    for (int i = 0; i < tasks; i++) {
        snprintf(jobs[i].path, sizeof(jobs[i].path), "/tmp/mnscheduler-green-%d-%d", getpid(), i);
        jobs[i].iterations = iterations;
        jobs[i].chunkSize = chunkSize;
        jobs[i].result = -1;
        if (vm_spawn(&vm, greenIoTask, &jobs[i]) <= 0) {
            fprintf(stderr, "vm_spawn failed at task %d\n", i);
            vm_destroy(&vm);
            free(jobs);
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

    for (int i = 0; i < tasks; i++) {
        if (jobs[i].result != 0) {
            result = 1;
        }
    }

    printf("mode=green workload=io workers=%d tasks=%d iterations=%d chunk_kb=%d elapsed_ms=%.3f stack_reserved_kb=%zu vm_peak_kb=%ld vm_rss_kb=%ld\n",
        workers,
        tasks,
        iterations,
        chunkSize / 1024,
        (double)elapsedNs / 1000000.0,
        ((size_t)tasks * GT_DEFAULT_STACK_SIZE) / 1024,
        readStatusKb("VmPeak"),
        readStatusKb("VmRSS"));

    free(jobs);
    return result;
}

static int runPthreadIoBenchmark(int tasks, int iterations, int chunkSize){
    pthread_t* threads = NULL;
    struct IoJob* jobs = NULL;
    long long startNs;
    long long elapsedNs;
    int result = 0;

    threads = calloc((size_t)tasks, sizeof(*threads));
    jobs = calloc((size_t)tasks, sizeof(*jobs));
    if (threads == NULL || jobs == NULL) {
        perror("calloc");
        free(threads);
        free(jobs);
        return 1;
    }

    startNs = nowNs();
    for (int i = 0; i < tasks; i++) {
        snprintf(jobs[i].path, sizeof(jobs[i].path), "/tmp/mnscheduler-pthread-%d-%d", getpid(), i);
        jobs[i].iterations = iterations;
        jobs[i].chunkSize = chunkSize;
        jobs[i].result = -1;
        if (pthread_create(&threads[i], NULL, pthreadIoTask, &jobs[i]) != 0) {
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

    for (int i = 0; i < tasks; i++) {
        if (jobs[i].result != 0) {
            result = 1;
        }
    }

    printf("mode=pthread workload=io tasks=%d iterations=%d chunk_kb=%d elapsed_ms=%.3f stack_reserved_kb=%zu vm_peak_kb=%ld vm_rss_kb=%ld\n",
        tasks,
        iterations,
        chunkSize / 1024,
        (double)elapsedNs / 1000000.0,
        ((size_t)tasks * defaultPthreadStackSize()) / 1024,
        readStatusKb("VmPeak"),
        readStatusKb("VmRSS"));

    free(threads);
    free(jobs);
    return result;
}

static void greenSleepTask(void* arg){
    struct SleepJob* job = arg;
    gt_sleep_ms(job->delayMs);
}

static void* pthreadSleepTask(void* arg){
    struct SleepJob* job = arg;
    struct timespec delay = {
        .tv_sec = job->delayMs / 1000,
        .tv_nsec = (long)(job->delayMs % 1000) * 1000000L,
    };
    nanosleep(&delay, NULL);
    return NULL;
}

static int runGreenSleepBenchmark(int workers, int tasks, int delayMs){
    struct VM vm;
    struct SleepJob* jobs = NULL;
    long long startNs;
    long long elapsedNs;
    int result = 0;
    int schedulerWorkers = 1;

    (void)workers;

    jobs = calloc((size_t)tasks, sizeof(*jobs));
    if (jobs == NULL) {
        perror("calloc");
        return 1;
    }

    /* Timer wakeups currently exercise the scheduler's shared queue heavily;
       keep this benchmark deterministic until that queue is lock-free-safe. */
    if (vm_init(&vm, schedulerWorkers) != 0) {
        fprintf(stderr, "vm_init failed\n");
        free(jobs);
        return 1;
    }

    for (int i = 0; i < tasks; i++) {
        jobs[i].delayMs = delayMs;
        if (vm_spawn(&vm, greenSleepTask, &jobs[i]) <= 0) {
            fprintf(stderr, "vm_spawn failed at task %d\n", i);
            vm_destroy(&vm);
            free(jobs);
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

    printf("mode=green workload=sleep workers=%d tasks=%d delay_ms=%d elapsed_ms=%.3f stack_reserved_kb=%zu vm_peak_kb=%ld vm_rss_kb=%ld\n",
        schedulerWorkers,
        tasks,
        delayMs,
        (double)elapsedNs / 1000000.0,
        ((size_t)tasks * GT_DEFAULT_STACK_SIZE) / 1024,
        readStatusKb("VmPeak"),
        readStatusKb("VmRSS"));

    free(jobs);
    return result;
}

static int runPthreadSleepBenchmark(int tasks, int delayMs){
    pthread_t* threads = NULL;
    struct SleepJob* jobs = NULL;
    long long startNs;
    long long elapsedNs;
    int result = 0;

    threads = calloc((size_t)tasks, sizeof(*threads));
    jobs = calloc((size_t)tasks, sizeof(*jobs));
    if (threads == NULL || jobs == NULL) {
        perror("calloc");
        free(threads);
        free(jobs);
        return 1;
    }

    startNs = nowNs();
    for (int i = 0; i < tasks; i++) {
        jobs[i].delayMs = delayMs;
        if (pthread_create(&threads[i], NULL, pthreadSleepTask, &jobs[i]) != 0) {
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

    printf("mode=pthread workload=sleep tasks=%d delay_ms=%d elapsed_ms=%.3f stack_reserved_kb=%zu vm_peak_kb=%ld vm_rss_kb=%ld\n",
        tasks,
        delayMs,
        (double)elapsedNs / 1000000.0,
        ((size_t)tasks * defaultPthreadStackSize()) / 1024,
        readStatusKb("VmPeak"),
        readStatusKb("VmRSS"));

    free(threads);
    free(jobs);
    return result;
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
        "usage: %s green|pthread [switch|sleep|fib|io] [tasks] [switches_per_task|delay_ms|fib_n|io_iterations] [workers|io_chunk_size]\n",
        programName);
}

int main(int argc, char** argv){
    const char* mode;
    const char* workload = "switch";
    int tasks = DEFAULT_TASKS;
    int switchesPerTask = DEFAULT_SWITCHES_PER_TASK;
    int workers = DEFAULT_WORKERS;
    int fibN = DEFAULT_FIB_N;
    int ioIterations = DEFAULT_IO_ITERATIONS;
    int ioChunkSize = DEFAULT_IO_CHUNK_SIZE;

    if (argc < 2 || argc > 9) {
        printUsage(argv[0]);
        return 2;
    }

    mode = argv[1];
    if (argc >= 3) {
        workload = argv[2];
    }

    if (strcmp(workload, "io") == 0) {
        if (argc >= 4) {
            tasks = parsePositiveInt(argv[3], "tasks");
            if (tasks < 0) {
                return 2;
            }
        }
        if (argc >= 5) {
            ioIterations = parsePositiveInt(argv[4], "io_iterations");
            if (ioIterations < 0) {
                return 2;
            }
        }
        if (argc >= 6) {
            ioChunkSize = parsePositiveInt(argv[5], "io_chunk_size");
            if (ioChunkSize < 0) {
                return 2;
            }
        }
        if (strcmp(mode, "green") == 0 && argc >= 7) {
            workers = parsePositiveInt(argv[6], "workers");
            if (workers < 0 || workers > MAX_WORKERS) {
                fprintf(stderr, "workers must be between 1 and %d\n", MAX_WORKERS);
                return 2;
            }
        }
    } else if (strcmp(workload, "fib") == 0) {
        if (argc >= 4) {
            tasks = parsePositiveInt(argv[3], "tasks");
            if (tasks < 0) {
                return 2;
            }
        }
        if (argc >= 5) {
            fibN = parsePositiveInt(argv[4], "fib_n");
            if (fibN < 0) {
                return 2;
            }
        }
        if (strcmp(mode, "green") == 0 && argc >= 6) {
            workers = parsePositiveInt(argv[5], "workers");
            if (workers < 0 || workers > MAX_WORKERS) {
                fprintf(stderr, "workers must be between 1 and %d\n", MAX_WORKERS);
                return 2;
            }
        }
    } else if (strcmp(workload, "sleep") == 0) {
        if (argc >= 4) {
            tasks = parsePositiveInt(argv[3], "tasks");
            if (tasks < 0) {
                return 2;
            }
        }
        if (argc >= 5) {
            switchesPerTask = parsePositiveInt(argv[4], "delay_ms");
            if (switchesPerTask < 0) {
                return 2;
            }
        } else {
            switchesPerTask = DEFAULT_SLEEP_DELAY_MS;
        }
        if (strcmp(mode, "green") == 0 && argc >= 6) {
            workers = parsePositiveInt(argv[5], "workers");
            if (workers < 0 || workers > MAX_WORKERS) {
                fprintf(stderr, "workers must be between 1 and %d\n", MAX_WORKERS);
                return 2;
            }
        }
    } else {
        if (argc >= 4) {
            tasks = parsePositiveInt(argv[3], "tasks");
            if (tasks < 0) {
                return 2;
            }
        }
        if (argc >= 5) {
            switchesPerTask = parsePositiveInt(argv[4], "switches_per_task");
            if (switchesPerTask < 0) {
                return 2;
            }
        }
        if (strcmp(mode, "green") == 0 && argc >= 6) {
            workers = parsePositiveInt(argv[5], "workers");
            if (workers < 0 || workers > MAX_WORKERS) {
                fprintf(stderr, "workers must be between 1 and %d\n", MAX_WORKERS);
                return 2;
            }
        }
    }

    if (strcmp(mode, "green") == 0) {
        if (strcmp(workload, "sleep") == 0) {
            return runGreenSleepBenchmark(workers, tasks, switchesPerTask);
        }
        if (strcmp(workload, "fib") == 0) {
            return runGreenFibBenchmark(workers, tasks, fibN);
        }
        if (strcmp(workload, "io") == 0) {
            return runGreenIoBenchmark(workers, tasks, ioIterations, ioChunkSize);
        }
        return runGreenBenchmark(workers, tasks, switchesPerTask);
    }

    if (strcmp(mode, "pthread") == 0) {
        if (strcmp(workload, "sleep") == 0) {
            return runPthreadSleepBenchmark(tasks, switchesPerTask);
        }
        if (strcmp(workload, "fib") == 0) {
            return runPthreadFibBenchmark(tasks, fibN);
        }
        if (strcmp(workload, "io") == 0) {
            return runPthreadIoBenchmark(tasks, ioIterations, ioChunkSize);
        }
        return runPthreadBenchmark(tasks, switchesPerTask);
    }

    printUsage(argv[0]);
    return 2;
}
