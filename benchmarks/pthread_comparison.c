#include "mnscheduler/VM.h"

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

enum Work { CPU, SLEEP, YIELD };
enum Mode { GREEN, POOL, PTHREAD };

struct Job {
    enum Mode mode;
    enum Work work;
    int amount;
    uint64_t seed;
    uint64_t result;
    bool completed;
};

struct Lane {
    struct Job* jobs;
    int first;
    int count;
    int stride;
};

static uint64_t nowNs(void){
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
        perror("clock_gettime");
        exit(EXIT_FAILURE);
    }
    return (uint64_t)now.tv_sec * 1000000000 + (uint64_t)now.tv_nsec;
}

static void runJob(void* arg){
    struct Job* job = arg;
    uint64_t value = job->seed;
    if (job->work == CPU) {
        for (int i = 0; i < job->amount; i++) {
            value ^= value << 13;
            value ^= value >> 7;
            value ^= value << 17;
        }
    } else if (job->work == SLEEP) {
        uint64_t start = nowNs();
        if (job->mode == GREEN) {
            gt_sleep_ms(job->amount);
        } else {
            struct timespec delay = {job->amount / 1000, (job->amount % 1000) * 1000000L};
            while (nanosleep(&delay, &delay) != 0) {
                if (errno != EINTR) {
                    return;
                }
            }
        }
        if (nowNs() - start < (uint64_t)job->amount * 1000000) {
            return;
        }
    } else {
        for (int i = 0; i < job->amount; i++) {
            if (job->mode == GREEN) {
                gt_yield();
            } else {
                sched_yield();
            }
        }
    }
    job->result = value;
    job->completed = true;
}

static void* runLane(void* arg){
    struct Lane* lane = arg;
    for (int i = lane->first; i < lane->count; i += lane->stride) {
        runJob(&lane->jobs[i]);
    }
    return NULL;
}

static int runNative(struct Job* jobs, int count, int lanes){
    struct Lane* work = calloc((size_t)lanes, sizeof(*work));
    pthread_t* threads = calloc((size_t)lanes, sizeof(*threads));
    if (work == NULL || threads == NULL) {
        free(work);
        free(threads);
        return -1;
    }
    int i = 0;
    for (; i < lanes; i++) {
        work[i] = (struct Lane){jobs, i, count, lanes};
        if (pthread_create(&threads[i], NULL, runLane, &work[i]) != 0) {
            break;
        }
    }
    int status = i == lanes ? 0 : -1;
    for (int j = 0; j < i; j++) {
        if (pthread_join(threads[j], NULL) != 0) {
            abort();
        }
    }
    free(work);
    free(threads);
    return status;
}

static int runGreen(struct Job* jobs, int count, int workers){
    struct VM vm;
    if (vm_init(&vm, workers) != 0) {
        return -1;
    }
    for (int i = 0; i < count; i++) {
        if (vm_spawn(&vm, runJob, &jobs[i]) < 0) {
            vm_destroy(&vm);
            return -1;
        }
    }
    int result = vm_run(&vm);
    vm_destroy(&vm);
    return result;
}

static int positiveInt(const char* text){
    char* end;
    errno = 0;
    long value = strtol(text, &end, 10);
    return errno == 0 && end != text && *end == '\0' && value > 0 && value <= INT_MAX
        ? (int)value : 0;
}

int main(int argc, char** argv){
    const char* modes[] = {"green", "pool", "pthread"};
    const char* workloads[] = {"cpu", "sleep", "yield"};
    int mode = 0;
    int work = 0;
    if (argc != 6) {
        fprintf(stderr, "usage: %s green|pool|pthread cpu|sleep|yield tasks amount workers\n", argv[0]);
        return 2;
    }
    while (mode < 3 && strcmp(argv[1], modes[mode]) != 0) {
        mode++;
    }
    while (work < 3 && strcmp(argv[2], workloads[work]) != 0) {
        work++;
    }
    int count = positiveInt(argv[3]);
    int amount = positiveInt(argv[4]);
    int workers = positiveInt(argv[5]);
    if (mode == 3 || work == 3 || count == 0 || amount == 0 ||
        workers == 0 || workers > MAX_WORKERS || count > MAX_QUEUE_SIZE * workers) {
        fprintf(stderr, "invalid mode, workload, task count, amount, or worker count\n");
        return 2;
    }
    struct Job* jobs = calloc((size_t)count, sizeof(*jobs));
    if (jobs == NULL) {
        return 1;
    }
    for (int i = 0; i < count; i++) {
        jobs[i] = (struct Job){.mode = mode, .work = work, .amount = amount, .seed = (uint64_t)i + 1};
    }
    uint64_t start = nowNs();
    int status = mode == GREEN ? runGreen(jobs, count, workers)
        : runNative(jobs, count, mode == POOL ? workers : count);
    uint64_t elapsed = nowNs() - start;
    uint64_t checksum = 0;
    for (int i = 0; i < count; i++) {
        if (!jobs[i].completed) {
            fprintf(stderr, "job %d failed\n", i);
            status = -1;
            break;
        }
        checksum += jobs[i].result;
    }
    printf("elapsed_ms=%.3f checksum=%" PRIu64 "\n", (double)elapsed / 1000000.0, checksum);
    free(jobs);
    return status == 0 ? 0 : 1;
}
