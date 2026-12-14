#include "mnscheduler/VM.h"

#include <errno.h>
#include <fcntl.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define WORKER_COUNT 4
#define REQUEST_COUNT 18
#define PARSE_PARTS 3

struct NetworkJob {
    int id;
    int writeFd;
    int delayMs;
    char path[32];
};

struct FetchJob {
    int id;
    int readFd;
    char path[32];
};

struct ParseJob {
    int id;
    int part;
    char payload[160];
};

static atomic_int completedFetches;
static atomic_int completedParses;

static int setNonBlocking(int fd){
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) {
        return -1;
    }
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK); // here is where we make it fd non-blocking
}

static void simulatedNetwork(void* arg){
    struct NetworkJob* job = arg;

    gt_sleep_ms(job->delayMs);

    char payload[128];
    int length = snprintf(payload,
        sizeof(payload),
        "page=%s id=%d worker=%d delay=%dms",
        job->path,
        job->id,
        gt_current_worker_id(),
        job->delayMs);

    if (length > 0) {
        ssize_t ignored = write(job->writeFd, payload, (size_t)length);
        (void)ignored;
    }

    close(job->writeFd);

    printf("network %02d delivered %-8s after %3dms on worker %d\n",
        job->id,
        job->path,
        job->delayMs,
        gt_current_worker_id());

    free(job);
}

static void parsePagePart(void* arg){
    struct ParseJob* job = arg;
    unsigned long checksum = 5381;

    for (int round = 0; round < 20000; round++) {
        const unsigned char* cursor = (const unsigned char*)job->payload;
        while (*cursor) {
            checksum = ((checksum << 5) + checksum) ^ *cursor;
            cursor++;
        }
        checksum ^= (unsigned long)(job->id * 31 + job->part + round);
    }

    printf("parse   %02d.%d checksum=%08lx on worker %d\n",
        job->id,
        job->part,
        checksum & 0xfffffffful,
        gt_current_worker_id());

    atomic_fetch_add(&completedParses, 1);
    free(job);
}

static void fetchPage(void* arg){
    struct FetchJob* job = arg;
    char payload[160];
    // this is the function that my system provides
    //for reading tha can be yielded
    ssize_t bytesRead = gt_read(job->readFd, payload, sizeof(payload) - 1);
    if (bytesRead < 0) {
        fprintf(stderr, "fetch %02d failed to read %s: %s\n",
            job->id,
            job->path,
            strerror(errno));
        close(job->readFd);
        free(job);
        return;
    }

    payload[bytesRead] = '\0';
    close(job->readFd);

    printf("fetch   %02d read %-8s on worker %d as gt %d\n",
        job->id,
        job->path,
        gt_current_worker_id(),
        gt_current_thread_id());

    for (int part = 0; part < PARSE_PARTS; part++) {
        struct ParseJob* parseJob = malloc(sizeof(*parseJob));
        if (parseJob == NULL) {
            continue;
        }

        parseJob->id = job->id;
        parseJob->part = part;
        snprintf(parseJob->payload,
            sizeof(parseJob->payload),
            "path=%s part=%d bytes=%zd fetched-by-worker=%d",
            job->path,
            part,
            bytesRead,
            gt_current_worker_id());

        gt_spawn(parsePagePart, parseJob);
    }

    atomic_fetch_add(&completedFetches, 1);
    free(job);
}

static void crawlCoordinator(void* arg){
    (void)arg;

    printf("coordinator started on worker %d\n", gt_current_worker_id());

    for (int i = 0; i < REQUEST_COUNT; i++) {
        int fds[2];
        if (pipe(fds) != 0) {
            perror("pipe");
            continue;
        }

        if (setNonBlocking(fds[0]) != 0 || setNonBlocking(fds[1]) != 0) {
            perror("fcntl");
            close(fds[0]);
            close(fds[1]);
            continue;
        }

        struct NetworkJob* networkJob = malloc(sizeof(*networkJob));
        struct FetchJob* fetchJob = malloc(sizeof(*fetchJob));
        if (networkJob == NULL || fetchJob == NULL) {
            free(networkJob);
            free(fetchJob);
            close(fds[0]);
            close(fds[1]);
            continue;
        }

        int delay = 25 + ((i * 37) % 175);

        networkJob->id = i;
        networkJob->writeFd = fds[1];
        networkJob->delayMs = delay;
        snprintf(networkJob->path, sizeof(networkJob->path), "/item/%02d", i);

        fetchJob->id = i;
        fetchJob->readFd = fds[0];
        snprintf(fetchJob->path, sizeof(fetchJob->path), "/item/%02d", i);

        gt_spawn(simulatedNetwork, networkJob);
        gt_spawn(fetchPage, fetchJob);
    }

    printf("coordinator spawned %d async fetches on worker %d\n",
        REQUEST_COUNT,
        gt_current_worker_id());
}

int main(void){
    struct VM vm;

    atomic_init(&completedFetches, 0);
    atomic_init(&completedParses, 0);

    if (vm_init(&vm, WORKER_COUNT) != 0) {
        fprintf(stderr, "failed to initialize VM\n");
        return 1;
    }

    vm_spawn(&vm, crawlCoordinator, NULL);

    if (vm_run(&vm) != 0) {
        fprintf(stderr, "scheduler failed\n");
        vm_destroy(&vm);
        return 1;
    }

    vm_destroy(&vm);

    printf("scheduler done: fetches=%d parses=%d workers=%d\n",
        atomic_load(&completedFetches),
        atomic_load(&completedParses),
        WORKER_COUNT);

    return 0;
}
