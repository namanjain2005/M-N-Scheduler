#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "mnscheduler/VM.h"
#include "benchmark_workloads.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/timerfd.h>
#include <time.h>
#include <unistd.h>

enum Mode { SERIAL, GREEN, PTHREAD, REACTOR };
enum { FIB_SPLIT_DEPTH = 6, FIB_SUBTREES = 1 << FIB_SPLIT_DEPTH };

struct Work {
    GreenThreadFn run;
    void* jobs;
    size_t jobSize;
    int count;
    atomic_uint next;
};

static void* jobAt(const struct Work* work, unsigned int index){
    return (char*)work->jobs + index * work->jobSize;
}

static void* runNativeWorker(void* arg){
    struct Work* work = arg;
    unsigned int index;
    while ((index = atomic_fetch_add_explicit(&work->next, 1, memory_order_relaxed))
           < (unsigned int)work->count) {
        work->run(jobAt(work, index));
    }
    return NULL;
}

static bool runPthreads(void* (*entry)(void*), void* args, size_t argSize, int workers){
    pthread_t* threads = calloc((size_t)workers, sizeof(*threads));
    if (threads == NULL) {
        return false;
    }
    int started = 0;
    for (; started < workers; started++) {
        void* arg = (char*)args + (size_t)started * argSize;
        int error = pthread_create(&threads[started], NULL, entry, arg);
        if (error != 0) {
            fprintf(stderr, "pthread_create: %s\n", strerror(error));
            break;
        }
    }
    for (int i = 0; i < started; i++) {
        if (pthread_join(threads[i], NULL) != 0) {
            abort();
        }
    }
    free(threads);
    return started == workers;
}

static bool runNative(struct Work* work, int workers){
    atomic_init(&work->next, 0);
    return runPthreads(runNativeWorker, work, 0, workers);
}

static bool runGreenJobs(struct VM* vm, struct Work* work){
    for (int i = 0; i < work->count; i++) {
        if (vm_spawn(vm, work->run, jobAt(work, (unsigned int)i)) < 0) {
            perror("vm_spawn");
            return false;
        }
    }
    bool ok = vm_run(vm) == 0;
    if (!ok) {
        perror("vm_run");
    }
    return ok;
}

static bool runGreen(struct Work* work, int workers){
    struct VM vm;
    if (vm_init(&vm, workers) != 0) {
        perror("vm_init");
        return false;
    }
    bool ok = runGreenJobs(&vm, work);
    vm_destroy(&vm);
    return ok;
}

static bool runWork(enum Mode mode, struct Work* work, int workers){
    return mode == GREEN ? runGreen(work, workers) : runNative(work, workers);
}

static uint64_t nowNs(clockid_t clock){
    struct timespec now;
    if (clock_gettime(clock, &now) != 0) {
        perror("clock_gettime");
        exit(EXIT_FAILURE);
    }
    return (uint64_t)now.tv_sec * UINT64_C(1000000000) + (uint64_t)now.tv_nsec;
}

static double milliseconds(uint64_t ns){
    return (double)ns / 1000000.0;
}

struct FibJob {
    int n;
    uint64_t result;
};

static uint64_t fibonacciDfs(int n){
    if (n < 2) {
        return (uint64_t)n;
    }
    return fibonacciDfs(n - 1) + fibonacciDfs(n - 2);
}

static int splitFibonacci(struct FibJob* jobs, int n, int depth){
    if (depth == 0 || n < 2) {
        jobs[0].n = n;
        return 1;
    }
    int left = splitFibonacci(jobs, n - 1, depth - 1);
    return left + splitFibonacci(jobs + left, n - 2, depth - 1);
}

static void runFibJob(void* arg){
    struct FibJob* job = arg;
    job->result = fibonacciDfs(job->n);
}

static int benchmarkFibonacci(enum Mode mode, int n, int workers){
    struct FibJob jobs[FIB_SUBTREES] = {0};
    int count = mode == SERIAL ? 1 : splitFibonacci(jobs, n, FIB_SPLIT_DEPTH);
    if (mode == SERIAL) {
        jobs[0].n = n;
    }
    struct Work work = { .run = runFibJob, .jobs = jobs, .jobSize = sizeof(*jobs), .count = count };
    uint64_t cpuStart = nowNs(CLOCK_PROCESS_CPUTIME_ID);
    uint64_t start = nowNs(CLOCK_MONOTONIC);
    if (mode == SERIAL) {
        runFibJob(jobs);
    } else if (!runWork(mode, &work, workers)) {
        return 1;
    }
    uint64_t elapsed = nowNs(CLOCK_MONOTONIC) - start;
    uint64_t cpu = nowNs(CLOCK_PROCESS_CPUTIME_ID) - cpuStart;

    uint64_t result = 0;
    for (int i = 0; i < count; i++) {
        if (jobs[i].result != benchmark_fib(jobs[i].n)) {
            fprintf(stderr, "Fibonacci subtree %d produced an incorrect result\n", i);
            return 1;
        }
        result += jobs[i].result;
    }
    if (result != benchmark_fib(n)) {
        fprintf(stderr, "Fibonacci checksum mismatch\n");
        return 1;
    }
    printf("elapsed_ms=%.6f cpu_ms=%.6f checksum=%" PRIu64 " subtrees=%d\n",
           milliseconds(elapsed), milliseconds(cpu), result, count);
    return 0;
}

struct IoLane {
    int client;
    int server;
    int timer;
    unsigned char request;
    bool green;
    uint64_t* latency;
    int count;
    int step;
    int cpuRounds;
    uint64_t started;
    uint64_t payload;
};

struct IoServer {
    struct IoLane* lanes;
    struct pollfd* fds;
    int count;
    int requests;
    struct itimerspec delay;
    int peakPending;
    bool completed;
};

struct ReactorShard {
    struct IoLane* lanes;
    int count;
    bool completed;
};

static ssize_t readNative(int fd, void* data, size_t size){
    ssize_t result;
    do {
        result = read(fd, data, size);
    } while (result < 0 && errno == EINTR);
    return result;
}

static bool sendByte(int fd, unsigned char value){
    ssize_t result;
    do {
        result = send(fd, &value, sizeof(value), MSG_NOSIGNAL);
    } while (result < 0 && errno == EINTR);
    return result == sizeof(value);
}

static bool beginIoRequest(struct IoLane* lane){
    lane->started = nowNs(CLOCK_MONOTONIC);
    return sendByte(lane->client, (unsigned char)lane->step);
}

static bool finishIoRequest(struct IoLane* lane, unsigned char received){
    if (received != (unsigned char)lane->step) {
        return false;
    }
    uint64_t payload = lane->payload;
    for (int i = 0; i < lane->cpuRounds; i++) {
        payload ^= payload << 13;
        payload ^= payload >> 7;
        payload ^= payload << 17;
    }
    lane->payload = payload;
    lane->latency[lane->step++] = nowNs(CLOCK_MONOTONIC) - lane->started;
    return true;
}

static void runIoLane(void* arg){
    struct IoLane* lane = arg;
    while (lane->step < lane->count && beginIoRequest(lane)) {
        unsigned char received;
        ssize_t bytes = lane->green ? gt_read(lane->client, &received, sizeof(received))
                                    : readNative(lane->client, &received, sizeof(received));
        if (bytes != sizeof(received) || !finishIoRequest(lane, received)) {
            break;
        }
    }
    if (lane->step != lane->count) {
        shutdown(lane->client, SHUT_RDWR);
    }
}

static bool runReactorLoop(int epollFd, const struct ReactorShard* shard){
    for (int i = 0; i < shard->count; i++) {
        struct IoLane* lane = &shard->lanes[i];
        struct epoll_event event = {.events = EPOLLIN, .data.ptr = lane};
        if (epoll_ctl(epollFd, EPOLL_CTL_ADD, lane->client, &event) != 0 || !beginIoRequest(lane)) {
            return false;
        }
    }

    struct epoll_event events[MAX_EVENT_WAITERS];
    int active = shard->count;
    while (active > 0) {
        int ready = epoll_wait(epollFd, events, shard->count, -1);
        if (ready < 0 && errno == EINTR) {
            continue;
        }
        if (ready < 0) {
            return false;
        }
        for (int i = 0; i < ready; i++) {
            struct IoLane* lane = events[i].data.ptr;
            if (lane->step == lane->count) {
                continue;
            }
            unsigned char received;
            ssize_t bytes = readNative(lane->client, &received, sizeof(received));
            if (bytes < 0 && (errno == EAGAIN || errno == EWOULDBLOCK) &&
                !(events[i].events & (EPOLLERR | EPOLLHUP))) {
                continue;
            }
            if (bytes != sizeof(received) || !finishIoRequest(lane, received)) {
                return false;
            }
            if (lane->step == lane->count) {
                active--;
            } else if (!beginIoRequest(lane)) {
                return false;
            }
        }
    }
    return true;
}

static void shutdownClients(struct IoLane* lanes, int count){
    for (int i = 0; i < count; i++) {
        shutdown(lanes[i].client, SHUT_RDWR);
    }
}

static void* runReactor(void* arg){
    struct ReactorShard* shard = arg;
    int epollFd = epoll_create1(EPOLL_CLOEXEC);
    if (epollFd >= 0) {
        shard->completed = runReactorLoop(epollFd, shard);
        close(epollFd);
    }
    if (!shard->completed) {
        shutdownClients(shard->lanes, shard->count);
    }
    return NULL;
}

static bool runReactors(const struct IoServer* server, int workers){
    struct ReactorShard shards[MAX_WORKERS] = {0};
    int offset = 0;
    for (int i = 0; i < workers; i++) {
        int count = server->count / workers + (i < server->count % workers);
        shards[i] = (struct ReactorShard){.lanes = server->lanes + offset, .count = count};
        offset += count;
    }
    if (workers == 1) {
        runReactor(shards);
    } else if (!runPthreads(runReactor, shards, sizeof(*shards), workers)) {
        return false;
    }
    for (int i = 0; i < workers; i++) {
        if (!shards[i].completed) {
            return false;
        }
    }
    return true;
}

static bool serveRequests(struct IoServer* server){
    int replied = 0;
    int pending = 0;
    while (replied < server->requests) {
        int ready = poll(server->fds, (nfds_t)server->count * 2, -1);
        if (ready < 0 && errno == EINTR) {
            continue;
        }
        if (ready < 0) {
            perror("poll");
            return false;
        }
        for (int i = 0; i < server->count; i++) {
            struct IoLane* lane = &server->lanes[i];
            short socketEvents = server->fds[2 * i].revents;
            short timerEvents = server->fds[2 * i + 1].revents;
            if ((socketEvents | timerEvents) & (POLLERR | POLLHUP | POLLNVAL)) {
                return false;
            }
            if (socketEvents & POLLIN) {
                if (readNative(lane->server, &lane->request, sizeof(lane->request)) != sizeof(lane->request)
                    || timerfd_settime(lane->timer, 0, &server->delay, NULL) != 0) {
                    return false;
                }
                pending++;
                if (pending > server->peakPending) {
                    server->peakPending = pending;
                }
            }
            if (timerEvents & POLLIN) {
                uint64_t expirations;
                if (readNative(lane->timer, &expirations, sizeof(expirations)) != sizeof(expirations)
                    || !sendByte(lane->server, lane->request)) {
                    return false;
                }
                pending--;
                replied++;
            }
        }
    }
    return true;
}

static void* runIoServer(void* arg){
    struct IoServer* server = arg;
    server->completed = serveRequests(server);
    if (!server->completed) {
        for (int i = 0; i < server->count; i++) {
            shutdown(server->lanes[i].server, SHUT_RDWR);
        }
    }
    return NULL;
}

static bool openIoLane(struct IoLane* lane, enum Mode mode){
    int sockets[2];
    if (socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, sockets) != 0) {
        perror("socketpair");
        return false;
    }
    lane->client = sockets[0];
    lane->server = sockets[1];
    if (mode != PTHREAD && fcntl(lane->client, F_SETFL, O_NONBLOCK) != 0) {
        perror("fcntl");
    } else {
        lane->timer = timerfd_create(CLOCK_MONOTONIC, TFD_CLOEXEC);
        if (lane->timer >= 0) {
            return true;
        }
        perror("timerfd_create");
    }
    close(lane->client);
    close(lane->server);
    return false;
}

#ifdef MNSCHEDULER_VM_MANAGED_FDS
static bool runManagedIo(const struct IoServer* server, struct Work* work, int workers){
    struct VM vm;
    if (vm_init(&vm, workers) != 0) {
        perror("vm_init");
        return false;
    }
    bool ok = true;
    for (int i = 0; i < server->count; i++) {
        if (vm_manage_fd(&vm, server->lanes[i].client) != 0) {
            perror("vm_manage_fd");
            ok = false;
            break;
        }
    }
    // Destroying the VM removes the watches. The caller closes the sockets.
    ok = ok && runGreenJobs(&vm, work);
    vm_destroy(&vm);
    return ok;
}
#endif

static bool timeIo(struct IoServer* server, enum Mode mode, int workers, bool managed,
                   uint64_t* elapsed){
    pthread_t responder;
    uint64_t start = nowNs(CLOCK_MONOTONIC);
    int error = pthread_create(&responder, NULL, runIoServer, server);
    if (error != 0) {
        fprintf(stderr, "pthread_create: %s\n", strerror(error));
        return false;
    }
    struct Work work = {
        .run = runIoLane, .jobs = server->lanes, .jobSize = sizeof(*server->lanes), .count = server->count,
    };
#ifndef MNSCHEDULER_VM_MANAGED_FDS
    (void)managed;
#endif
    bool ok;
    if (mode == REACTOR) {
        ok = runReactors(server, workers);
#ifdef MNSCHEDULER_VM_MANAGED_FDS
    } else if (managed) {
        ok = runManagedIo(server, &work, workers);
#endif
    } else {
        ok = runWork(mode, &work, workers);
    }
    if (!ok) {
        shutdownClients(server->lanes, server->count);
    }
    if (pthread_join(responder, NULL) != 0) {
        abort();
    }
    *elapsed = nowNs(CLOCK_MONOTONIC) - start;
    return ok && server->completed;
}

static int compareLatency(const void* a, const void* b){
    uint64_t left = *(const uint64_t*)a;
    uint64_t right = *(const uint64_t*)b;
    return (left > right) - (left < right);
}

static int benchmarkIo(enum Mode mode, int requests, int concurrency, int delayMs,
                       int workers, int cpuRounds, bool managed){
    struct IoLane* lanes = calloc((size_t)concurrency, sizeof(*lanes));
    struct pollfd* fds = calloc(2 * (size_t)concurrency, sizeof(*fds));
    uint64_t* latency = calloc((size_t)requests, sizeof(*latency));
    int status = 1;
    int opened = 0;
    if (lanes == NULL || fds == NULL || latency == NULL) {
        perror("calloc");
        goto cleanup;
    }
    int offset = 0;
    for (; opened < concurrency; opened++) {
        struct IoLane* lane = &lanes[opened];
        lane->green = mode == GREEN;
        lane->cpuRounds = cpuRounds;
        lane->payload = (uint64_t)opened + 1;
        lane->count = requests / concurrency + (opened < requests % concurrency);
        lane->latency = latency + offset;
        offset += lane->count;
        if (!openIoLane(lane, mode)) {
            goto cleanup;
        }
        fds[2 * opened] = (struct pollfd){.fd = lane->server, .events = POLLIN};
        fds[2 * opened + 1] = (struct pollfd){.fd = lane->timer, .events = POLLIN};
    }

    struct IoServer server = {
        .lanes = lanes, .fds = fds, .count = concurrency, .requests = requests,
        .delay.it_value = {delayMs / 1000, (long)(delayMs % 1000) * 1000000L},
    };
    uint64_t elapsed;
    uint64_t cpuStart = nowNs(CLOCK_PROCESS_CPUTIME_ID);
    if (!timeIo(&server, mode, workers, managed, &elapsed)) {
        fprintf(stderr, "I/O benchmark stopped before all requests received replies\n");
        goto cleanup;
    }
    uint64_t cpu = nowNs(CLOCK_PROCESS_CPUTIME_ID) - cpuStart;
    qsort(latency, (size_t)requests, sizeof(*latency), compareLatency);
    if (latency[0] == 0) {
        fprintf(stderr, "I/O benchmark is missing request latencies\n");
        goto cleanup;
    }
    size_t p95 = (size_t)requests - (size_t)requests / 20 - 1;
    uint64_t checksum = 0;
    for (int i = 0; i < concurrency; i++) {
        checksum += lanes[i].payload;
    }
    printf("elapsed_ms=%.6f cpu_ms=%.6f requests=%d peak_pending=%d p95_ms=%.6f checksum=%" PRIu64 "\n",
           milliseconds(elapsed), milliseconds(cpu), requests, server.peakPending,
           milliseconds(latency[p95]), checksum);
    status = 0;

cleanup:
    for (int i = 0; i < opened; i++) {
        close(lanes[i].timer);
        close(lanes[i].server);
        close(lanes[i].client);
    }
    free(latency);
    free(fds);
    free(lanes);
    return status;
}

static int nonnegativeInt(const char* text){
    char* end;
    errno = 0;
    long value = strtol(text, &end, 10);
    return errno == 0 && end != text && *end == '\0' && value >= 0 && value <= INT_MAX
        ? (int)value : -1;
}

int main(int argc, char** argv){
    if (argc == 2 && strcmp(argv[1], "limits") == 0) {
        printf("workers=%d concurrency=%d reactors=%d cpu_rounds=1\n",
               MAX_WORKERS, MAX_EVENT_WAITERS, MAX_WORKERS);
        return 0;
    }
    if (argc >= 3) {
        bool managed = false;
#ifdef MNSCHEDULER_VM_MANAGED_FDS
        managed = strcmp(argv[2], "green-managed") == 0;
#endif
        enum Mode mode = strcmp(argv[2], "green") == 0 ? GREEN
                         : strcmp(argv[2], "pthread") == 0 ? PTHREAD
                         : strcmp(argv[2], "reactor") == 0 ? REACTOR : SERIAL;
        if (argc == 5 && mode != REACTOR && strcmp(argv[1], "fib") == 0) {
            int n = nonnegativeInt(argv[3]);
            int workers = nonnegativeInt(argv[4]);
            if (n > 0 && n <= 93 && workers > 0 && workers <= MAX_WORKERS
                && (mode != SERIAL || (strcmp(argv[2], "serial") == 0 && workers == 1))) {
                return benchmarkFibonacci(mode, n, workers);
            }
        }
        if ((argc == 7 || argc == 8) && strcmp(argv[1], "io") == 0 &&
            (mode != SERIAL || managed)) {
            if (managed) {
                mode = GREEN;
            }
            int requests = nonnegativeInt(argv[3]);
            int concurrency = nonnegativeInt(argv[4]);
            int delayMs = nonnegativeInt(argv[5]);
            int workers = nonnegativeInt(argv[6]);
            int cpuRounds = argc == 8 ? nonnegativeInt(argv[7]) : 0;
            bool validWorkers = mode == PTHREAD ? workers == concurrency
                               : workers <= MAX_WORKERS && (mode == GREEN || workers <= concurrency);
            if (concurrency > 0 && concurrency <= requests && concurrency <= MAX_EVENT_WAITERS
                && delayMs > 0 && workers > 0 && validWorkers && cpuRounds >= 0) {
                return benchmarkIo(mode, requests, concurrency, delayMs, workers, cpuRounds,
                                   managed);
            }
        }
    }
    fprintf(stderr, "usage: %s fib serial|green|pthread n workers\n"
                    "       %s io green|green-managed|pthread|reactor requests concurrency delay_ms workers [cpu_rounds]\n",
            argv[0], argv[0]);
    return 2;
}
