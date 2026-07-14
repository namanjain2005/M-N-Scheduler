#if !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include "VM.h"

#include <errno.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

#if !defined(CLOCK_MONOTONIC)
#include <sys/time.h>
#endif

static unsigned long long nowMs(void){
#if defined(CLOCK_MONOTONIC)
    struct timespec ts;

    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0;
    }

    return ((unsigned long long)ts.tv_sec * 1000ull) +
        ((unsigned long long)ts.tv_nsec / 1000000ull);
#else
    struct timeval tv;

    if (gettimeofday(&tv, NULL) != 0) {
        return 0;
    }

    return ((unsigned long long)tv.tv_sec * 1000ull) +
        ((unsigned long long)tv.tv_usec / 1000ull);
#endif
}

static void wakeThread(struct VM* vm, struct GreenThread* gt){
    if (gt == NULL) {
        return;
    }

    if (vm_enqueue_ready_thread(vm, gt) != 0) {
        fprintf(stderr, "global run queue is full while waking gt %d\n", gt->id);
        gt->state = DONE;
        atomic_fetch_sub(&vm->activeThreadCount, 1);
        gt_destroy(gt);
    }
}

int vm_enqueue_ready_thread(struct VM* vm, struct GreenThread* gt){
    if (vm == NULL || gt == NULL) {
        return -1;
    }

    gt_mark_ready(gt);
    if (enqueueRunQueue(&vm->globalQueue, gt) != 0) {
        return -1;
    }

    return 0;
}

int vm_init(struct VM* vm, int workerCount){
    if (vm == NULL || workerCount <= 0 || workerCount > MAX_WORKERS) {
        return -1;
    }

    vm->workerCount = workerCount;
    atomic_init(&vm->nextThreadId, 1);
    atomic_init(&vm->nextSpawnWorker, 0);
    atomic_init(&vm->activeThreadCount, 0);
    initRunQueue(&vm->globalQueue);
    pthread_mutex_init(&vm->eventLock, NULL);

    for (int i = 0; i < MAX_EVENT_WAITERS; i++) {
        vm->timerWaiters[i].active = 0;
        vm->timerWaiters[i].deadlineMs = 0;
        vm->timerWaiters[i].thread = NULL;

        vm->fdWaiters[i].active = 0;
        vm->fdWaiters[i].fd = -1;
        vm->fdWaiters[i].events = 0;
        vm->fdWaiters[i].thread = NULL;
    }

    for (int i = 0; i < workerCount; i++) {
        worker_init(&vm->workers[i], vm, i);
    }

    return 0;
}

int vm_spawn(struct VM* vm, GreenThreadFn fn, void* arg){
    if (vm == NULL || fn == NULL) {
        return -1;
    }

    int id = atomic_fetch_add(&vm->nextThreadId, 1);
    struct GreenThread* gt = gt_create(id, fn, arg);
    if (gt == NULL) {
        return -1;
    }

    atomic_fetch_add(&vm->activeThreadCount, 1);

    int enqueueResult = enqueueRunQueue(worker_choose_spawn_queue(vm), gt);
    if (enqueueResult != 0) {
        atomic_fetch_sub(&vm->activeThreadCount, 1);
        gt_destroy(gt);
        return -1;
    }

    return id;
}

int vm_run(struct VM* vm){
    if (vm == NULL) {
        return -1;
    }

    for (int i = 0; i < vm->workerCount; i++){
        if (pthread_create(&vm->workers[i].os_thread, NULL, worker_main, &vm->workers[i]) != 0){
            perror("pthread_create");
            return -1;
        }
    }

    for (int i = 0; i < vm->workerCount; i++){
        if (pthread_join(vm->workers[i].os_thread, NULL) != 0){
            perror("pthread_join");
            return -1;
        }
    }
    return 0;
}

void vm_destroy(struct VM* vm){
    if (vm == NULL) {
        return;
    }

    for (int i = 0; i < vm->workerCount; i++) {
        worker_destroy(&vm->workers[i]);
    }

    destroyRunQueue(&vm->globalQueue);
    pthread_mutex_destroy(&vm->eventLock);
}

int vm_register_sleep(struct VM* vm, struct GreenThread* gt, int milliseconds){
    if (vm == NULL || gt == NULL) {
        return -1;
    }

    if (gt->state == WAITING || gt->state == DONE) {
        return -1;
    }

    if (milliseconds < 0) {
        milliseconds = 0;
    }

    unsigned long long deadline = nowMs() + (unsigned long long)milliseconds;

    pthread_mutex_lock(&vm->eventLock);
    for (int i = 0; i < MAX_EVENT_WAITERS; i++) {
        if (!vm->timerWaiters[i].active) {
            vm->timerWaiters[i].active = 1;
            vm->timerWaiters[i].deadlineMs = deadline;
            vm->timerWaiters[i].thread = gt;
            gt->state = WAITING;
            pthread_mutex_unlock(&vm->eventLock);
            return 0;
        }
    }
    pthread_mutex_unlock(&vm->eventLock);

    return -1;
}

int vm_register_readable(struct VM* vm, struct GreenThread* gt, int fd){
    if (vm == NULL || gt == NULL || fd < 0) {
        return -1;
    }

    if (gt->state == WAITING || gt->state == DONE) {
        return -1;
    }

    pthread_mutex_lock(&vm->eventLock);
    for (int i = 0; i < MAX_EVENT_WAITERS; i++) {
        if (!vm->fdWaiters[i].active) {
            vm->fdWaiters[i].active = 1;
            vm->fdWaiters[i].fd = fd;
            vm->fdWaiters[i].events = POLLIN;
            vm->fdWaiters[i].thread = gt;
            gt->state = WAITING;
            pthread_mutex_unlock(&vm->eventLock);
            return 0;
        }
    }
    pthread_mutex_unlock(&vm->eventLock);

    return -1;
}

void vm_poll_events(struct VM* vm){
    if (vm == NULL) {
        return;
    }

    struct pollfd pollFds[MAX_EVENT_WAITERS];
    int waiterIndexes[MAX_EVENT_WAITERS];
    int pollCount = 0;
    unsigned long long now = nowMs();

    pthread_mutex_lock(&vm->eventLock);
    for (int i = 0; i < MAX_EVENT_WAITERS; i++) {
        if (vm->timerWaiters[i].active && vm->timerWaiters[i].deadlineMs <= now) {
            struct GreenThread* gt = vm->timerWaiters[i].thread;
            vm->timerWaiters[i].active = 0;
            vm->timerWaiters[i].deadlineMs = 0;
            vm->timerWaiters[i].thread = NULL;
            wakeThread(vm, gt);
        }

        if (vm->fdWaiters[i].active) {
            pollFds[pollCount].fd = vm->fdWaiters[i].fd;
            pollFds[pollCount].events = vm->fdWaiters[i].events;
            pollFds[pollCount].revents = 0;
            waiterIndexes[pollCount] = i;
            pollCount++;
        }
    }
    pthread_mutex_unlock(&vm->eventLock);

    if (pollCount == 0) {
        return;
    }

    int readyCount = poll(pollFds, (nfds_t)pollCount, 0);//use epoll uses red black tree
    if (readyCount <= 0) {
        return;
    }

    pthread_mutex_lock(&vm->eventLock);
    for (int i = 0; i < pollCount; i++) {
        if (pollFds[i].revents == 0) {
            continue;
        }

        int waiterIndex = waiterIndexes[i];
        if (!vm->fdWaiters[waiterIndex].active) {
            continue;
        }

        struct GreenThread* gt = vm->fdWaiters[waiterIndex].thread;
        vm->fdWaiters[waiterIndex].active = 0;
        vm->fdWaiters[waiterIndex].fd = -1;
        vm->fdWaiters[waiterIndex].events = 0;
        vm->fdWaiters[waiterIndex].thread = NULL;
        wakeThread(vm, gt);
    }
    pthread_mutex_unlock(&vm->eventLock);
}
