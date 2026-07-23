#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#endif
#if !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include "VM.h"

#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/epoll.h>
#include <time.h>
#include <unistd.h>

#if !defined(CLOCK_MONOTONIC)
#include <sys/time.h>
#endif

static int ensureFdTableCapacity(struct VM* vm, int fd){
    if (fd < vm->fdToWaiterSize) {
        return 0;
    }

    int oldSize = vm->fdToWaiterSize;
    int newSize = oldSize > 0 ? oldSize : 64;
    while (fd >= newSize) {
        if (newSize > INT_MAX / 2) {
            errno = ENOMEM;
            return -1;
        }
        newSize *= 2;
    }

    int* resized = realloc(vm->fdToWaiter, sizeof(int) * (size_t)newSize);
    if (resized == NULL) {
        errno = ENOMEM;
        return -1;
    }

    for (int i = oldSize; i < newSize; i++) {
        resized[i] = -1;
    }

    vm->fdToWaiter = resized;
    vm->fdToWaiterSize = newSize;
    return 0;
}

static int allocateFdWaiterLocked(struct VM* vm){
    int index = vm->freeFdWaiterHead;
    if (index == -1) {
        return -1;
    }

    vm->freeFdWaiterHead = vm->fdWaiters[index].nextFree;
    vm->fdWaiters[index].nextFree = -1;
    return index;
}

static void releaseFdWaiterLocked(struct VM* vm, int index){
    if (index < 0 || index >= MAX_EVENT_WAITERS) {
        return;
    }

    vm->fdWaiters[index].active = 0;
    vm->fdWaiters[index].fd = -1;
    vm->fdWaiters[index].events = 0;
    vm->fdWaiters[index].thread = NULL;
    vm->fdWaiters[index].nextFree = vm->freeFdWaiterHead;
    vm->freeFdWaiterHead = index;
}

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
    if (enqueueRunQueueWithRetry(&vm->globalQueue, gt, RUN_QUEUE_ENQUEUE_RETRIES) != 0) {
        return -1;
    }

    return 0;
}

int vm_init(struct VM* vm, int workerCount){
    if (vm == NULL || workerCount <= 0 || workerCount > MAX_WORKERS) {
        return -1;
    }

    vm->workerCount = workerCount;
    vm->freeFdWaiterHead = 0;
    vm->fdToWaiter = NULL;
    vm->fdToWaiterSize = 0;
    vm->epollFd = epoll_create1(EPOLL_CLOEXEC);
    if (vm->epollFd == -1) {
        perror("epoll_create1");
        return -1;
    }

    atomic_init(&vm->nextThreadId, 1);
    atomic_init(&vm->nextSpawnWorker, 0);
    atomic_init(&vm->activeThreadCount, 0);
    initRunQueue(&vm->globalQueue, MAX_QUEUE_SIZE);
    pthread_mutex_init(&vm->eventLock, NULL);

    for (int i = 0; i < MAX_EVENT_WAITERS; i++) {
        vm->timerWaiters[i].active = 0;
        vm->timerWaiters[i].deadlineMs = 0;
        vm->timerWaiters[i].thread = NULL;

        vm->fdWaiters[i].active = 0;
        vm->fdWaiters[i].fd = -1;
        vm->fdWaiters[i].events = 0;
        vm->fdWaiters[i].nextFree = i + 1;
        vm->fdWaiters[i].thread = NULL;
    }
    vm->fdWaiters[MAX_EVENT_WAITERS - 1].nextFree = -1;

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

    int enqueueResult = enqueueRunQueueWithRetry(worker_choose_spawn_queue(vm),
        gt,
        RUN_QUEUE_ENQUEUE_RETRIES);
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

    if (vm->epollFd != -1) {
        close(vm->epollFd);
        vm->epollFd = -1;
    }

    free(vm->fdToWaiter);
    vm->fdToWaiter = NULL;
    vm->fdToWaiterSize = 0;
    vm->freeFdWaiterHead = -1;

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

    if (ensureFdTableCapacity(vm, fd) != 0) {
        pthread_mutex_unlock(&vm->eventLock);
        return -1;
    }

    if (vm->fdToWaiter[fd] != -1) {
        errno = EBUSY;
        pthread_mutex_unlock(&vm->eventLock);
        return -1;
    }

    int waiterIndex = allocateFdWaiterLocked(vm);
    if (waiterIndex == -1) {
        errno = ENOSPC;
        pthread_mutex_unlock(&vm->eventLock);
        return -1;
    }

    vm->fdWaiters[waiterIndex].active = 1;
    vm->fdWaiters[waiterIndex].fd = fd;
    vm->fdWaiters[waiterIndex].events = EPOLLIN | EPOLLONESHOT;
    vm->fdWaiters[waiterIndex].thread = gt;
    vm->fdToWaiter[fd] = waiterIndex;

    struct epoll_event event;
    event.events = (uint32_t)vm->fdWaiters[waiterIndex].events;
    event.data.u32 = (uint32_t)waiterIndex;

    if (epoll_ctl(vm->epollFd, EPOLL_CTL_ADD, fd, &event) != 0) {
        vm->fdToWaiter[fd] = -1;
        releaseFdWaiterLocked(vm, waiterIndex);
        pthread_mutex_unlock(&vm->eventLock);
        return -1;
    }

    gt->state = WAITING;
    pthread_mutex_unlock(&vm->eventLock);

    return 0;
}

void vm_process_events(struct VM* vm){
    if (vm == NULL) {
        return;
    }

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
    }
    pthread_mutex_unlock(&vm->eventLock);

    if (vm->epollFd == -1) {
        return;
    }

    struct epoll_event readyEvents[MAX_EVENT_WAITERS];
    int readyCount = epoll_wait(vm->epollFd, readyEvents, MAX_EVENT_WAITERS, 0);
    if (readyCount <= 0) {
        return;
    }

    pthread_mutex_lock(&vm->eventLock);
    for (int i = 0; i < readyCount; i++) {
        int waiterIndex = (int)readyEvents[i].data.u32;
        if (waiterIndex < 0 || waiterIndex >= MAX_EVENT_WAITERS) {
            continue;
        }

        if (!vm->fdWaiters[waiterIndex].active) {
            continue;
        }

        struct GreenThread* gt = vm->fdWaiters[waiterIndex].thread;
        int fd = vm->fdWaiters[waiterIndex].fd;
        if (fd >= 0 && fd < vm->fdToWaiterSize &&
            vm->fdToWaiter[fd] == waiterIndex) {
            vm->fdToWaiter[fd] = -1;
        }

        releaseFdWaiterLocked(vm, waiterIndex);

        if (epoll_ctl(vm->epollFd, EPOLL_CTL_DEL, fd, NULL) != 0 &&
            errno != EBADF &&
            errno != ENOENT) {
            perror("epoll_ctl DEL");
        }

        wakeThread(vm, gt);
    }
    pthread_mutex_unlock(&vm->eventLock);
}
