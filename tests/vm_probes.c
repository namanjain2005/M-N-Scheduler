#define _GNU_SOURCE

#include "mnscheduler/VM.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/epoll.h>
#include <unistd.h>

#define REQUIRE(condition) do { \
    if (!(condition)) { \
        fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #condition); \
        abort(); \
    } \
} while (0)

struct StartupProbe {
    struct VM* vm;
    int failCreateAt;
    int creates;
    int joins;
};

static struct StartupProbe* startup;
static struct epoll_event replayEvent;
static int replayCount;
static bool forbidBlockingPoll;
static int watchedFd = -1;
static int epollAdds, epollMods, epollDeletes;
static bool failRearm;

static void countRun(void* arg){
    (*(int*)arg)++;
}

static int probeThreadCreate(pthread_t* thread, const pthread_attr_t* attr,
                             void* (*entry)(void*), void* arg){
    if (startup != NULL && ++startup->creates == startup->failCreateAt) {
        return EAGAIN;
    }
    return pthread_create(thread, attr, entry, arg);
}

static int probeThreadJoin(pthread_t thread, void** result){
    if (startup != NULL) {
        startup->joins++;
        struct VM* vm = startup->vm;
        int rejectedRuns = 0;
        // vm_run has left its wait loop, but has yet to open the next run.
        REQUIRE(vm->runState == VM_STOPPING);
        REQUIRE(vm->liveWorkers == 0);
        REQUIRE(vm_spawn(vm, countRun, &rejectedRuns) == -1 && errno == ESHUTDOWN);
        REQUIRE(vm_run(vm) == -1 && errno == EBUSY);
    }
    return pthread_join(thread, result);
}

static int probeEpollWait(int epollFd, struct epoll_event* events, int maxEvents, int timeout){
    REQUIRE(!forbidBlockingPoll || timeout == 0);
    if (replayCount == 0) {
        return epoll_wait(epollFd, events, maxEvents, timeout);
    }
    REQUIRE(maxEvents >= replayCount);
    int count = replayCount;
    for (int i = 0; i < count; i++) {
        events[i] = replayEvent;
    }
    replayCount = 0;
    return count;
}

static int probeEpollCtl(int epollFd, int op, int fd, struct epoll_event* event){
    if (fd == watchedFd) {
        switch (op) {
            case EPOLL_CTL_ADD: epollAdds++; break;
            case EPOLL_CTL_MOD:
                epollMods++;
                if (failRearm) {
                    errno = ENOMEM;
                    return -1;
                }
                break;
            case EPOLL_CTL_DEL: epollDeletes++; break;
        }
    }
    return epoll_ctl(epollFd, op, fd, event);
}

// Exercise the production call sites with controllable syscall results.
#define pthread_create probeThreadCreate
#define pthread_join probeThreadJoin
#define epoll_wait probeEpollWait
#define epoll_ctl probeEpollCtl
#include "../src/VM.c"
#undef epoll_ctl
#undef epoll_wait
#undef pthread_join
#undef pthread_create

static void checkStartupAndShutdown(void){
    struct VM vm;
    int executed = 0;
    REQUIRE(vm_init(&vm, 2) == 0);
    REQUIRE(vm_spawn(&vm, countRun, &executed) > 0);
    struct StartupProbe probe = {.vm = &vm, .failCreateAt = 2};
    startup = &probe;
    REQUIRE(vm_run(&vm) == -1 && errno == EAGAIN);
    REQUIRE(probe.creates == 2 && probe.joins == 1);
    REQUIRE(executed == 0);
    REQUIRE(atomic_load(&vm.activeThreadCount) == 1);
    REQUIRE(vm.runState == VM_IDLE);

    // A successful retry drains the preloaded task and closes admission at zero.
    probe = (struct StartupProbe){.vm = &vm};
    REQUIRE(vm_run(&vm) == 0);
    REQUIRE(probe.creates == 2 && probe.joins == 2);
    REQUIRE(executed == 1);
    REQUIRE(atomic_load(&vm.activeThreadCount) == 0);
    REQUIRE(vm.runState == VM_IDLE);
    startup = NULL;

    REQUIRE(vm_spawn(&vm, countRun, &executed) > 0);
    REQUIRE(vm_run(&vm) == 0);
    REQUIRE(executed == 2);
    vm_destroy(&vm);
}

static void checkStaleAndDuplicateEvents(void){
    struct VM vm;
    int oldPipe[2], newPipe[2];
    int unused = 0;
    REQUIRE(vm_init(&vm, 1) == 0);
    REQUIRE(pipe(oldPipe) == 0 && pipe(newPipe) == 0);
    struct GreenThread* old = gt_create(1, countRun, &unused);
    struct GreenThread* next = gt_create(2, countRun, &unused);
    REQUIRE(old != NULL && next != NULL);
    REQUIRE(vm_register_readable(&vm, old, oldPipe[0]) == 0);
    int index = old->waiterIndex;
    uint32_t oldGeneration = vm.fdWaiters[index].generation;
    REQUIRE(write(oldPipe[1], "x", 1) == 1);
    // Capture the event a blocking poller could hold while another thread closes.
    REQUIRE(epoll_wait(vm.epollFd, &replayEvent, 1, 0) == 1);
    REQUIRE(vm_close_fd(&vm, oldPipe[0]) == 0);
    REQUIRE(worker_find_runnable_thread(&vm.workers[0]) == old);
    REQUIRE(old->waitError == EBADF);

    REQUIRE(vm_register_readable(&vm, next, newPipe[0]) == 0);
    REQUIRE(next->waiterIndex == index);
    REQUIRE(vm.fdWaiters[index].generation != oldGeneration);
    replayCount = 1;
    REQUIRE(worker_find_runnable_thread(&vm.workers[0]) == NULL);
    REQUIRE(replayCount == 0 && next->waiterIndex == index);
    REQUIRE(atomic_load(&vm.eventWaiterCount) == 1);

    REQUIRE(write(newPipe[1], "x", 1) == 1);
    REQUIRE(epoll_wait(vm.epollFd, &replayEvent, 1, 0) == 1);
    replayCount = 2;
    REQUIRE(worker_find_runnable_thread(&vm.workers[0]) == next);
    REQUIRE(next->waitError == 0 && next->waiterIndex == -1);
    REQUIRE(atomic_load(&vm.eventWaiterCount) == 0);
    REQUIRE(worker_find_runnable_thread(&vm.workers[0]) == NULL);
    vm_destroy(&vm);
    gt_destroy(next);
    gt_destroy(old);
    close(oldPipe[1]);
    close(newPipe[0]);
    close(newPipe[1]);
}

static void checkFixedGlobalQueueAdmission(void){
    struct VM vm;
    int executed = 0;
    REQUIRE(vm_init(&vm, 1) == 0);
    // Use a small shared ring to exhaust the VM's task capacity.
    destroyGlobalRunQueue(&vm.globalQueue);
    REQUIRE(initGlobalRunQueue(&vm.globalQueue, 2) == 0);

    REQUIRE(vm_spawn(&vm, countRun, &executed) > 0);
    REQUIRE(vm_spawn(&vm, countRun, &executed) > 0);
    REQUIRE(isGlobalRunQueueEmpty(&vm.globalQueue));
    REQUIRE(vm_spawn(&vm, countRun, &executed) == -1 && errno == EAGAIN);
    REQUIRE(atomic_load(&vm.activeThreadCount) == 2);
    REQUIRE(atomic_load(&vm.globalQueue.reserved) == 2);

    REQUIRE(vm_run(&vm) == 0 && executed == 2);
    REQUIRE(atomic_load(&vm.globalQueue.reserved) == 0);
    REQUIRE(vm_spawn(&vm, countRun, &executed) > 0);
    REQUIRE(vm_run(&vm) == 0 && executed == 3);
    vm_destroy(&vm);
}

static void checkManagedWatchReuse(void){
    struct VM vm;
    int fds[2], unmanaged[2], unused = 0;
    REQUIRE(vm_init(&vm, 1) == 0);
    REQUIRE(pipe(fds) == 0 && pipe(unmanaged) == 0);
    int alias = dup(fds[0]);
    REQUIRE(alias >= 0);
    struct GreenThread* task = gt_create(1, countRun, &unused);
    struct GreenThread* other = gt_create(2, countRun, &unused);
    REQUIRE(task != NULL && other != NULL);
    watchedFd = fds[0];
    REQUIRE(vm_manage_fd(&vm, watchedFd) == 0);
    REQUIRE(vm_register_readable(&vm, task, watchedFd) == 0);
    REQUIRE(vm_register_readable(&vm, other, watchedFd) == -1 && errno == EBUSY);
    REQUIRE(vm_register_readable(&vm, other, unmanaged[0]) == 0);
    REQUIRE(vm_manage_fd(&vm, unmanaged[0]) == -1 && errno == EBUSY);
    REQUIRE(vm.unmanagedWaiterCount == 1);
    vm_process_events(&vm); // Raw-close validation is due for the unmanaged wait.
    REQUIRE(epollAdds == 1 && epollMods == 0 && epollDeletes == 0);
    vm_abort_park(&vm, other);
    REQUIRE(vm.unmanagedWaiterCount == 0);

    REQUIRE(write(fds[1], "x", 1) == 1);
    REQUIRE(epoll_wait(vm.epollFd, &replayEvent, 1, 0) == 1);
    replayCount = 2;
    REQUIRE(worker_find_runnable_thread(&vm.workers[0]) == task);
    REQUIRE(task->waitError == 0 && task->waiterIndex == -1);
    REQUIRE(vm.fdWatches[watchedFd].disabled);
    REQUIRE(vm.readableWaiterCount == 0 && atomic_load(&vm.eventWaiterCount) == 0);
    REQUIRE(epollAdds == 1 && epollMods == 0 && epollDeletes == 0);
    struct epoll_event event;
    REQUIRE(epoll_wait(vm.epollFd, &event, 1, 0) == 0); // Byte still unread.

    failRearm = true;
    REQUIRE(vm_register_readable(&vm, task, watchedFd) == -1 && errno == ENOMEM);
    failRearm = false;
    REQUIRE(vm.fdWatches[watchedFd].disabled && task->waiterIndex == -1);
    REQUIRE(atomic_load(&vm.globalQueue.reserved) == 0);
    REQUIRE(vm_register_readable(&vm, task, watchedFd) == 0);
    REQUIRE(epollAdds == 1 && epollMods == 2 && epollDeletes == 0);
    replayCount = 1; // Old token, before the real notification from the rearm.
    REQUIRE(worker_find_runnable_thread(&vm.workers[0]) == NULL);
    REQUIRE(worker_find_runnable_thread(&vm.workers[0]) == task);
    REQUIRE(task->waitError == 0 && vm.fdWatches[watchedFd].disabled);

    REQUIRE(vm_close_fd(&vm, watchedFd) == 0);
    REQUIRE(epollDeletes == 1 && !vm.fdWatches[watchedFd].managed);
    REQUIRE(vm_manage_fd(&vm, watchedFd) == -1 && errno == EBADF);
    // Recreate the exact epoll key while the duplicate keeps the pipe open.
    REQUIRE(dup2(alias, watchedFd) == watchedFd);
    REQUIRE(vm_manage_fd(&vm, watchedFd) == 0);
    REQUIRE(vm_register_readable(&vm, task, watchedFd) == 0);
    REQUIRE(epollAdds == 2 && epollMods == 2);
    REQUIRE(vm_close_fd(&vm, watchedFd) == 0);
    REQUIRE(epollDeletes == 2);
    REQUIRE(worker_find_runnable_thread(&vm.workers[0]) == task);
    REQUIRE(task->waitError == EBADF && atomic_load(&vm.eventWaiterCount) == 0);

    watchedFd = -1;
    vm_destroy(&vm);
    gt_destroy(task);
    gt_destroy(other);
    close(alias);
    close(fds[1]);
    close(unmanaged[0]);
    close(unmanaged[1]);
}

static void checkParkRollback(void){
    struct VM vm;
    int fds[2];
    int unused = 0;
    REQUIRE(vm_init(&vm, 1) == 0);
    REQUIRE(pipe(fds) == 0);
    struct GreenThread* task = gt_create(1, countRun, &unused);
    REQUIRE(task != NULL);
    REQUIRE(write(fds[1], "x", 1) == 1);
    int firstFree = vm.freeFdWaiterHead;
    // Stand in for a failed context save, with and without a delivered event.
    for (int delivered = 0; delivered <= 1; delivered++) {
        atomic_store(&task->parkHandoff, false);
        REQUIRE(vm_register_readable(&vm, task, fds[0]) == 0);
        REQUIRE(vm.fdWatches[fds[0]].waiterIndex == firstFree);
        if (delivered) {
            vm_process_events(&vm);
            REQUIRE(task->waiterIndex == -1);
            REQUIRE(atomic_load(&task->parkHandoff));
            REQUIRE(isGlobalRunQueueEmpty(&vm.globalQueue));
        }
        vm_abort_park(&vm, task);
        vm_process_events(&vm);
        REQUIRE(task->state == RUNNING && task->waiterIndex == -1);
        REQUIRE(vm.freeFdWaiterHead == firstFree && vm.fdWatches[fds[0]].waiterIndex == -1);
        REQUIRE(vm.readableWaiterCount == 0 && atomic_load(&vm.eventWaiterCount) == 0);
        REQUIRE(atomic_load(&vm.globalQueue.reserved) == 0);
        REQUIRE(isGlobalRunQueueEmpty(&vm.globalQueue));
    }
    int closedFd = dup(fds[0]);
    REQUIRE(closedFd >= 0 && close(closedFd) == 0);
    REQUIRE(vm_register_readable(&vm, task, closedFd) == -1 && errno == EBADF);
    REQUIRE(vm.freeFdWaiterHead == firstFree);
    REQUIRE(closedFd >= vm.fdWatchCapacity || vm.fdWatches[closedFd].waiterIndex == -1);
    REQUIRE(task->state == RUNNING && task->waiterIndex == -1);
    REQUIRE(vm.readableWaiterCount == 0 && atomic_load(&vm.eventWaiterCount) == 0);
    REQUIRE(atomic_load(&vm.globalQueue.reserved) == 0);
    vm_destroy(&vm);
    gt_destroy(task);
    close(fds[0]);
    close(fds[1]);
}

static void checkPublicationAfterIdleSnapshot(void){
    struct VM vm;
    int unused = 0;
    REQUIRE(vm_init(&vm, 1) == 0);
    struct GreenThread* task = gt_create(1, countRun, &unused);
    REQUIRE(task != NULL);
    vm.workGeneration = UINT64_MAX;
    REQUIRE(worker_find_runnable_thread(&vm.workers[0]) == NULL);
    uint64_t snapshot = vm_work_generation(&vm);
    REQUIRE(vm_enqueue_ready_thread(&vm, task) == 0);
    REQUIRE(vm_enqueue_ready_thread(&vm, task) == 0);
    REQUIRE(vm_work_generation(&vm) == 0);
    forbidBlockingPoll = true;
    REQUIRE(!vm_wait_for_work(&vm, snapshot));
    forbidBlockingPoll = false;
    REQUIRE(!atomic_load(&vm.blockingPoller));
    REQUIRE(worker_find_runnable_thread(&vm.workers[0]) == task);
    REQUIRE(atomic_load(&task->queued) == 0);
    REQUIRE(worker_find_runnable_thread(&vm.workers[0]) == NULL);
    vm_destroy(&vm);
    gt_destroy(task);
}

int main(void){
    checkStartupAndShutdown();
    checkFixedGlobalQueueAdmission();
    checkStaleAndDuplicateEvents();
    checkManagedWatchReuse();
    checkParkRollback();
    checkPublicationAfterIdleSnapshot();
    puts("PASS 6 VM probes");
    return 0;
}
