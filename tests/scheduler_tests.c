#if !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include "mnscheduler/VM.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <time.h>
#include <unistd.h>

#define ARRAY_LEN(xs) ((int)(sizeof(xs) / sizeof((xs)[0])))

static int testsRun;
static int testsFailed;
static const char* currentTest;

#define CHECK(condition) do { \
    if (!(condition)) { \
        printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition); \
        testsFailed++; \
    } \
} while (0)

#define CHECK_EQ_INT(actual, expected) do { \
    int actualValue = (actual); \
    int expectedValue = (expected); \
    if (actualValue != expectedValue) { \
        printf("FAIL %s:%d: %s == %d, expected %d\n", \
            __FILE__, __LINE__, #actual, actualValue, expectedValue); \
        testsFailed++; \
    } \
} while (0)

#define RUN_TEST(fn) do { \
    currentTest = #fn; \
    testsRun++; \
    printf("RUN  %s\n", currentTest); \
    fn(); \
} while (0)

static void noopThread(void* arg){
    (void)arg;
}

static int setNonBlocking(int fd){
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) {
        return -1;
    }
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int makePipe(int fds[2]){
    if (pipe(fds) != 0) {
        return -1;
    }

    if (setNonBlocking(fds[0]) != 0 || setNonBlocking(fds[1]) != 0) {
        close(fds[0]);
        close(fds[1]);
        return -1;
    }

    return 0;
}

static void sleepOneMillisecond(void){
    struct timespec delay;

    delay.tv_sec = 0;
    delay.tv_nsec = 1000000L;
    nanosleep(&delay, NULL);
}

static bool waitForFlag(atomic_bool* flag){
    for (int i = 0; i < 1000 && !atomic_load(flag); i++) {
        sleepOneMillisecond();
    }
    return atomic_load(flag);
}

static int countFreeFdWaiters(const struct VM* vm){
    int count = 0;
    int index = vm->freeFdWaiterHead;

    while (index != -1) {
        if (index < 0 || index >= vm->fdWaiterCapacity || count == vm->fdWaiterCapacity) {
            return -1;
        }

        count++;
        index = vm->fdWaiters[index].nextFree;
    }

    return count;
}

static int activeFdWaiterCount(const struct VM* vm){
    int count = 0;

    for (int i = 0; i < vm->fdWaiterCapacity; i++) {
        if (vm->fdWaiters[i].active) {
            count++;
        }
    }

    return count;
}

static struct GreenThread* pollReadyThread(struct VM* vm){
    struct GreenThread* gt = NULL;

    for (int i = 0; i < 20 && gt == NULL; i++) {
        vm_process_events(vm);
        gt = dequeueGlobalRunQueue(&vm->globalQueue);
        if (gt == NULL) {
            sleepOneMillisecond();
        }
    }

    return gt;
}

static void test_vm_init_sets_up_fd_waiter_free_list(void){
    struct VM vm;

    CHECK_EQ_INT(vm_init(NULL, 1), -1);
    CHECK_EQ_INT(vm_init(&vm, 0), -1);
    CHECK_EQ_INT(vm_init(&vm, MAX_WORKERS + 1), -1);

    CHECK_EQ_INT(vm_init(&vm, 1), 0);
    CHECK(vm.epollFd >= 0);
    CHECK_EQ_INT(vm.fdWatchCapacity, 0);
    CHECK(vm.fdWatches == NULL);
    CHECK_EQ_INT(countFreeFdWaiters(&vm), MAX_EVENT_WAITERS);
    CHECK_EQ_INT(activeFdWaiterCount(&vm), 0);
    vm_destroy(&vm);
}

static void test_register_readable_rejects_duplicate_and_wakes_once(void){
    struct VM vm;
    int fds[2] = { -1, -1 };
    struct GreenThread* waiter = NULL;
    struct GreenThread* duplicate = NULL;
    struct GreenThread* ready = NULL;

    CHECK_EQ_INT(vm_init(&vm, 1), 0);
    CHECK_EQ_INT(makePipe(fds), 0);
    waiter = gt_create(1, noopThread, NULL);
    duplicate = gt_create(2, noopThread, NULL);
    CHECK(waiter != NULL);
    CHECK(duplicate != NULL);

    CHECK_EQ_INT(vm_register_readable(&vm, waiter, fds[0]), 0);
    CHECK(fds[0] < vm.fdWatchCapacity);
    CHECK(vm.fdWatches[fds[0]].waiterIndex >= 0);
    CHECK_EQ_INT(activeFdWaiterCount(&vm), 1);
    CHECK_EQ_INT(countFreeFdWaiters(&vm), MAX_EVENT_WAITERS - 1);

    errno = 0;
    CHECK_EQ_INT(vm_register_readable(&vm, duplicate, fds[0]), -1);
    CHECK_EQ_INT(errno, EBUSY);
    CHECK_EQ_INT(duplicate->state, READY);
    CHECK_EQ_INT(activeFdWaiterCount(&vm), 1);

    CHECK(worker_find_runnable_thread(&vm.workers[0]) == NULL);
    CHECK_EQ_INT((int)write(fds[1], "x", 1), 1);
    ready = worker_find_runnable_thread(&vm.workers[0]);
    CHECK(ready == waiter);
    CHECK_EQ_INT(waiter->state, READY);
    CHECK_EQ_INT(vm.fdWatches[fds[0]].waiterIndex, -1);
    CHECK_EQ_INT(activeFdWaiterCount(&vm), 0);
    CHECK_EQ_INT(countFreeFdWaiters(&vm), MAX_EVENT_WAITERS);

    if (ready != NULL) {
        gt_destroy(ready);
        waiter = NULL;
    }
    vm_destroy(&vm);
    gt_destroy(waiter);
    gt_destroy(duplicate);
    close(fds[0]);
    close(fds[1]);
}

static void test_register_sleep_uses_fd_waiters_and_wakes_once(void){
    struct VM vm;
    struct GreenThread* waiter = NULL;
    struct GreenThread* ready = NULL;

    CHECK_EQ_INT(vm_init(&vm, 1), 0);
    waiter = gt_create(4, noopThread, NULL);
    CHECK(waiter != NULL);

    CHECK_EQ_INT(vm_register_sleep(&vm, waiter, 2), 0);
    CHECK_EQ_INT(waiter->state, WAITING);
    CHECK_EQ_INT(activeFdWaiterCount(&vm), 1);
    CHECK_EQ_INT(countFreeFdWaiters(&vm), MAX_EVENT_WAITERS - 1);

    ready = pollReadyThread(&vm);
    CHECK(ready == waiter);
    CHECK_EQ_INT(waiter->state, READY);
    CHECK_EQ_INT(activeFdWaiterCount(&vm), 0);
    CHECK_EQ_INT(countFreeFdWaiters(&vm), MAX_EVENT_WAITERS);

    vm_process_events(&vm);
    CHECK(dequeueGlobalRunQueue(&vm.globalQueue) == NULL);

    gt_destroy(ready);
    vm_destroy(&vm);
}

static void test_register_sleep_accepts_zero_and_negative_delay(void){
    struct VM vm;
    struct GreenThread* zeroWaiter = NULL;
    struct GreenThread* negativeWaiter = NULL;
    struct GreenThread* ready = NULL;

    CHECK_EQ_INT(vm_init(&vm, 1), 0);
    zeroWaiter = gt_create(5, noopThread, NULL);
    negativeWaiter = gt_create(6, noopThread, NULL);
    CHECK(zeroWaiter != NULL);
    CHECK(negativeWaiter != NULL);

    CHECK_EQ_INT(vm_register_sleep(&vm, zeroWaiter, 0), 0);
    ready = pollReadyThread(&vm);
    CHECK(ready == zeroWaiter);
    gt_destroy(ready);

    CHECK_EQ_INT(vm_register_sleep(&vm, negativeWaiter, -1), 0);
    ready = pollReadyThread(&vm);
    CHECK(ready == negativeWaiter);
    gt_destroy(ready);

    vm_destroy(&vm);
}

static void test_fd_waiter_table_grows_for_large_fd(void){
    struct VM vm;
    int fds[2] = { -1, -1 };
    int highFd = -1;
    struct GreenThread* waiter = NULL;

    CHECK_EQ_INT(vm_init(&vm, 1), 0);
    CHECK_EQ_INT(makePipe(fds), 0);
    highFd = fcntl(fds[0], F_DUPFD_CLOEXEC, 300);
    CHECK(highFd >= 300);

    waiter = gt_create(3, noopThread, NULL);
    CHECK(waiter != NULL);
    CHECK_EQ_INT(vm_register_readable(&vm, waiter, highFd), 0);
    CHECK(highFd < vm.fdWatchCapacity);
    CHECK(vm.fdWatches[highFd].waiterIndex >= 0);
    CHECK(vm.fdWaiters[vm.fdWatches[highFd].waiterIndex].fd == highFd);

    vm_destroy(&vm);
    gt_destroy(waiter);
    close(highFd);
    close(fds[0]);
    close(fds[1]);
}

static void test_fd_waiter_capacity_and_slot_reuse(void){
    struct VM vm;
    int readFds[MAX_EVENT_WAITERS];
    int writeFds[MAX_EVENT_WAITERS];
    struct GreenThread* waiters[MAX_EVENT_WAITERS];
    int extraFds[2] = { -1, -1 };
    struct GreenThread* extraWaiter = NULL;
    struct GreenThread* ready = NULL;

    for (int i = 0; i < MAX_EVENT_WAITERS; i++) {
        readFds[i] = -1;
        writeFds[i] = -1;
        waiters[i] = NULL;
    }

    CHECK_EQ_INT(vm_init(&vm, 1), 0);

    for (int i = 0; i < MAX_EVENT_WAITERS; i++) {
        int fds[2] = { -1, -1 };
        CHECK_EQ_INT(makePipe(fds), 0);
        readFds[i] = fds[0];
        writeFds[i] = fds[1];

        waiters[i] = gt_create(1000 + i, noopThread, NULL);
        CHECK(waiters[i] != NULL);
        CHECK_EQ_INT(vm_register_readable(&vm, waiters[i], readFds[i]), 0);
    }

    CHECK_EQ_INT(activeFdWaiterCount(&vm), MAX_EVENT_WAITERS);
    CHECK_EQ_INT(countFreeFdWaiters(&vm), 0);

    CHECK_EQ_INT(makePipe(extraFds), 0);
    extraWaiter = gt_create(5000, noopThread, NULL);
    CHECK(extraWaiter != NULL);
    errno = 0;
    CHECK_EQ_INT(vm_register_readable(&vm, extraWaiter, extraFds[0]), -1);
    CHECK_EQ_INT(errno, ENOSPC);

    CHECK_EQ_INT((int)write(writeFds[0], "r", 1), 1);
    ready = pollReadyThread(&vm);
    CHECK(ready == waiters[0]);
    if (ready != NULL) {
        gt_destroy(ready);
        waiters[0] = NULL;
    }

    CHECK_EQ_INT(activeFdWaiterCount(&vm), MAX_EVENT_WAITERS - 1);
    CHECK_EQ_INT(countFreeFdWaiters(&vm), 1);
    CHECK_EQ_INT(vm_register_readable(&vm, extraWaiter, extraFds[0]), 0);
    CHECK_EQ_INT(activeFdWaiterCount(&vm), MAX_EVENT_WAITERS);
    CHECK_EQ_INT(countFreeFdWaiters(&vm), 0);
    vm_destroy(&vm);

    for (int i = 0; i < MAX_EVENT_WAITERS; i++) {
        gt_destroy(waiters[i]);
        if (readFds[i] != -1) {
            close(readFds[i]);
        }
        if (writeFds[i] != -1) {
            close(writeFds[i]);
        }
    }
    gt_destroy(extraWaiter);
    close(extraFds[0]);
    close(extraFds[1]);
}

static void test_sleep_waiters_can_grow_past_the_readable_limit(void){
    struct VM vm;
    int result = vm_init(&vm, 1);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }

    struct GreenThread* sleepers[MAX_EVENT_WAITERS + 1] = {0};
    for (int i = 0; i < ARRAY_LEN(sleepers); i++) {
        sleepers[i] = gt_create(i + 1, noopThread, NULL);
        CHECK(sleepers[i] != NULL);
        if (sleepers[i] != NULL) {
            CHECK_EQ_INT(vm_register_sleep(&vm, sleepers[i], 1000), 0);
        }
    }
    CHECK_EQ_INT(activeFdWaiterCount(&vm), ARRAY_LEN(sleepers));
    vm_destroy(&vm);
    for (int i = 0; i < ARRAY_LEN(sleepers); i++) {
        gt_destroy(sleepers[i]);
    }
}

struct EarlyWakeTask {
    int readFd;
    int completedWaits;
};

static int registerAndPollReadable(struct VM* vm, struct GreenThread* gt, void* arg){
    struct EarlyWakeTask* task = arg;
    if (vm_register_readable(vm, gt, task->readFd) != 0) {
        return -1;
    }

    vm_process_events(vm);
    CHECK_EQ_INT(activeFdWaiterCount(vm), 0);
    CHECK(isGlobalRunQueueEmpty(&vm->globalQueue));
    return 0;
}

static void waitOnReadyPipe(void* arg){
    struct EarlyWakeTask* task = arg;
    for (int i = 0; i < 2; i++) {
        if (gt_yield_and_wait(registerAndPollReadable, task) == 0) {
            task->completedWaits++;
        }
    }
}

static void checkDirectRunnerCompletesPark(struct VM* vm, int readFd){
    struct EarlyWakeTask task = { .readFd = readFd };
    struct GreenThread* gt = gt_create(1, waitOnReadyPipe, &task);
    CHECK(gt != NULL);
    if (gt == NULL) {
        return;
    }

    struct Worker* worker = &vm->workers[0];
    for (int i = 0; i < 2; i++) {
        gt_run_on_worker(worker, gt);
        struct GreenThread* ready = worker_find_runnable_thread(worker);
        CHECK(ready == gt);
        if (ready != gt) {
            gt_destroy(gt);
            return;
        }
    }
    gt_run_on_worker(worker, gt);
    CHECK_EQ_INT(task.completedWaits, 2);
    CHECK_EQ_INT(gt->state, DONE);
    CHECK(worker_get_current() == NULL);
    gt_destroy(gt);
}

static void test_readiness_before_park_is_deferred_until_context_is_saved(void){
    struct VM vm;
    int fds[2];
    int result = makePipe(fds);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }

    result = vm_init(&vm, 1);
    CHECK_EQ_INT(result, 0);
    if (result == 0) {
        // Leave the byte in the pipe so readiness arrives before both parks.
        ssize_t bytesWritten = write(fds[1], "x", 1);
        CHECK_EQ_INT(bytesWritten, 1);
        if (bytesWritten == 1) {
            struct EarlyWakeTask task = { .readFd = fds[0] };
            CHECK(vm_spawn(&vm, waitOnReadyPipe, &task) > 0);
            CHECK_EQ_INT(vm_run(&vm), 0);
            CHECK_EQ_INT(task.completedWaits, 2);
            CHECK(isGlobalRunQueueEmpty(&vm.globalQueue));
            checkDirectRunnerCompletesPark(&vm, fds[0]);
        }
        vm_destroy(&vm);
    }
    close(fds[0]);
    close(fds[1]);
}

static void waitForLateReadiness(void* arg){
    struct EarlyWakeTask* task = arg;
    if (gt_wait_readable(task->readFd) == 0) {
        task->completedWaits++;
    }
}

static void test_saved_context_stays_parked_until_readiness(void){
    struct VM vm;
    int fds[2];
    int result = makePipe(fds);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }

    result = vm_init(&vm, 1);
    CHECK_EQ_INT(result, 0);
    if (result == 0) {
        struct EarlyWakeTask task = {.readFd = fds[0]};
        struct GreenThread* gt = gt_create(1, waitForLateReadiness, &task);
        CHECK(gt != NULL);
        if (gt != NULL) {
            struct Worker* worker = &vm.workers[0];
            gt_run_on_worker(worker, gt);
            CHECK_EQ_INT(gt->state, WAITING);
            CHECK(atomic_load(&gt->parkHandoff));
            CHECK_EQ_INT(atomic_load(&vm.eventWaiterCount), 1);
            CHECK(worker_find_runnable_thread(worker) == NULL);
            CHECK_EQ_INT(write(fds[1], "x", 1), 1);
            struct GreenThread* ready = worker_find_runnable_thread(worker);
            CHECK(ready == gt);
            if (ready == gt) {
                gt_run_on_worker(worker, ready);
                CHECK_EQ_INT(task.completedWaits, 1);
                CHECK_EQ_INT(gt->state, DONE);
            }
            CHECK_EQ_INT(atomic_load(&vm.eventWaiterCount), 0);
            CHECK(worker_find_runnable_thread(worker) == NULL);
        }
        vm_destroy(&vm);
        gt_destroy(gt);
    }
    close(fds[0]);
    close(fds[1]);
}

enum { EXTRA_READY_TASKS = 88 };

struct ReadyQueueLoad {
    int readFd;
    int completedWaits;
    int completedYield;
};

static void waitDuringQueueLoad(void* arg){
    struct ReadyQueueLoad* load = arg;
    int result = gt_wait_readable(load->readFd);
    CHECK_EQ_INT(result, 0);
    if (result == 0) {
        load->completedWaits++;
    }
}

static void yieldWithFullLocalQueue(void* arg){
    struct ReadyQueueLoad* load = arg;
    for (int i = 0; i < MAX_QUEUE_SIZE; i++) {
        CHECK(gt_spawn(noopThread, NULL) > 0);
    }
    gt_yield();
    load->completedYield++;
}

static void spawnMoreReadyWaiters(void* arg){
    CHECK(gt_spawn(yieldWithFullLocalQueue, arg) > 0);
    for (int i = 0; i < EXTRA_READY_TASKS + 1; i++) {
        CHECK(gt_spawn(waitDuringQueueLoad, arg) > 0);
    }
}

static void spawnReadyWaiters(void* arg){
    // The owner runs this continuation after the first batch has parked.
    CHECK(gt_spawn(spawnMoreReadyWaiters, arg) > 0);
    for (int i = 0; i < MAX_QUEUE_SIZE - 1; i++) {
        CHECK(gt_spawn(waitDuringQueueLoad, arg) > 0);
    }
}

static void test_wake_and_yield_survive_a_full_local_queue(void){
    int fds[2];
    int result = makePipe(fds);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }

    struct VM vm;
    result = vm_init(&vm, 1);
    CHECK_EQ_INT(result, 0);
    if (result == 0) {
        ssize_t bytesWritten = write(fds[1], "x", 1);
        CHECK_EQ_INT(bytesWritten, 1);
        if (bytesWritten == 1) {
            struct ReadyQueueLoad load = { .readFd = fds[0] };
            CHECK(vm_spawn(&vm, spawnReadyWaiters, &load) > 0);
            CHECK_EQ_INT(vm_run(&vm), 0);
            CHECK_EQ_INT(load.completedWaits, MAX_QUEUE_SIZE + EXTRA_READY_TASKS);
            CHECK_EQ_INT(load.completedYield, 1);
        }
        vm_destroy(&vm);
    }
    close(fds[0]);
    close(fds[1]);
}

struct GlobalWakeTest {
    int readFd;
    bool woke;
    int yields;
};

static void wakeIntoGlobalQueue(void* arg){
    struct GlobalWakeTest* test = arg;
    int result = gt_wait_readable(test->readFd);
    CHECK_EQ_INT(result, 0);
    test->woke = result == 0;
}

static void keepLocalQueueBusy(void* arg){
    struct GlobalWakeTest* test = arg;
    while (!test->woke && test->yields < 61) {
        test->yields++;
        gt_yield();
    }
    CHECK(test->woke);
}

static void test_global_wakeup_runs_while_local_queue_stays_busy(void){
    struct VM vm;
    int fds[2];
    int result = makePipe(fds);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }

    result = vm_init(&vm, 1);
    CHECK_EQ_INT(result, 0);
    if (result == 0) {
        ssize_t bytesWritten = write(fds[1], "x", 1);
        CHECK_EQ_INT(bytesWritten, 1);
        if (bytesWritten == 1) {
            struct GlobalWakeTest test = { .readFd = fds[0] };
            // The local LIFO deque dispatches the waiter first.
            CHECK(vm_spawn(&vm, keepLocalQueueBusy, &test) > 0);
            CHECK(vm_spawn(&vm, wakeIntoGlobalQueue, &test) > 0);
            CHECK_EQ_INT(vm_run(&vm), 0);
            CHECK(test.yields > 0);
        }
        vm_destroy(&vm);
    }
    close(fds[0]);
    close(fds[1]);
}

static void test_global_fifo_advances_every_61_searches(void){
    struct VM vm;
    int result = vm_init(&vm, 1);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }

    struct Worker* worker = &vm.workers[0];
    struct GreenThread local = {0};
    struct GreenThread shared[2] = {0};
    CHECK_EQ_INT(vm_enqueue_ready_thread(&vm, &shared[0]), 0);
    CHECK_EQ_INT(vm_enqueue_ready_thread(&vm, &shared[1]), 0);
    atomic_store(&local.queued, 1);
    CHECK_EQ_INT(worker_enqueue(worker, &local), 0);
    for (int search = 1; search <= 122; search++) {
        struct GreenThread* claimed = worker_find_runnable_thread(worker);
        if (search % 61 == 0) {
            CHECK(claimed == &shared[search / 61 - 1]);
        } else {
            CHECK(claimed == &local);
        }
        if (claimed == &local) {
            atomic_store(&local.queued, 1);
            CHECK_EQ_INT(worker_enqueue(worker, &local), 0);
        }
    }
    CHECK(isGlobalRunQueueEmpty(&vm.globalQueue));
    vm_destroy(&vm);
}

static void markChildRan(void* arg){
    *(bool*)arg = true;
}

static void yieldUntilChildRuns(void* arg){
    bool* ran = arg;
    CHECK(gt_spawn(markChildRan, ran) > 0);
    for (int i = 0; i < 61 && !*ran; i++) {
        gt_yield();
    }
    CHECK(*ran);
}

static void test_local_child_runs_while_parent_yields(void){
    struct VM vm;
    int result = vm_init(&vm, 1);
    CHECK_EQ_INT(result, 0);
    if (result == 0) {
        bool childRan = false;
        CHECK(vm_spawn(&vm, yieldUntilChildRuns, &childRan) > 0);
        CHECK_EQ_INT(vm_run(&vm), 0);
        CHECK(childRan);
        vm_destroy(&vm);
    }
}

static void countLocalSpawn(void* arg){
    (*(int*)arg)++;
}

static void fillLocalQueue(void* arg){
    int* completed = arg;
    struct VM* vm = gt_current_worker()->vm;
    for (int i = 0; i < MAX_QUEUE_SIZE; i++) {
        CHECK(gt_spawn(countLocalSpawn, completed) > 0);
    }
    CHECK_EQ_INT(atomic_load(&vm->activeThreadCount), MAX_QUEUE_SIZE + 1);
    CHECK_EQ_INT(gt_spawn(countLocalSpawn, completed), -1);
    CHECK_EQ_INT(errno, EAGAIN);
    CHECK_EQ_INT(atomic_load(&vm->activeThreadCount), MAX_QUEUE_SIZE + 1);
    CHECK_EQ_INT(runQueueSize(vm->workers[0].run_queue), MAX_QUEUE_SIZE);
    CHECK(isGlobalRunQueueEmpty(&vm->globalQueue));
}

static void test_full_local_spawn_rolls_back_admission(void){
    struct VM vm;
    int result = vm_init(&vm, 1);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }

    int completed = 0;
    CHECK(vm_spawn(&vm, fillLocalQueue, &completed) > 0);
    CHECK_EQ_INT(vm_run(&vm), 0);
    CHECK_EQ_INT(completed, MAX_QUEUE_SIZE);
    CHECK_EQ_INT(atomic_load(&vm.activeThreadCount), 0);
    vm_destroy(&vm);
}

struct ExternalSpawnTest {
    struct VM* vm;
    atomic_bool running;
    atomic_bool release;
    atomic_bool finished;
    int runResult;
    int completed;
};

static void holdWorkerForExternalSpawn(void* arg){
    struct ExternalSpawnTest* test = arg;
    atomic_store_explicit(&test->running, true, memory_order_release);
    while (!atomic_load_explicit(&test->release, memory_order_acquire)) {
        sched_yield();
    }
}

static void countExternalSpawn(void* arg){
    struct ExternalSpawnTest* test = arg;
    test->completed++;
}

static void* runExternalSpawnVM(void* arg){
    struct ExternalSpawnTest* test = arg;
    test->runResult = vm_run(test->vm);
    atomic_store_explicit(&test->finished, true, memory_order_release);
    return NULL;
}

static void test_spawn_from_outside_running_vm_uses_shared_queue(void){
    struct VM vm;
    int result = vm_init(&vm, 1);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }

    struct ExternalSpawnTest test = {.vm = &vm};
    atomic_init(&test.running, false);
    atomic_init(&test.release, false);
    atomic_init(&test.finished, false);
    int id = vm_spawn(&vm, holdWorkerForExternalSpawn, &test);
    CHECK(id > 0);
    pthread_t runner;
    result = id > 0 ? pthread_create(&runner, NULL, runExternalSpawnVM, &test) : -1;
    CHECK_EQ_INT(result, 0);
    if (result == 0) {
        while (!atomic_load_explicit(&test.running, memory_order_acquire) &&
               !atomic_load_explicit(&test.finished, memory_order_acquire)) {
            sched_yield();
        }
        if (atomic_load_explicit(&test.running, memory_order_acquire)) {
            for (int i = 0; i <= MAX_QUEUE_SIZE; i++) {
                CHECK(vm_spawn(&vm, countExternalSpawn, &test) > 0);
            }
            CHECK(isRunQueueEmpty(vm.workers[0].run_queue));
            CHECK(!isGlobalRunQueueEmpty(&vm.globalQueue));
        }
        atomic_store_explicit(&test.release, true, memory_order_release);
        CHECK_EQ_INT(pthread_join(runner, NULL), 0);
        CHECK_EQ_INT(test.runResult, 0);
        CHECK_EQ_INT(test.completed, MAX_QUEUE_SIZE + 1);
        CHECK_EQ_INT(atomic_load(&vm.activeThreadCount), 0);
    }
    vm_destroy(&vm);
}

struct IdleSpawnTest {
    struct VM* vm;
    struct GreenThread* parked;
    int waitResult;
};

static void parkUntilExternalSpawn(void* arg){
    struct IdleSpawnTest* test = arg;
    test->parked = worker_get_current_thread(gt_current_worker());
    // No FD or timer can wake the idle poller before the external submission.
    test->waitResult = gt_yield_and_wait(NULL, NULL);
}

static void resumeAfterExternalSpawn(void* arg){
    struct IdleSpawnTest* test = arg;
    vm_complete_park(test->vm, test->parked);
}

static void test_external_spawn_wakes_blocking_worker(void){
    struct VM vm;
    int result = vm_init(&vm, 1);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }

    struct IdleSpawnTest idle = {.vm = &vm, .waitResult = -1};
    struct ExternalSpawnTest run = {.vm = &vm};
    atomic_init(&run.finished, false);
    int id = vm_spawn(&vm, parkUntilExternalSpawn, &idle);
    CHECK(id > 0);
    pthread_t runner;
    result = id > 0 ? pthread_create(&runner, NULL, runExternalSpawnVM, &run) : -1;
    CHECK_EQ_INT(result, 0);
    if (result == 0) {
        CHECK(waitForFlag(&vm.blockingPoller));
        if (vm_spawn(&vm, resumeAfterExternalSpawn, &idle) < 0) {
            abort();
        }
        bool finished = waitForFlag(&run.finished);
        CHECK(finished);
        if (!finished) {
            // Rescue the blocked worker so a missing notification fails the test.
            CHECK_EQ_INT(eventfd_write(vm.wakeFd, 1), 0);
        }
        CHECK_EQ_INT(pthread_join(runner, NULL), 0);
        CHECK_EQ_INT(run.runResult, 0);
        CHECK_EQ_INT(idle.waitResult, 0);
    }
    vm_destroy(&vm);
}

struct LocalWakeTest {
    atomic_bool childRan;
    bool sawPoller;
    bool ranWhileParentActive;
    int childId;
};

static void markIdlePeerRanChild(void* arg){
    struct LocalWakeTest* test = arg;
    atomic_store(&test->childRan, true);
}

static void spawnWhilePeerIsBlocked(void* arg){
    struct LocalWakeTest* test = arg;
    struct VM* vm = gt_current_worker()->vm;
    test->sawPoller = waitForFlag(&vm->blockingPoller);
    test->childId = gt_spawn(markIdlePeerRanChild, test);
    test->ranWhileParentActive = waitForFlag(&test->childRan);
}

static void test_local_spawn_wakes_idle_thief(void){
    struct VM vm;
    int result = vm_init(&vm, 2);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }
    for (int i = 0; i < 3; i++) {
        struct LocalWakeTest test = {0};
        atomic_init(&test.childRan, false);
        CHECK(vm_spawn(&vm, spawnWhilePeerIsBlocked, &test) > 0);
        CHECK_EQ_INT(vm_run(&vm), 0);
        CHECK(test.sawPoller);
        CHECK(test.childId > 0);
        CHECK(test.ranWhileParentActive);
    }
    vm_destroy(&vm);
}

struct ReplaceFdTest {
    int readFd;
    int replacement;
    bool managedClose;
    int oldError;
    int replacementResult;
};

static void waitOnOldFd(void* arg){
    struct ReplaceFdTest* test = arg;
    if (gt_wait_readable(test->readFd) == -1) {
        test->oldError = errno;
    }
}

static void closeAndReplaceFd(void* arg){
    struct ReplaceFdTest* test = arg;
    if (test->managedClose) {
        CHECK_EQ_INT(gt_close(test->readFd), 0);
    }
    if (test->replacement >= 0) {
        CHECK_EQ_INT(dup2(test->replacement, test->readFd), test->readFd);
        test->replacementResult = gt_wait_readable(test->readFd);
    } else {
        CHECK_EQ_INT(close(test->readFd), 0);
    }
}

static void test_close_and_fd_reuse_cancel_the_old_waiter(void){
    int original[2];
    int replacement[2];
    int result = makePipe(original);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }
    result = makePipe(replacement);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        close(original[0]);
        close(original[1]);
        return;
    }
    CHECK_EQ_INT(write(replacement[1], "x", 1), 1);

    for (int i = 0; i < 3; i++) {
        struct VM vm;
        result = vm_init(&vm, 1);
        CHECK_EQ_INT(result, 0);
        if (result != 0) {
            break;
        }
        // Keep the original open file description alive through each run.
        int watched = dup(original[0]);
        CHECK(watched >= 0);
        if (watched < 0) {
            vm_destroy(&vm);
            break;
        }
        struct ReplaceFdTest test = {
            .readFd = watched,
            .replacement = i == 2 ? -1 : replacement[0],
            .managedClose = i == 0,
            .replacementResult = -1,
        };
        CHECK(vm_spawn(&vm, closeAndReplaceFd, &test) > 0);
        CHECK(vm_spawn(&vm, waitOnOldFd, &test) > 0);
        CHECK_EQ_INT(vm_run(&vm), 0);
        CHECK_EQ_INT(test.oldError, EBADF);
        if (test.replacement >= 0) {
            CHECK_EQ_INT(test.replacementResult, 0);
            close(watched);
        }
        vm_destroy(&vm);
    }
    close(original[0]);
    close(original[1]);
    close(replacement[0]);
    close(replacement[1]);
}

static void test_blocking_poller_detects_raw_closed_fd(void){
    struct VM vm;
    int result = vm_init(&vm, 1);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }
    int fds[2];
    result = makePipe(fds);
    CHECK_EQ_INT(result, 0);
    if (result == 0) {
        struct ReplaceFdTest reader = {.readFd = fds[0], .replacement = -1};
        struct ExternalSpawnTest run = {.vm = &vm};
        atomic_init(&run.finished, false);
        int id = vm_spawn(&vm, waitOnOldFd, &reader);
        CHECK(id > 0);
        pthread_t runner;
        result = id > 0 ? pthread_create(&runner, NULL, runExternalSpawnVM, &run) : -1;
        CHECK_EQ_INT(result, 0);
        if (result == 0) {
            CHECK(waitForFlag(&vm.blockingPoller));
        }
        CHECK_EQ_INT(close(fds[0]), 0);
        if (result == 0) {
            bool finished = waitForFlag(&run.finished);
            CHECK(finished);
            if (!finished) {
                vm_close_fd(&vm, fds[0]);
            }
            CHECK_EQ_INT(pthread_join(runner, NULL), 0);
            CHECK_EQ_INT(run.runResult, 0);
            CHECK_EQ_INT(reader.oldError, EBADF);
        }
        close(fds[1]);
    }
    vm_destroy(&vm);
}

struct IntegrationState {
    int readFd;
    int writeFd;
    char readBuffer[64];
    ssize_t readBytes;
    atomic_int readerStarted;
    atomic_int readerDone;
    atomic_int writerDone;
    atomic_int sleeperDone;
    atomic_int spawnDone;
    atomic_int childSteps;
};

static void integrationChild(void* arg){
    struct IntegrationState* state = arg;
    atomic_fetch_add(&state->childSteps, 1);
    gt_yield();
    atomic_fetch_add(&state->childSteps, 1);
}

static void integrationSpawner(void* arg){
    struct IntegrationState* state = arg;
    if (gt_spawn(integrationChild, state) > 0) {
        atomic_fetch_add(&state->spawnDone, 1);
    }
    gt_sleep_ms(1);
}

static void integrationSleeper(void* arg){
    struct IntegrationState* state = arg;
    gt_sleep_ms(1);
    atomic_fetch_add(&state->sleeperDone, 1);
}

static void integrationWriter(void* arg){
    struct IntegrationState* state = arg;
    const char* message = "epoll works";

    gt_sleep_ms(5);
    if (write(state->writeFd, message, strlen(message)) == (ssize_t)strlen(message)) {
        atomic_fetch_add(&state->writerDone, 1);
    }
    close(state->writeFd);
    state->writeFd = -1;
}

static void integrationReader(void* arg){
    struct IntegrationState* state = arg;

    atomic_fetch_add(&state->readerStarted, 1);
    state->readBytes = gt_read(state->readFd,
        state->readBuffer,
        sizeof(state->readBuffer) - 1);
    if (state->readBytes >= 0) {
        state->readBuffer[state->readBytes] = '\0';
        atomic_fetch_add(&state->readerDone, 1);
    }
    close(state->readFd);
    state->readFd = -1;
}

static void test_vm_run_integrates_sleep_read_spawn_and_yield(void){
    struct VM vm;
    struct IntegrationState state;
    int fds[2] = { -1, -1 };

    memset(&state, 0, sizeof(state));
    state.readBytes = -1;

    CHECK_EQ_INT(makePipe(fds), 0);
    state.readFd = fds[0];
    state.writeFd = fds[1];

    CHECK_EQ_INT(vm_init(&vm, 2), 0);
    CHECK(vm_spawn(&vm, integrationReader, &state) > 0);
    CHECK(vm_spawn(&vm, integrationWriter, &state) > 0);
    CHECK(vm_spawn(&vm, integrationSleeper, &state) > 0);
    CHECK(vm_spawn(&vm, integrationSpawner, &state) > 0);
    CHECK_EQ_INT(vm_run(&vm), 0);
    vm_destroy(&vm);

    CHECK_EQ_INT(atomic_load(&state.readerStarted), 1);
    CHECK_EQ_INT(atomic_load(&state.readerDone), 1);
    CHECK_EQ_INT(atomic_load(&state.writerDone), 1);
    CHECK_EQ_INT(atomic_load(&state.sleeperDone), 1);
    CHECK_EQ_INT(atomic_load(&state.spawnDone), 1);
    CHECK_EQ_INT(atomic_load(&state.childSteps), 2);
    CHECK_EQ_INT((int)state.readBytes, (int)strlen("epoll works"));
    CHECK_EQ_INT(strcmp(state.readBuffer, "epoll works"), 0);

    if (state.readFd != -1) {
        close(state.readFd);
    }
    if (state.writeFd != -1) {
        close(state.writeFd);
    }
}

#define MANY_PIPE_WAITS 64
#define COMPARISON_TASKS 32
#define COMPARISON_SWITCHES_PER_TASK 25

struct PipeWaitJob {
    int readFd;
    int writeFd;
    char expected;
    atomic_int* sent;
    atomic_int* received;
};

static void pipeWaitWriter(void* arg){
    struct PipeWaitJob* job = arg;

    gt_sleep_ms(1 + (job->expected % 5));
    if (write(job->writeFd, &job->expected, 1) == 1) {
        atomic_fetch_add(job->sent, 1);
    }
    close(job->writeFd);
    job->writeFd = -1;
}

static void pipeWaitReader(void* arg){
    struct PipeWaitJob* job = arg;
    char value = '\0';

    if (gt_read(job->readFd, &value, 1) == 1 && value == job->expected) {
        atomic_fetch_add(job->received, 1);
    }
    close(job->readFd);
    job->readFd = -1;
}

static void test_vm_run_handles_many_simultaneous_fd_waits(void){
    struct VM vm;
    struct PipeWaitJob jobs[MANY_PIPE_WAITS];
    atomic_int sent;
    atomic_int received;

    atomic_init(&sent, 0);
    atomic_init(&received, 0);

    for (int i = 0; i < MANY_PIPE_WAITS; i++) {
        int fds[2] = { -1, -1 };
        CHECK_EQ_INT(makePipe(fds), 0);
        jobs[i].readFd = fds[0];
        jobs[i].writeFd = fds[1];
        jobs[i].expected = (char)('A' + (i % 26));
        jobs[i].sent = &sent;
        jobs[i].received = &received;
    }

    CHECK_EQ_INT(vm_init(&vm, MAX_WORKERS), 0);
    for (int i = 0; i < MANY_PIPE_WAITS; i++) {
        CHECK(vm_spawn(&vm, pipeWaitReader, &jobs[i]) > 0);
        CHECK(vm_spawn(&vm, pipeWaitWriter, &jobs[i]) > 0);
    }

    CHECK_EQ_INT(vm_run(&vm), 0);
    vm_destroy(&vm);

    CHECK_EQ_INT(atomic_load(&sent), MANY_PIPE_WAITS);
    CHECK_EQ_INT(atomic_load(&received), MANY_PIPE_WAITS);

    for (int i = 0; i < MANY_PIPE_WAITS; i++) {
        if (jobs[i].readFd != -1) {
            close(jobs[i].readFd);
        }
        if (jobs[i].writeFd != -1) {
            close(jobs[i].writeFd);
        }
    }
}

struct ComparisonWork {
    int switchesPerTask;
    atomic_int* completedSteps;
};

static void greenComparisonTask(void* arg){
    struct ComparisonWork* work = arg;

    for (int i = 0; i < work->switchesPerTask; i++) {
        atomic_fetch_add(work->completedSteps, 1);
        gt_yield();
    }
}

static void* pthreadComparisonTask(void* arg){
    struct ComparisonWork* work = arg;

    for (int i = 0; i < work->switchesPerTask; i++) {
        atomic_fetch_add(work->completedSteps, 1);
        sched_yield();
    }

    return NULL;
}

static void test_run_queue_supports_chase_lev_push_pop_and_steal(void){
    struct RunQueue queue;
    struct GreenThread* first = gt_create(1, noopThread, NULL);
    struct GreenThread* second = gt_create(2, noopThread, NULL);
    struct GreenThread* third = gt_create(3, noopThread, NULL);
    struct GreenThread* popped = NULL;
    struct GreenThread* stolen = NULL;

    CHECK(first != NULL);
    CHECK(second != NULL);
    CHECK(third != NULL);

    initRunQueue(&queue, 256);
    CHECK_EQ_INT(enqueueRunQueue(&queue, first), 0);
    CHECK_EQ_INT(enqueueRunQueue(&queue, second), 0);
    CHECK_EQ_INT(enqueueRunQueue(&queue, third), 0);

    popped = dequeueRunQueue(&queue);
    CHECK(popped == third);

    stolen = stealRunQueue(&queue);
    CHECK(stolen == first);

    popped = dequeueRunQueue(&queue);
    CHECK(popped == second);
    CHECK(isRunQueueEmpty(&queue));

    destroyRunQueue(&queue);
    gt_destroy(first);
    gt_destroy(second);
    gt_destroy(third);
}

static void test_global_run_queue_preserves_fifo_and_limits_batch_to_local_space(void){
    struct GlobalRunQueue queue;
    struct RunQueue local;
    struct GreenThread tasks[9] = {0};

    int result = initGlobalRunQueue(&queue, 8);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }
    result = initRunQueue(&local, 1);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        destroyGlobalRunQueue(&queue);
        return;
    }

    CHECK(isGlobalRunQueueEmpty(&queue));
    for (int i = 0; i < 8; i++) {
        CHECK_EQ_INT(enqueueGlobalRunQueue(&queue, &tasks[i]), 0);
    }
    CHECK_EQ_INT(enqueueGlobalRunQueue(&queue, &tasks[8]), -1);
    CHECK_EQ_INT(errno, EAGAIN);
    CHECK_EQ_INT(queue.count, 8);
    CHECK(dequeueGlobalRunQueue(&queue) == &tasks[0]);
    // Reuse the slot at the beginning of the fixed ring.
    CHECK_EQ_INT(enqueueGlobalRunQueue(&queue, &tasks[8]), 0);
    CHECK(stealHalfGlobalRunQueue(&queue, &local) == &tasks[1]);
    CHECK_EQ_INT(queue.count, 6);
    // A full destination still allows the first entry to be returned.
    CHECK(stealHalfGlobalRunQueue(&queue, &local) == &tasks[3]);
    CHECK(dequeueRunQueue(&local) == &tasks[2]);
    for (int i = 4; i < ARRAY_LEN(tasks); i++) {
        CHECK(stealGlobalRunQueue(&queue) == &tasks[i]);
    }
    CHECK(isGlobalRunQueueEmpty(&queue));
    CHECK_EQ_INT(queue.count, 0);
    CHECK_EQ_INT(atomic_load(&queue.reserved), 0);
    CHECK(stealHalfGlobalRunQueue(&queue, &local) == NULL);
    CHECK(dequeueGlobalRunQueue(&queue) == NULL);

    CHECK_EQ_INT(enqueueGlobalRunQueue(&queue, &tasks[0]), 0);
    CHECK(dequeueGlobalRunQueue(&queue) == &tasks[0]);
    CHECK(isGlobalRunQueueEmpty(&queue));

    destroyRunQueue(&local);
    destroyGlobalRunQueue(&queue);
}

static void test_run_queue_preserves_entries_across_index_rollover(void){
    struct RunQueue queue;
    struct GreenThread tasks[3] = {0};
    int result = initRunQueue(&queue, 2);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }

    atomic_store(&queue.top.value, SIZE_MAX);
    atomic_store(&queue.bottom.value, SIZE_MAX);
    CHECK(dequeueRunQueue(&queue) == NULL);
    CHECK_EQ_INT(enqueueRunQueue(&queue, &tasks[0]), 0);
    CHECK_EQ_INT(enqueueRunQueue(&queue, &tasks[1]), 0);
    CHECK_EQ_INT(enqueueRunQueue(&queue, &tasks[2]), -1);
    CHECK(!isRunQueueEmpty(&queue));
    CHECK(dequeueRunQueue(&queue) == &tasks[1]);
    CHECK(stealRunQueue(&queue) == &tasks[0]);
    CHECK(isRunQueueEmpty(&queue));
    CHECK(dequeueRunQueue(&queue) == NULL);
    CHECK_EQ_INT(enqueueRunQueue(&queue, &tasks[2]), 0);
    CHECK(dequeueRunQueue(&queue) == &tasks[2]);
    CHECK(stealRunQueue(&queue) == NULL);
    destroyRunQueue(&queue);
}

static void test_idle_worker_steals_oldest_half(void){
    struct VM vm;
    int result = vm_init(&vm, 2);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }

    struct GreenThread tasks[5] = {0};
    struct Worker* victim = &vm.workers[0];
    struct Worker* thief = &vm.workers[1];
    for (int i = 0; i < ARRAY_LEN(tasks); i++) {
        atomic_init(&tasks[i].queued, 1);
        CHECK_EQ_INT(worker_enqueue(victim, &tasks[i]), 0);
    }

    CHECK(worker_find_runnable_thread(thief) == &tasks[0]);
    CHECK_EQ_INT(atomic_load(&tasks[0].queued), 0);
    CHECK_EQ_INT(atomic_load(&tasks[1].queued), 1);
    CHECK_EQ_INT(atomic_load(&tasks[2].queued), 1);
    CHECK(worker_find_runnable_thread(thief) == &tasks[2]);
    CHECK(worker_find_runnable_thread(thief) == &tasks[1]);
    CHECK(isRunQueueEmpty(thief->run_queue));
    CHECK(stealRunQueue(victim->run_queue) == &tasks[3]);
    CHECK(stealRunQueue(victim->run_queue) == &tasks[4]);
    CHECK(isRunQueueEmpty(victim->run_queue));
    vm_destroy(&vm);
}

static void test_half_steal_respects_capacity_across_index_rollover(void){
    struct RunQueue victim;
    struct RunQueue local;
    int result = initRunQueue(&victim, 8);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        return;
    }
    result = initRunQueue(&local, 2);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        destroyRunQueue(&victim);
        return;
    }

    struct GreenThread tasks[7] = {0};
    atomic_store(&victim.top.value, SIZE_MAX - 1);
    atomic_store(&victim.bottom.value, SIZE_MAX - 1);
    atomic_store(&local.top.value, SIZE_MAX);
    atomic_store(&local.bottom.value, SIZE_MAX);
    CHECK(stealHalfRunQueue(&victim, &local) == NULL);
    for (int i = 0; i < 6; i++) {
        CHECK_EQ_INT(enqueueRunQueue(&victim, &tasks[i]), 0);
    }
    CHECK_EQ_INT(enqueueRunQueue(&local, &tasks[6]), 0);

    // Take one for dispatch and fill the only free slot with the next oldest.
    CHECK(stealHalfRunQueue(&victim, &local) == &tasks[0]);
    CHECK(dequeueRunQueue(&local) == &tasks[1]);
    CHECK(dequeueRunQueue(&local) == &tasks[6]);
    CHECK(isRunQueueEmpty(&local));
    for (int i = 2; i < 5; i++) {
        CHECK(stealRunQueue(&victim) == &tasks[i]);
    }
    CHECK(stealHalfRunQueue(&victim, &local) == &tasks[5]);
    CHECK(isRunQueueEmpty(&victim));
    CHECK(isRunQueueEmpty(&local));
    destroyRunQueue(&local);
    destroyRunQueue(&victim);
}

enum { DEQUE_TEST_TASKS = 8192, DEQUE_TEST_THIEVES = 3 };

struct DequeTest {
    struct RunQueue queue;
    atomic_bool ownerFinished;
    atomic_int visits[DEQUE_TEST_TASKS];
};

static void recordDequeTask(struct DequeTest* test, struct GreenThread* gt){
    if (gt != NULL) {
        atomic_fetch_add_explicit(&test->visits[gt->id], 1, memory_order_relaxed);
    }
}

static void* stealDequeTasks(void* arg){
    struct DequeTest* test = arg;
    struct RunQueue local;
    if (initRunQueue(&local, 4) != 0) {
        return test;
    }
    for (;;) {
        struct GreenThread* gt = dequeueRunQueue(&local);
        if (gt == NULL) {
            gt = stealHalfRunQueue(&test->queue, &local);
        }
        if (gt != NULL) {
            recordDequeTask(test, gt);
        } else if (atomic_load_explicit(&test->ownerFinished, memory_order_acquire) &&
                   isRunQueueEmpty(&test->queue)) {
            destroyRunQueue(&local);
            return NULL;
        } else {
            sched_yield();
        }
    }
}

static void test_run_queue_owner_and_thieves_claim_tasks_once(void){
    struct DequeTest test;
    pthread_t thieves[DEQUE_TEST_THIEVES];
    struct GreenThread* tasks = calloc(DEQUE_TEST_TASKS, sizeof(*tasks));
    CHECK(tasks != NULL);
    if (tasks == NULL) {
        return;
    }

    int result = initRunQueue(&test.queue, 8);
    CHECK_EQ_INT(result, 0);
    if (result != 0) {
        free(tasks);
        return;
    }
    atomic_store(&test.queue.top.value, SIZE_MAX - 3);
    atomic_store(&test.queue.bottom.value, SIZE_MAX - 3);
    atomic_init(&test.ownerFinished, false);
    for (int i = 0; i < DEQUE_TEST_TASKS; i++) {
        atomic_init(&test.visits[i], 0);
    }

    int started = 0;
    for (; started < DEQUE_TEST_THIEVES; started++) {
        result = pthread_create(&thieves[started], NULL, stealDequeTasks, &test);
        CHECK_EQ_INT(result, 0);
        if (result != 0) {
            break;
        }
    }

    for (int i = 0; i < DEQUE_TEST_TASKS; i++) {
        tasks[i].id = i;
        while (enqueueRunQueue(&test.queue, &tasks[i]) != 0) {
            recordDequeTask(&test, dequeueRunQueue(&test.queue));
        }
        if (i % 4 == 0) {
            recordDequeTask(&test, dequeueRunQueue(&test.queue));
        }
    }
    atomic_store_explicit(&test.ownerFinished, true, memory_order_release);
    for (int i = 0; i < started; i++) {
        void* failure = NULL;
        CHECK_EQ_INT(pthread_join(thieves[i], &failure), 0);
        CHECK(failure == NULL);
    }

    CHECK(isRunQueueEmpty(&test.queue));
    for (int i = 0; i < DEQUE_TEST_TASKS; i++) {
        CHECK_EQ_INT(atomic_load_explicit(&test.visits[i], memory_order_relaxed), 1);
    }
    destroyRunQueue(&test.queue);
    free(tasks);
}

static void test_green_and_pthread_workloads_do_the_same_work(void){
    struct VM vm;
    pthread_t threads[COMPARISON_TASKS];
    struct ComparisonWork greenWork;
    struct ComparisonWork pthreadWork;
    atomic_int greenSteps;
    atomic_int pthreadSteps;
    int expectedSteps = COMPARISON_TASKS * COMPARISON_SWITCHES_PER_TASK;

    atomic_init(&greenSteps, 0);
    atomic_init(&pthreadSteps, 0);

    greenWork.switchesPerTask = COMPARISON_SWITCHES_PER_TASK;
    greenWork.completedSteps = &greenSteps;
    pthreadWork.switchesPerTask = COMPARISON_SWITCHES_PER_TASK;
    pthreadWork.completedSteps = &pthreadSteps;

    CHECK_EQ_INT(vm_init(&vm, MAX_WORKERS), 0);
    for (int i = 0; i < COMPARISON_TASKS; i++) {
        CHECK(vm_spawn(&vm, greenComparisonTask, &greenWork) > 0);
    }
    CHECK_EQ_INT(vm_run(&vm), 0);
    vm_destroy(&vm);

    for (int i = 0; i < COMPARISON_TASKS; i++) {
        CHECK_EQ_INT(pthread_create(&threads[i], NULL, pthreadComparisonTask, &pthreadWork), 0);
    }
    for (int i = 0; i < COMPARISON_TASKS; i++) {
        CHECK_EQ_INT(pthread_join(threads[i], NULL), 0);
    }

    CHECK_EQ_INT(atomic_load(&greenSteps), expectedSteps);
    CHECK_EQ_INT(atomic_load(&pthreadSteps), expectedSteps);
    CHECK_EQ_INT(atomic_load(&greenSteps), atomic_load(&pthreadSteps));
}

int main(void){
    RUN_TEST(test_vm_init_sets_up_fd_waiter_free_list);
    RUN_TEST(test_register_readable_rejects_duplicate_and_wakes_once);
    RUN_TEST(test_register_sleep_uses_fd_waiters_and_wakes_once);
    RUN_TEST(test_register_sleep_accepts_zero_and_negative_delay);
    RUN_TEST(test_fd_waiter_table_grows_for_large_fd);
    RUN_TEST(test_fd_waiter_capacity_and_slot_reuse);
    RUN_TEST(test_sleep_waiters_can_grow_past_the_readable_limit);
    RUN_TEST(test_readiness_before_park_is_deferred_until_context_is_saved);
    RUN_TEST(test_saved_context_stays_parked_until_readiness);
    RUN_TEST(test_wake_and_yield_survive_a_full_local_queue);
    RUN_TEST(test_global_wakeup_runs_while_local_queue_stays_busy);
    RUN_TEST(test_global_fifo_advances_every_61_searches);
    RUN_TEST(test_local_child_runs_while_parent_yields);
    RUN_TEST(test_full_local_spawn_rolls_back_admission);
    RUN_TEST(test_spawn_from_outside_running_vm_uses_shared_queue);
    RUN_TEST(test_external_spawn_wakes_blocking_worker);
    RUN_TEST(test_local_spawn_wakes_idle_thief);
    RUN_TEST(test_close_and_fd_reuse_cancel_the_old_waiter);
    RUN_TEST(test_blocking_poller_detects_raw_closed_fd);
    RUN_TEST(test_vm_run_integrates_sleep_read_spawn_and_yield);
    RUN_TEST(test_vm_run_handles_many_simultaneous_fd_waits);
    RUN_TEST(test_run_queue_supports_chase_lev_push_pop_and_steal);
    RUN_TEST(test_global_run_queue_preserves_fifo_and_limits_batch_to_local_space);
    RUN_TEST(test_run_queue_preserves_entries_across_index_rollover);
    RUN_TEST(test_idle_worker_steals_oldest_half);
    RUN_TEST(test_half_steal_respects_capacity_across_index_rollover);
    RUN_TEST(test_run_queue_owner_and_thieves_claim_tasks_once);
    RUN_TEST(test_green_and_pthread_workloads_do_the_same_work);

    if (testsFailed == 0) {
        printf("PASS %d tests\n", testsRun);
        return 0;
    }

    printf("FAIL %d checks across %d tests\n", testsFailed, testsRun);
    return 1;
}
