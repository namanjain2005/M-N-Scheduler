#include "Worker.h"
#include "GreenThread.h"
#include "VM.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#define MAX_QUEUE_SIZE 512
#define GLOBAL_QUEUE_CHECK_INTERVAL 61

static _Thread_local struct Worker* current_worker;

int worker_init(struct Worker* worker, struct VM* vm, int id){
    if (worker == NULL) {
        errno = EINVAL;
        return -1;
    }
    worker->id = id;
    worker->globalCheckCountdown = GLOBAL_QUEUE_CHECK_INTERVAL;
    worker->preferOldestLocal = false;
    worker->vm = vm;
    worker->current_thread = NULL;
    worker->run_queue = aligned_alloc(RUN_QUEUE_CACHE_LINE_SIZE, sizeof(struct RunQueue));
    if (worker->run_queue == NULL) {
        return -1;
    }
    if (initRunQueue(worker->run_queue, MAX_QUEUE_SIZE) != 0) {
        int error = errno;
        free(worker->run_queue);
        worker->run_queue = NULL;
        errno = error;
        return -1;
    }
    return 0;
}

void worker_destroy(struct Worker* worker){
    if (worker == NULL) {
        return;
    }
    struct GreenThread* gt;
    while ((gt = worker_dequeue(worker)) != NULL) {
        if (gt->vmOwned) {
            gt_destroy(gt);
        }
    }
    destroyRunQueue(worker->run_queue);
    free(worker->run_queue);
    worker->run_queue = NULL;
}

struct RunQueue* get_worker_run_queue(struct Worker* worker){
    if (worker == NULL) {
        return NULL;
    }
    return worker->run_queue;
}

int worker_enqueue(struct Worker* worker, struct GreenThread* gt){
    struct RunQueue* queue = get_worker_run_queue(worker);
    if (queue == NULL || gt == NULL) { 
        // do you need to check this should enqueueRunQueue not check it ?? 
        //same for dequeue
        return -1;
    }

    return enqueueRunQueue(queue, gt);
}

struct GreenThread* worker_dequeue(struct Worker* worker){
    struct RunQueue* queue = get_worker_run_queue(worker);
    if (queue == NULL) {
        return NULL;
    }

    return dequeueRunQueue(queue);
}

struct Worker* worker_get_current(void){
    return current_worker;
}

int worker_get_current_id(void){
    struct Worker* worker = worker_get_current();
    if (worker == NULL) {
        return -1;
    }

    return worker->id;
}

void worker_set_current_thread(struct Worker* worker, struct GreenThread* gt){
    if (worker != NULL) {
        worker->current_thread = gt;
    }
}

struct GreenThread* worker_get_current_thread(const struct Worker* worker){
    if (worker == NULL) {
        return NULL;
    }
    return worker->current_thread;
}

static enum GreenThreadState worker_resume(struct Worker* worker, struct GreenThread* gt){
    worker_set_current_thread(worker, gt);

    if (gt->state != DONE) {
        gt->state = RUNNING;
        if (swapcontext(&worker->scheduler_context, &gt->context) == -1) {
            int expected = 0;
            atomic_compare_exchange_strong_explicit(
                &worker->vm->runError, &expected, errno, memory_order_relaxed, memory_order_relaxed);
            gt->state = DONE;
        }
    }

    enum GreenThreadState state = gt->state;
    worker_set_current_thread(worker, NULL);
    if (state == WAITING) {
        // Another worker can take ownership as soon as the context is queued.
        vm_complete_park(worker->vm, gt);
    }
    return state;
}

void worker_run(struct Worker* worker, struct GreenThread* gt){
    if (worker == NULL || gt == NULL) {
        return;
    }

    struct Worker* previous = current_worker;
    current_worker = worker;
    worker_resume(worker, gt);
    current_worker = previous;
}

static struct GreenThread* worker_steal_from_other(struct Worker* worker){
    struct VM* vm = worker->vm;

    for (int offset = 1; offset < vm->workerCount; offset++) {
        int victim_index = (worker->id + offset) % vm->workerCount;
        struct GreenThread* stolen = stealHalfRunQueueLocked(
            vm->workers[victim_index].run_queue, worker->run_queue);
        if (stolen != NULL) {
            return stolen;
        }
    }
    return NULL;
}

struct GreenThread* worker_find_runnable_thread(struct Worker* worker){
    if (worker == NULL || worker->vm == NULL) {
        return NULL;
    }

    struct VM* vm = worker->vm;
    if (atomic_load_explicit(&vm->eventWaiterCount, memory_order_acquire) > 0) {
        vm_process_events(vm);
    }

    // Give shared work a turn even when this worker can always pop locally.
    bool checkGlobalFirst = --worker->globalCheckCountdown == 0;
    if (checkGlobalFirst) {
        worker->globalCheckCountdown = GLOBAL_QUEUE_CHECK_INTERVAL;
    }

    pthread_mutex_lock(&vm->queueLock);
    struct GreenThread* gt = checkGlobalFirst ? vm_dequeue_global_locked(vm) : NULL;
    if (gt == NULL) {
        gt = worker->preferOldestLocal ? stealRunQueue(worker->run_queue) : worker_dequeue(worker);
        worker->preferOldestLocal = false;
    }
    if (gt == NULL && !checkGlobalFirst) {
        gt = vm_dequeue_global_locked(vm);
    }
    if (gt == NULL) {
        gt = worker_steal_from_other(worker);
    }
    if (gt != NULL) {
        atomic_store(&gt->queued, 0);
    }
    pthread_mutex_unlock(&vm->queueLock);
    return gt;
}

struct RunQueue* worker_choose_spawn_queue(struct VM* vm){
    struct Worker* current = worker_get_current();
    if (current != NULL && current->vm == vm) {
        return get_worker_run_queue(current);
    }

    int worker_index = atomic_fetch_add(&vm->nextSpawnWorker, 1) % vm->workerCount;
    return get_worker_run_queue(&vm->workers[worker_index]);
}

static bool worker_should_run(struct VM* vm){
    if (atomic_load_explicit(&vm->activeThreadCount, memory_order_relaxed) > 0 &&
        atomic_load_explicit(&vm->runError, memory_order_relaxed) == 0) {
        return true;
    }

    // Serialize the final idle check with submissions.
    pthread_mutex_lock(&vm->queueLock);
    bool ready = vm->runState == VM_RUNNING &&
        atomic_load_explicit(&vm->activeThreadCount, memory_order_relaxed) > 0 &&
        atomic_load_explicit(&vm->runError, memory_order_relaxed) == 0;
    if (!ready) {
        vm->runState = VM_STOPPING;
    }
    pthread_mutex_unlock(&vm->queueLock);
    return ready;
}

void* worker_main(void* arg){
    struct Worker* worker = arg;
    struct VM* vm = worker->vm;
    current_worker = worker;

    pthread_mutex_lock(&vm->queueLock);
    bool started = vm->runState == VM_RUNNING;
    pthread_mutex_unlock(&vm->queueLock);
    while (started && worker_should_run(vm)) {
        struct GreenThread* gt = worker_find_runnable_thread(worker);
        if (gt == NULL) {
            usleep(1000);
            continue;
        }

        enum GreenThreadState state = worker_resume(worker, gt);

        if (state == DONE) {
            atomic_fetch_sub_explicit(&vm->activeThreadCount, 1, memory_order_relaxed);
            gt_destroy(gt);
        } else if (state == READY) {
            // A yielding thread gives older local work the next local turn.
            worker->preferOldestLocal = true;
            pthread_mutex_lock(&vm->queueLock);
            int expectedQueued = 0;
            if (atomic_compare_exchange_strong(&gt->queued, &expectedQueued, 1) &&
                worker_enqueue(worker, gt) != 0) {
                vm_enqueue_global_locked(vm, gt);
            }
            pthread_mutex_unlock(&vm->queueLock);
        }
    }

    pthread_mutex_lock(&vm->queueLock);
    if (--vm->liveWorkers == 0) {
        pthread_cond_signal(&vm->workersExited);
    }
    pthread_mutex_unlock(&vm->queueLock);
    return NULL;
}
