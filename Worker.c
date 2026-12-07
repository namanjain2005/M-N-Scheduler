#include "Worker.h"
#include "GreenThread.h"
#include "VM.h"

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#define MAX_QUEUE_SIZE 512

static _Thread_local struct Worker* current_worker;

void worker_init(struct Worker* worker, struct VM* vm, int id){
    if (worker == NULL) {
        return;
    }
    worker->id = id;
    worker->vm = vm;
    worker->current_thread = NULL;
    worker->run_queue = aligned_alloc(RUN_QUEUE_CACHE_LINE_SIZE, sizeof(struct RunQueue));
    if (worker->run_queue != NULL) {
        initRunQueue(worker->run_queue, MAX_QUEUE_SIZE);
    }
}

void worker_destroy(struct Worker* worker){
    if (worker == NULL) {
        return;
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
            perror("swapcontext");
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
        struct GreenThread* stolen = stealRunQueue(vm->workers[victim_index].run_queue);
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

    vm_process_events(worker->vm);
    // okay his is interesting beacuse 
    //this should be not here i think 
    //so it should may be more parallel or at least later without like this 
    //this is not the greatest way to do it feels very weird
    //this at least should always happen before globalrunqueue

    pthread_mutex_lock(&worker->vm->queueLock);
    struct GreenThread* gt = worker_dequeue(worker);
    if (gt != NULL) {
        atomic_store(&gt->queued, 0);
        pthread_mutex_unlock(&worker->vm->queueLock);
        return gt;
    }

    gt = stealRunQueue(&worker->vm->globalQueue);
    if (gt != NULL) {
        atomic_store(&gt->queued, 0);
        pthread_mutex_unlock(&worker->vm->queueLock);
        return gt;
    }

    gt = worker_steal_from_other(worker);
    if (gt != NULL) {
        atomic_store(&gt->queued, 0);
    }
    pthread_mutex_unlock(&worker->vm->queueLock);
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

void* worker_main(void* arg){
    struct Worker* worker = arg;
    current_worker = worker;

    while (atomic_load(&worker->vm->activeThreadCount) > 0) {
        struct GreenThread* gt = worker_find_runnable_thread(worker);
        if (gt == NULL) {
            vm_process_events(worker->vm);
            usleep(1000);
            continue;
        }

        enum GreenThreadState state = worker_resume(worker, gt);

        if (state == DONE) {
            atomic_fetch_sub(&worker->vm->activeThreadCount, 1);
            gt_destroy(gt);
        } else if (state == READY) {
            gt_mark_ready(gt);

            pthread_mutex_lock(&worker->vm->queueLock);
            int expectedQueued = 0;
            int localEnqueueResult = -1;
            if (atomic_compare_exchange_strong(&gt->queued, &expectedQueued, 1)) {
                localEnqueueResult = enqueueRunQueueWithRetry(
                    worker->run_queue, gt, RUN_QUEUE_ENQUEUE_RETRIES);
                if (localEnqueueResult != 0) {
                    atomic_store(&gt->queued, 0);
                }
            }
            pthread_mutex_unlock(&worker->vm->queueLock);
            if (localEnqueueResult != 0 &&
                    vm_enqueue_ready_thread(worker->vm, gt) != 0) {
                fprintf(stderr, "worker %d run queues are full while rescheduling gt %d\n",
                    worker->id,
                    gt->id);
                atomic_fetch_sub(&worker->vm->activeThreadCount, 1);
                gt_destroy(gt);
            }
        }
    }

    return NULL;
}
