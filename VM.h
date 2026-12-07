#ifndef VM_H
#define VM_H

#include "RunQueue.h"
#include "Worker.h"
#include <stdatomic.h>
#include <pthread.h>
#include <stdint.h>

#define MAX_WORKERS 4 // 4 worker threads for now; make this dynamic later.
#define MAX_EVENT_WAITERS 256

struct VM;

struct FdWaiter {
    int active;
    int fd;
    int events;
    int ownsFd;
    uint32_t generation;
    int nextFree;//list more like stack 
    //but we dont care we just want free slot give me any 
    //i dont need to worry about fairness of selection slot
    struct GreenThread* thread;
};

struct VM {
    int workerCount;
    int epollFd;
    int freeFdWaiterHead;
    int* fdToWaiter;
    int fdToWaiterSize;
    struct Worker workers[MAX_WORKERS];
    struct RunQueue globalQueue;
    pthread_mutex_t eventLock;
    pthread_mutex_t queueLock;
    struct FdWaiter fdWaiters[MAX_EVENT_WAITERS];
    atomic_int nextThreadId;
    atomic_int nextSpawnWorker;
    atomic_int activeThreadCount;
    struct GreenThread* overflowHead;
    struct GreenThread* overflowTail;
};

int vm_init(struct VM* vm, int workerCount);
int vm_spawn(struct VM* vm, GreenThreadFn fn, void* arg);
int vm_run(struct VM* vm);
void vm_destroy(struct VM* vm);
// Register an inactive context or call from its gt_yield_and_wait registrar.
int vm_register_sleep(struct VM* vm, struct GreenThread* gt, int milliseconds);
int vm_register_readable(struct VM* vm, struct GreenThread* gt, int fd);
int vm_enqueue_ready_thread(struct VM* vm, struct GreenThread* gt);
// Hold queueLock when using these operations while workers are running.
void vm_enqueue_global_locked(struct VM* vm, struct GreenThread* gt);
struct GreenThread* vm_dequeue_global_locked(struct VM* vm);
void vm_complete_park(struct VM* vm, struct GreenThread* gt);
void vm_process_events(struct VM* vm);

#endif
