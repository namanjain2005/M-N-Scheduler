#ifndef VM_H
#define VM_H

#include "GlobalRunQueue.h"
#include "Worker.h"
#include <stdatomic.h>
#include <pthread.h>
#include <stdint.h>

#ifndef MAX_WORKERS
#define MAX_WORKERS 4
#endif
#define MAX_EVENT_WAITERS 256
#define MNSCHEDULER_VM_MANAGED_FDS 1

struct VM;

struct FdWaiter {
    int active;
    int fd;
    int events;
    int ownsFd;
    uint32_t generation;
    int nextFree;
    struct GreenThread* thread;
};

struct FdWatch {
    int waiterIndex;
    bool managed;
    bool disabled;
};

enum VMRunState { VM_IDLE, VM_STARTING, VM_RUNNING, VM_STOPPING };

struct VM {
    int workerCount;
    int epollFd;
    int wakeFd;
    int freeFdWaiterHead;
    struct FdWatch* fdWatches;
    int fdWatchCapacity;
    struct Worker workers[MAX_WORKERS];
    struct GlobalRunQueue globalQueue;
    pthread_mutex_t eventLock;
    pthread_mutex_t idleLock;
    pthread_cond_t idleWorkers;
    uint64_t workGeneration; // Protected by idleLock.
    int parkedWorkers; // Protected by idleLock.
    int notifiedWorkers; // Condition notifications awaiting a parked worker.
    bool pollerNotified; // Protected by idleLock.
    bool pollerHasWork; // Protected by idleLock.
    atomic_bool blockingPoller; // Changes under idleLock.
    // Serializes external admission and VM lifecycle transitions.
    pthread_mutex_t lifecycleLock;
    pthread_cond_t workersExited;
    _Atomic enum VMRunState runState; // Changed under lifecycleLock.
    int liveWorkers;
    atomic_int runError;
    struct FdWaiter* fdWaiters;
    int fdWaiterCapacity;
    int readableWaiterCount; // Protected by eventLock.
    int unmanagedWaiterCount; // Readable waits that need raw-close detection.
    uint64_t nextFdValidationNs;
    atomic_int eventWaiterCount;
    atomic_int nextThreadId;
    atomic_int nextSpawnWorker;
    atomic_int activeThreadCount;
};

int vm_init(struct VM* vm, int workerCount);
int vm_spawn(struct VM* vm, GreenThreadFn fn, void* arg);
int vm_run(struct VM* vm);
void vm_destroy(struct VM* vm);
// Register an inactive context or call from its gt_yield_and_wait registrar.
int vm_register_sleep(struct VM* vm, struct GreenThread* gt, int milliseconds);
int vm_register_readable(struct VM* vm, struct GreenThread* gt, int fd);
// Standalone contexts reserve a slot before starting the park handoff.
int vm_reserve_park_slot(struct VM* vm, struct GreenThread* gt);
void vm_abort_park(struct VM* vm, struct GreenThread* gt);
// Opt in before waiting. Until VM destruction, close through vm_close_fd/gt_close.
// The caller owns the fd and must coordinate its use and replacement.
int vm_manage_fd(struct VM* vm, int fd);
int vm_close_fd(struct VM* vm, int fd);
int vm_enqueue_ready_thread(struct VM* vm, struct GreenThread* gt);
void vm_complete_park(struct VM* vm, struct GreenThread* gt);
// Poll ready events without blocking.
void vm_process_events(struct VM* vm);
uint64_t vm_work_generation(struct VM* vm);
bool vm_wait_for_work(struct VM* vm, uint64_t generation);
void vm_handoff_poller(struct VM* vm);
void vm_notify_work(struct VM* vm, bool all);

#endif
