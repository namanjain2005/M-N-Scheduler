#ifndef WORKER_H
#define WORKER_H

#include "RunQueue.h"
#include <pthread.h>
#include <ucontext.h>

struct VM;
struct GreenThread;

struct Worker {
    int id;
    unsigned int globalCheckCountdown;
    bool preferOldestLocal;
    struct VM* vm;
    struct RunQueue* run_queue;
    pthread_t os_thread;
    ucontext_t scheduler_context;
    struct GreenThread* current_thread;
};

int worker_init(struct Worker* worker, struct VM* vm, int id);
void worker_destroy(struct Worker* worker);
struct Worker* worker_get_current(void);
int worker_get_current_id(void);
struct RunQueue* get_worker_run_queue(struct Worker* worker);
// Only the worker itself can enqueue while its scheduler is active.
int worker_enqueue(struct Worker* worker, struct GreenThread* gt);
struct GreenThread* worker_dequeue(struct Worker* worker);
void worker_set_current_thread(struct Worker* worker, struct GreenThread* gt);
struct GreenThread* worker_get_current_thread(const struct Worker* worker);
// Direct runner for a quiescent VM. vm_run owns workers during a managed run.
void worker_run(struct Worker* worker, struct GreenThread* gt);
void* worker_main(void* arg);
// Poll ready I/O without blocking, then look for a runnable thread.
struct GreenThread* worker_find_runnable_thread(struct Worker* worker);

#endif
