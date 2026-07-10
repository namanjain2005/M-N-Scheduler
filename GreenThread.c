#include "GreenThread.h"
#include "VM.h"
#include "RunQueue.h"
#include "Worker.h"

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

/*
 * Trampoline:
 * Runs user function and marks thread done.
 */
static void gt_thread_trampoline(uintptr_t arg_ptr){
    struct GreenThread* gt = (struct GreenThread*)arg_ptr;

    gt->state = RUNNING;
    gt->fn(gt->arg);
    gt->state = DONE;

    struct Worker* current = worker_get_current();
    if (current != NULL) {
        worker_set_current_thread(current, NULL);
        setcontext(&current->scheduler_context);
    }

    fprintf(stderr, "green thread %d finished without a worker scheduler\n", gt->id);
    abort();
}

struct GreenThread* gt_create(int id, GreenThreadFn fn, void* arg){
    struct GreenThread* gt = malloc(sizeof(struct GreenThread));
    if(!gt){
        return NULL;
    }
    gt->id = id;
    gt->fn = fn;
    gt->arg = arg;
    gt->state = READY;
    gt->stack_size = GT_DEFAULT_STACK_SIZE;
    gt->stack = malloc(gt->stack_size);
    if(!gt->stack){
        free(gt);
        return NULL;
    }
    if(getcontext(&gt->context) == -1){
        free(gt->stack);
        free(gt);
        return NULL;
    }
    gt->context.uc_stack.ss_sp = gt->stack;
    gt->context.uc_stack.ss_size = gt->stack_size;
    gt->context.uc_link = NULL;
    makecontext(&gt->context,(void(*)(void))gt_thread_trampoline,1,(uintptr_t)gt);
    return gt;
}

void gt_destroy(struct GreenThread *gt){
    if(!gt){
        return;
    }
    free(gt->stack);
    free(gt);
}

struct Worker* gt_current_worker(void){
    return worker_get_current();
}

void gt_run_on_worker(struct Worker* worker, struct GreenThread* gt){
    worker_run(worker, gt);
}

int gt_current_worker_id(void){
    return worker_get_current_id();
}

int gt_current_thread_id(void){
    struct Worker* worker = gt_current_worker();

    if (!worker || !worker_get_current_thread(worker))
        return -1;

    return worker_get_current_thread(worker)->id;
}


int gt_spawn( GreenThreadFn fn,void* arg){
    struct Worker* worker =gt_current_worker();

    if (!worker)
        return -1;

    return vm_spawn(worker->vm, fn, arg);
}

void gt_yield(){
    struct Worker* worker = gt_current_worker();
    if(!worker){
        return;
    }
    struct GreenThread *gt = worker_get_current_thread(worker);
    if(!gt){
        return;
    }
    gt->state = READY;
    swapcontext(&gt->context, &worker->scheduler_context);
}

void gt_sleep_ms(int milliseconds){
    struct Worker* worker = gt_current_worker();
    if(!worker || !worker_get_current_thread(worker)){
        return;
    }
    if (milliseconds < 0) {
        milliseconds = 0;
    }

    struct GreenThread* gt = worker_get_current_thread(worker);
    if (vm_register_sleep(worker->vm, gt, milliseconds) != 0) {
        gt_yield();
        return;
    }
    swapcontext(&gt->context, &worker->scheduler_context);
}

int gt_wait_readable(int fd){
    struct Worker* worker = gt_current_worker();
    if(!worker || !worker_get_current_thread(worker)){
        return -1;
    }

    struct GreenThread* gt = worker_get_current_thread(worker);
    if (vm_register_readable(worker->vm, gt, fd) != 0) {
        return -1;
    }

    swapcontext(&gt->context, &worker->scheduler_context);
    return 0;
}

ssize_t gt_read(int fd, void* buffer, size_t size){
    for (;;) {
        ssize_t bytesRead = read(fd, buffer, size);
        // note this read can be nonblocking given fd was properly configured
        if (bytesRead >= 0) {
            return bytesRead;
        }

        if (errno == EINTR) {
            continue;
        }

        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (gt_wait_readable(fd) != 0) {
                return -1;
            }
            continue;
        }

        return -1;
    }
}
