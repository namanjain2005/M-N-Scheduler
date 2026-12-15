#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#include "mnscheduler/GreenThread.h"
#include "mnscheduler/VM.h"
#include "mnscheduler/Worker.h"

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

/*
 * Trampoline:
 * Runs user function and marks thread done.
 */
static void gt_thread_trampoline(uintptr_t arg_ptr) {
  struct GreenThread *gt = (struct GreenThread *)arg_ptr;

  gt->state = RUNNING;
  gt->fn(gt->arg);
  gt->state = DONE;

  struct Worker *current = worker_get_current();
  if (current != NULL) {
    worker_set_current_thread(current, NULL);
    setcontext(&current->scheduler_context);
  }

  fprintf(stderr, "green thread %d finished without a worker scheduler\n",
          gt->id);
  abort();
}

static int gt_register_sleep_waiter(struct VM *vm, struct GreenThread *gt,
                                    void *arg) {
  int milliseconds = *(int *)arg;
  return vm_register_sleep(vm, gt, milliseconds);
}

static int gt_register_readable_waiter(struct VM *vm, struct GreenThread *gt,
                                       void *arg) {
  int fd = *(int *)arg;
  return vm_register_readable(vm, gt, fd);
}

struct GreenThread *gt_create(int id, GreenThreadFn fn, void *arg) {
  struct GreenThread *gt = malloc(sizeof(struct GreenThread));
  if (!gt) {
    return NULL;
  }
  gt->id = id;
  gt->fn = fn;
  gt->arg = arg;
  gt->state = READY;
  atomic_init(&gt->queued, 0);
  // A new, unscheduled thread has no running context to park.
  atomic_init(&gt->parkHandoff, true);
  gt->vmOwned = false;
  gt->parkSlotReserved = false;
  gt->waiterIndex = -1;
  gt->waitError = 0;
  gt->stack_size = GT_DEFAULT_STACK_SIZE;
  gt->stack = malloc(gt->stack_size);
  if (!gt->stack) {
    free(gt);
    return NULL;
  }
  if (getcontext(&gt->context) == -1) {
    free(gt->stack);
    free(gt);
    return NULL;
  }
  gt->context.uc_stack.ss_sp = gt->stack;
  gt->context.uc_stack.ss_size = gt->stack_size;
  gt->context.uc_link = NULL;
  makecontext(&gt->context, (void (*)(void))gt_thread_trampoline, 1,
              (uintptr_t)gt);
  return gt;
}

void gt_destroy(struct GreenThread *gt) {
  if (!gt) {
    return;
  }
  free(gt->stack);
  free(gt);
}

struct Worker *gt_current_worker(void) { return worker_get_current(); }

void gt_run_on_worker(struct Worker *worker, struct GreenThread *gt) {
  worker_run(worker, gt);
}

int gt_current_worker_id(void) { return worker_get_current_id(); }

int gt_current_thread_id(void) {
  struct Worker *worker = gt_current_worker();

  if (!worker || !worker_get_current_thread(worker))
    return -1;

  return worker_get_current_thread(worker)->id;
}

void gt_mark_ready(struct GreenThread *gt) {
  if (gt != NULL) {
    gt->state = READY;
  }
}

int gt_spawn(GreenThreadFn fn, void *arg) {
  struct Worker *worker = gt_current_worker();

  if (!worker)
    return -1;

  return vm_spawn(worker->vm, fn, arg);
}

void gt_yield() {
  struct Worker *worker = gt_current_worker();
  if (!worker) {
    return;
  }
  struct GreenThread *gt = worker_get_current_thread(worker);
  if (!gt) {
    return;
  }
  gt_mark_ready(gt);
  if (swapcontext(&gt->context, &worker->scheduler_context) == -1) {
    gt->state = RUNNING;
  }
}

int gt_yield_and_wait(GreenThreadWaitRegistrar registrar, void *arg) {
  struct Worker *worker = gt_current_worker();
  if (!worker) {
    errno = EINVAL;
    return -1;
  }

  struct GreenThread *gt = worker_get_current_thread(worker);
  if (!gt) {
    errno = EINVAL;
    return -1;
  }

  if (vm_reserve_park_slot(worker->vm, gt) != 0) {
    return -1;
  }
  gt->waitError = 0;
  atomic_store_explicit(&gt->parkHandoff, false, memory_order_relaxed);
  if (registrar != NULL && registrar(worker->vm, gt, arg) != 0) {
    int error = errno;
    vm_abort_park(worker->vm, gt);
    errno = error;
    return -1;
  }

  gt->state = WAITING;
  if (swapcontext(&gt->context, &worker->scheduler_context) == -1) {
    int error = errno;
    vm_abort_park(worker->vm, gt);
    errno = error;
    return -1;
  }
  if (gt->waitError != 0) {
    errno = gt->waitError;
    return -1;
  }
  return 0;
}

void gt_sleep_ms(int milliseconds) {
  if (milliseconds < 0) {
    milliseconds = 0;
  }

  if (gt_yield_and_wait(gt_register_sleep_waiter, &milliseconds) != 0) {
    // Resource exhaustion can prevent registration. Honor the delay anyway.
    struct timespec delay = {
        .tv_sec = milliseconds / 1000,
        .tv_nsec = (long)(milliseconds % 1000) * 1000000L,
    };
    while (nanosleep(&delay, &delay) == -1 && errno == EINTR) {
    }
  }
}

int gt_wait_readable(int fd) {
  return gt_yield_and_wait(gt_register_readable_waiter, &fd);
}

int gt_close(int fd) {
  struct Worker *worker = gt_current_worker();
  return worker == NULL ? close(fd) : vm_close_fd(worker->vm, fd);
}

ssize_t gt_read(int fd, void *buffer, size_t size) {
  for (;;) {
    ssize_t bytesRead = read(fd, buffer, size);
    // note this read can be nonblocking given fd was properly configured
    if (bytesRead >= 0) {
      return bytesRead;
    }

    if (errno == EINTR) {
      // i should read if more syscalls have this similar c global err
      // this one is for interrupted sys call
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
