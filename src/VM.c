#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#endif
#if !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include "mnscheduler/VM.h"

#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/epoll.h>
#include <sys/timerfd.h>
#include <time.h>
#include <unistd.h>

static int ensureFdTableCapacity(struct VM *vm, int fd) {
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

  int *resized = realloc(vm->fdToWaiter, sizeof(int) * (size_t)newSize);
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

static int growFdWaiters(struct VM *vm) {
  int oldCapacity = vm->fdWaiterCapacity;
  if (oldCapacity > INT_MAX / 2) {
    errno = ENOMEM;
    return -1;
  }
  int capacity = oldCapacity == 0 ? MAX_EVENT_WAITERS : oldCapacity * 2;
  struct FdWaiter *waiters = realloc(vm->fdWaiters, (size_t)capacity * sizeof(*waiters));
  if (waiters == NULL) {
    return -1;
  }

  for (int i = oldCapacity; i < capacity; i++) {
    waiters[i] = (struct FdWaiter){.fd = -1, .nextFree = i + 1};
  }
  waiters[capacity - 1].nextFree = vm->freeFdWaiterHead;
  vm->freeFdWaiterHead = oldCapacity;
  vm->fdWaiterCapacity = capacity;
  vm->fdWaiters = waiters;
  return 0;
}

static int allocateFdWaiterLocked(struct VM *vm) {
  if (vm->freeFdWaiterHead == -1 && growFdWaiters(vm) != 0) {
    return -1;
  }

  int index = vm->freeFdWaiterHead;
  vm->freeFdWaiterHead = vm->fdWaiters[index].nextFree;
  return index;
}

static void releaseFdWaiterLocked(struct VM *vm, int index) {
  struct FdWaiter *waiter = &vm->fdWaiters[index];
  waiter->active = 0;
  waiter->fd = -1;
  waiter->events = 0;
  waiter->ownsFd = 0;
  waiter->thread = NULL;
  waiter->nextFree = vm->freeFdWaiterHead;
  vm->freeFdWaiterHead = index;
}

static void vm_enqueue_global_locked(struct VM *vm, struct GreenThread *gt) {
  // Once overflow starts, append new arrivals behind the existing backlog.
  if (vm->overflowHead == NULL && enqueueRunQueue(&vm->globalQueue, gt) == 0) {
    return;
  }

  gt->overflowNext = NULL;
  if (vm->overflowTail == NULL) {
    vm->overflowHead = gt;
  } else {
    vm->overflowTail->overflowNext = gt;
  }
  vm->overflowTail = gt;
}

static struct GreenThread *vm_dequeue_global_locked(struct VM *vm) {
  struct GreenThread *gt = stealRunQueue(&vm->globalQueue);
  if (gt != NULL || vm->overflowHead == NULL) {
    return gt;
  }

  gt = vm->overflowHead;
  vm->overflowHead = gt->overflowNext;
  if (vm->overflowHead == NULL) {
    vm->overflowTail = NULL;
  }
  gt->overflowNext = NULL;
  return gt;
}

void vm_enqueue_global(struct VM *vm, struct GreenThread *gt) {
  pthread_mutex_lock(&vm->globalLock);
  vm_enqueue_global_locked(vm, gt);
  pthread_mutex_unlock(&vm->globalLock);
}

struct GreenThread *vm_dequeue_global(struct VM *vm) {
  pthread_mutex_lock(&vm->globalLock);
  struct GreenThread *gt = vm_dequeue_global_locked(vm);
  pthread_mutex_unlock(&vm->globalLock);
  return gt;
}

void vm_complete_park(struct VM *vm, struct GreenThread *gt) {
  // The scheduler arrives after saving the context, and the event handler
  // arrives after consuming readiness. Only the second arrival can enqueue.
  if (!atomic_exchange_explicit(&gt->parkHandoff, true, memory_order_acq_rel)) {
    return;
  }

  vm_enqueue_ready_thread(vm, gt);
}

int vm_enqueue_ready_thread(struct VM *vm, struct GreenThread *gt) {
  if (vm == NULL || gt == NULL) {
    return -1;
  }

  pthread_mutex_lock(&vm->globalLock);
  int expectedQueued = 0;
  if (atomic_compare_exchange_strong(&gt->queued, &expectedQueued, 1)) {
    gt_mark_ready(gt);
    vm_enqueue_global_locked(vm, gt);
  }
  pthread_mutex_unlock(&vm->globalLock);
  return 0;
}

int vm_init(struct VM *vm, int workerCount) {
  if (vm == NULL || workerCount <= 0 || workerCount > MAX_WORKERS) {
    errno = EINVAL;
    return -1;
  }

  vm->workerCount = workerCount;
  vm->freeFdWaiterHead = -1;
  vm->fdToWaiter = NULL;
  vm->fdToWaiterSize = 0;
  vm->fdWaiters = NULL;
  vm->fdWaiterCapacity = 0;
  vm->readableWaiterCount = 0;
  vm->nextFdValidationNs = 0;
  vm->overflowHead = NULL;
  vm->overflowTail = NULL;
  atomic_init(&vm->runState, VM_IDLE);
  vm->liveWorkers = 0;
  atomic_init(&vm->nextThreadId, 1);
  atomic_init(&vm->nextSpawnWorker, 0);
  atomic_init(&vm->activeThreadCount, 0);
  atomic_init(&vm->eventWaiterCount, 0);
  atomic_init(&vm->runError, 0);

  vm->epollFd = epoll_create1(EPOLL_CLOEXEC);
  if (vm->epollFd == -1) {
    return -1;
  }

  int error = 0;
  if (initRunQueue(&vm->globalQueue, MAX_QUEUE_SIZE) != 0) {
    error = errno;
    goto close_epoll;
  }
  if (growFdWaiters(vm) != 0) {
    error = errno;
    goto destroy_global;
  }
  error = pthread_mutex_init(&vm->eventLock, NULL);
  if (error != 0) {
    goto free_waiters;
  }
  error = pthread_mutex_init(&vm->globalLock, NULL);
  if (error != 0) {
    goto destroy_event_lock;
  }
  error = pthread_cond_init(&vm->workersExited, NULL);
  if (error != 0) {
    goto destroy_global_lock;
  }

  int initialized = 0;
  for (; initialized < workerCount; initialized++) {
    if (worker_init(&vm->workers[initialized], vm, initialized) != 0) {
      error = errno;
      goto destroy_workers;
    }
  }
  return 0;

destroy_workers:
  while (initialized > 0) {
    worker_destroy(&vm->workers[--initialized]);
  }
  pthread_cond_destroy(&vm->workersExited);
destroy_global_lock:
  pthread_mutex_destroy(&vm->globalLock);
destroy_event_lock:
  pthread_mutex_destroy(&vm->eventLock);
free_waiters:
  free(vm->fdWaiters);
  vm->fdWaiters = NULL;
destroy_global:
  destroyRunQueue(&vm->globalQueue);
close_epoll:
  close(vm->epollFd);
  vm->epollFd = -1;
  errno = error;
  return -1;
}

static int vm_admit_local(struct VM *vm, struct Worker *worker, struct GreenThread *gt) {
  // A thief can run and retire the task as soon as enqueue publishes the tail.
  atomic_fetch_add_explicit(&vm->activeThreadCount, 1, memory_order_relaxed);
  if (worker_enqueue(worker, gt) == 0) {
    return 0;
  }
  atomic_fetch_sub_explicit(&vm->activeThreadCount, 1, memory_order_relaxed);
  return EAGAIN;
}

int vm_spawn(struct VM *vm, GreenThreadFn fn, void *arg) {
  if (vm == NULL || fn == NULL) {
    errno = EINVAL;
    return -1;
  }

  int id = atomic_fetch_add(&vm->nextThreadId, 1);
  struct GreenThread *gt = gt_create(id, fn, arg);
  if (gt == NULL) {
    return -1;
  }
  gt->vmOwned = true;
  atomic_store_explicit(&gt->queued, 1, memory_order_relaxed);

  struct Worker *current = worker_get_current();
  bool local = current != NULL && current->vm == vm;
  int error = 0;
  if (local && atomic_load_explicit(&vm->runState, memory_order_acquire) == VM_RUNNING) {
    // The running parent is already counted, so idle shutdown cannot win.
    error = vm_admit_local(vm, current, gt);
  } else {
    pthread_mutex_lock(&vm->globalLock);
    enum VMRunState state = atomic_load_explicit(&vm->runState, memory_order_relaxed);
    if (state == VM_STOPPING) {
      error = ESHUTDOWN;
    } else if (state == VM_IDLE) {
      // Before worker startup, this lock serializes the temporary producers.
      struct Worker *target = current;
      if (!local) {
        unsigned int next = atomic_fetch_add_explicit(&vm->nextSpawnWorker, 1,
                                                      memory_order_relaxed);
        target = &vm->workers[next % vm->workerCount];
      }
      error = vm_admit_local(vm, target, gt);
    } else {
      atomic_fetch_add_explicit(&vm->activeThreadCount, 1, memory_order_relaxed);
      vm_enqueue_global_locked(vm, gt);
    }
    pthread_mutex_unlock(&vm->globalLock);
  }
  if (error != 0) {
    gt_destroy(gt);
    errno = error;
    return -1;
  }
  return id;
}

int vm_run(struct VM *vm) {
  if (vm == NULL) {
    errno = EINVAL;
    return -1;
  }

  pthread_mutex_lock(&vm->globalLock);
  if (vm->runState != VM_IDLE) {
    pthread_mutex_unlock(&vm->globalLock);
    errno = EBUSY;
    return -1;
  }
  vm->runState = VM_STARTING;
  atomic_store_explicit(&vm->runError, 0, memory_order_relaxed);

  // Workers enter through globalLock, after the startup outcome is known.
  int started = 0;
  int error = 0;
  for (; started < vm->workerCount; started++) {
    error = pthread_create(&vm->workers[started].os_thread, NULL, worker_main,
                           &vm->workers[started]);
    if (error != 0) {
      break;
    }
  }
  vm->liveWorkers = started;
  vm->runState = error == 0 ? VM_RUNNING : VM_STOPPING;
  while (vm->liveWorkers > 0) {
    pthread_cond_wait(&vm->workersExited, &vm->globalLock);
  }
  pthread_mutex_unlock(&vm->globalLock);

  for (int i = 0; i < started; i++) {
    int joinError = pthread_join(vm->workers[i].os_thread, NULL);
    if (error == 0) {
      error = joinError;
    }
  }
  if (error == 0) {
    error = atomic_load_explicit(&vm->runError, memory_order_relaxed);
  }

  pthread_mutex_lock(&vm->globalLock);
  vm->runState = VM_IDLE;
  pthread_mutex_unlock(&vm->globalLock);
  if (error != 0) {
    errno = error;
    return -1;
  }
  return 0;
}

void vm_destroy(struct VM *vm) {
  if (vm == NULL) {
    return;
  }

  for (int i = 0; i < vm->workerCount; i++) {
    worker_destroy(&vm->workers[i]);
  }

  for (int i = 0; i < vm->fdWaiterCapacity; i++) {
    struct FdWaiter *waiter = &vm->fdWaiters[i];
    if (!waiter->active) {
      continue;
    }
    if (waiter->ownsFd) {
      close(waiter->fd);
    }
    if (waiter->thread->vmOwned) {
      gt_destroy(waiter->thread);
    } else {
      waiter->thread->waiterIndex = -1;
    }
  }

  close(vm->epollFd);
  vm->epollFd = -1;
  free(vm->fdToWaiter);
  vm->fdToWaiter = NULL;
  vm->fdToWaiterSize = 0;
  free(vm->fdWaiters);
  vm->fdWaiters = NULL;
  vm->fdWaiterCapacity = 0;
  vm->freeFdWaiterHead = -1;

  struct GreenThread *ready;
  while ((ready = vm_dequeue_global_locked(vm)) != NULL) {
    if (ready->vmOwned) {
      gt_destroy(ready);
    }
  }
  destroyRunQueue(&vm->globalQueue);
  pthread_cond_destroy(&vm->workersExited);
  pthread_mutex_destroy(&vm->globalLock);
  pthread_mutex_destroy(&vm->eventLock);
}

static struct epoll_event fdWaiterEvent(const struct FdWaiter *waiter, int index) {
  return (struct epoll_event){
      .events = (uint32_t)waiter->events,
      .data.u64 = ((uint64_t)waiter->generation << 32) | (uint32_t)index,
  };
}

static int registerFdWaiterLocked(struct VM *vm, struct GreenThread *gt, int fd,
                                  bool ownsFd) {
  if (ensureFdTableCapacity(vm, fd) != 0) {
    return -1;
  }
  int index = allocateFdWaiterLocked(vm);
  if (index == -1) {
    return -1;
  }

  struct FdWaiter *waiter = &vm->fdWaiters[index];
  waiter->fd = fd;
  waiter->events = EPOLLIN | EPOLLONESHOT;
  waiter->ownsFd = ownsFd;
  waiter->generation++;
  struct epoll_event event = fdWaiterEvent(waiter, index);
  if (epoll_ctl(vm->epollFd, EPOLL_CTL_ADD, fd, &event) != 0) {
    releaseFdWaiterLocked(vm, index);
    return -1;
  }

  waiter->active = 1;
  waiter->thread = gt;
  vm->fdToWaiter[fd] = index;
  gt->waiterIndex = index;
  gt->waitError = 0;
  gt->state = WAITING;
  if (!ownsFd) {
    vm->readableWaiterCount++;
  }
  atomic_fetch_add_explicit(&vm->eventWaiterCount, 1, memory_order_release);
  return 0;
}

static bool fdRegistrationGone(int error) {
  return error == EBADF || error == ENOENT || error == EPERM;
}

static struct GreenThread *detachFdWaiterLocked(struct VM *vm, int index,
                                                bool removeFromEpoll, int error) {
  struct FdWaiter *waiter = &vm->fdWaiters[index];
  struct GreenThread *gt = waiter->thread;
  int fd = waiter->fd;

  if (removeFromEpoll && epoll_ctl(vm->epollFd, EPOLL_CTL_DEL, fd, NULL) != 0 &&
      error == 0 && !waiter->ownsFd) {
    error = fdRegistrationGone(errno) ? EBADF : errno;
  }
  if (waiter->ownsFd) {
    close(fd);
  } else {
    vm->readableWaiterCount--;
  }
  if (vm->fdToWaiter[fd] == index) {
    vm->fdToWaiter[fd] = -1;
  }

  gt->waiterIndex = -1;
  gt->waitError = error;
  releaseFdWaiterLocked(vm, index);
  atomic_fetch_sub_explicit(&vm->eventWaiterCount, 1, memory_order_release);
  return gt;
}

static bool validateReadableWaiterLocked(struct VM *vm, int index) {
  struct FdWaiter *waiter = &vm->fdWaiters[index];
  struct epoll_event event = fdWaiterEvent(waiter, index);
  if (epoll_ctl(vm->epollFd, EPOLL_CTL_MOD, waiter->fd, &event) == 0 ||
      !fdRegistrationGone(errno)) {
    return true;
  }

  // MOD uses both the fd number and its current open file description.
  // A reused fd can have the same number but no matching registration.
  struct GreenThread *gt = detachFdWaiterLocked(vm, index, false, EBADF);
  vm_complete_park(vm, gt);
  return false;
}

int vm_register_sleep(struct VM *vm, struct GreenThread *gt, int milliseconds) {
  if (vm == NULL || gt == NULL || gt->state == WAITING || gt->state == DONE) {
    errno = EINVAL;
    return -1;
  }
  if (milliseconds < 0) {
    milliseconds = 0;
  }

  int timerFd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
  if (timerFd == -1) {
    return -1;
  }
  struct itimerspec timer = {
      .it_value = {
          .tv_sec = milliseconds / 1000,
          .tv_nsec = milliseconds == 0 ? 1L : (long)(milliseconds % 1000) * 1000000L,
      },
  };
  if (timerfd_settime(timerFd, 0, &timer, NULL) != 0) {
    int error = errno;
    close(timerFd);
    errno = error;
    return -1;
  }

  pthread_mutex_lock(&vm->eventLock);
  // timerfd_create can reuse a number that a caller raw-closed while waiting.
  int previous = timerFd < vm->fdToWaiterSize ? vm->fdToWaiter[timerFd] : -1;
  if (previous != -1 && !vm->fdWaiters[previous].ownsFd) {
    struct GreenThread *stale = detachFdWaiterLocked(vm, previous, false, EBADF);
    vm_complete_park(vm, stale);
  }
  int result = registerFdWaiterLocked(vm, gt, timerFd, true);
  int error = errno;
  pthread_mutex_unlock(&vm->eventLock);
  if (result != 0) {
    close(timerFd);
    errno = error;
  }
  return result;
}

int vm_register_readable(struct VM *vm, struct GreenThread *gt, int fd) {
  if (fd < 0) {
    errno = EBADF;
    return -1;
  }
  if (vm == NULL || gt == NULL || gt->state == WAITING || gt->state == DONE) {
    errno = EINVAL;
    return -1;
  }

  pthread_mutex_lock(&vm->eventLock);
  int previous = fd < vm->fdToWaiterSize ? vm->fdToWaiter[fd] : -1;
  int result = -1;
  if (previous != -1 &&
      (vm->fdWaiters[previous].ownsFd || validateReadableWaiterLocked(vm, previous))) {
    errno = EBUSY;
  } else if (vm->readableWaiterCount >= MAX_EVENT_WAITERS) {
    errno = ENOSPC;
  } else {
    result = registerFdWaiterLocked(vm, gt, fd, false);
  }
  pthread_mutex_unlock(&vm->eventLock);
  return result;
}

void vm_abort_park(struct VM *vm, struct GreenThread *gt) {
  pthread_mutex_lock(&vm->eventLock);
  if (gt->waiterIndex != -1) {
    detachFdWaiterLocked(vm, gt->waiterIndex, true, 0);
  }
  // Readiness may have arrived, but this context was never saved.
  atomic_store_explicit(&gt->parkHandoff, true, memory_order_relaxed);
  gt->state = RUNNING;
  pthread_mutex_unlock(&vm->eventLock);
}

int vm_close_fd(struct VM *vm, int fd) {
  if (fd < 0) {
    errno = EBADF;
    return -1;
  }
  if (vm == NULL) {
    errno = EINVAL;
    return -1;
  }

  pthread_mutex_lock(&vm->eventLock);
  int index = fd < vm->fdToWaiterSize ? vm->fdToWaiter[fd] : -1;
  struct GreenThread *gt = NULL;
  if (index != -1) {
    if (vm->fdWaiters[index].ownsFd) {
      pthread_mutex_unlock(&vm->eventLock);
      errno = EBADF;
      return -1;
    }
    gt = detachFdWaiterLocked(vm, index, true, EBADF);
  }

  int result = close(fd);
  int error = errno;
  if (gt != NULL) {
    vm_complete_park(vm, gt);
  }
  pthread_mutex_unlock(&vm->eventLock);
  errno = error;
  return result;
}

static void validateClosedFdsLocked(struct VM *vm) {
  if (vm->readableWaiterCount == 0) {
    return;
  }

  struct timespec now;
  if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
    return;
  }
  uint64_t nowNs = (uint64_t)now.tv_sec * UINT64_C(1000000000) + (uint64_t)now.tv_nsec;
  if (nowNs < vm->nextFdValidationNs) {
    return;
  }
  vm->nextFdValidationNs = nowNs + UINT64_C(100000000);
  for (int i = 0; i < vm->fdWaiterCapacity; i++) {
    if (vm->fdWaiters[i].active && !vm->fdWaiters[i].ownsFd) {
      validateReadableWaiterLocked(vm, i);
    }
  }
}

void vm_process_events(struct VM *vm) {
  if (vm == NULL || atomic_load_explicit(&vm->eventWaiterCount, memory_order_acquire) == 0 ||
      pthread_mutex_trylock(&vm->eventLock) != 0) {
    return;
  }

  struct epoll_event readyEvents[MAX_EVENT_WAITERS];
  if (atomic_load_explicit(&vm->eventWaiterCount, memory_order_relaxed) > 0) {
    int readyCount = epoll_wait(vm->epollFd, readyEvents, MAX_EVENT_WAITERS, 0);
    for (int i = 0; i < readyCount; i++) {
      uint32_t index = (uint32_t)readyEvents[i].data.u64;
      uint32_t generation = (uint32_t)(readyEvents[i].data.u64 >> 32);
      if (index >= (uint32_t)vm->fdWaiterCapacity || !vm->fdWaiters[index].active ||
          vm->fdWaiters[index].generation != generation) {
        continue;
      }
      struct GreenThread *gt = detachFdWaiterLocked(vm, (int)index, true, 0);
      vm_complete_park(vm, gt);
    }
    // Linux can remove a raw-closed descriptor without reporting readiness.
    validateClosedFdsLocked(vm);
  }
  pthread_mutex_unlock(&vm->eventLock);
}
