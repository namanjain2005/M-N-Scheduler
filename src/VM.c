#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#endif
#if !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include "mnscheduler/VM.h"

#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/timerfd.h>
#include <time.h>
#include <unistd.h>

#define WAKE_EVENT UINT64_MAX
#define FD_VALIDATION_INTERVAL_MS 100

static void wakeBlockingPollerLocked(struct VM *vm, bool hasWork) {
  if (!atomic_load_explicit(&vm->blockingPoller, memory_order_relaxed)) {
    return;
  }
  vm->pollerHasWork |= hasWork;
  if (!vm->pollerNotified) {
    int result;
    do {
      result = eventfd_write(vm->wakeFd, 1);
    } while (result == -1 && errno == EINTR);
    vm->pollerNotified = result == 0 || errno == EAGAIN;
  }
}

static int signalParkedWorkersLocked(struct VM *vm, int count) {
  int signaled = 0;
  while (signaled < count && vm->notifiedWorkers < vm->parkedWorkers) {
    pthread_cond_signal(&vm->idleWorkers);
    vm->notifiedWorkers++;
    signaled++;
  }
  return signaled;
}

static void notifyReadyWork(struct VM *vm, int count) {
  pthread_mutex_lock(&vm->idleLock);
  vm->workGeneration++;
  if (signalParkedWorkersLocked(vm, count) < count) {
    wakeBlockingPollerLocked(vm, true);
  }
  pthread_mutex_unlock(&vm->idleLock);
}

void vm_notify_work(struct VM *vm, bool all) {
  if (all) {
    pthread_mutex_lock(&vm->idleLock);
    vm->workGeneration++;
    pthread_cond_broadcast(&vm->idleWorkers);
    wakeBlockingPollerLocked(vm, true);
    pthread_mutex_unlock(&vm->idleLock);
  } else {
    notifyReadyWork(vm, 1);
  }
}

static int ensureFdTableCapacity(struct VM *vm, int fd) {
  if (fd < vm->fdWatchCapacity) {
    return 0;
  }

  int oldSize = vm->fdWatchCapacity;
  int newSize = oldSize > 0 ? oldSize : 64;
  while (fd >= newSize) {
    if (newSize > INT_MAX / 2) {
      errno = ENOMEM;
      return -1;
    }
    newSize *= 2;
  }

  struct FdWatch *resized = reallocarray(vm->fdWatches, (size_t)newSize,
                                        sizeof(*resized));
  if (resized == NULL) {
    errno = ENOMEM;
    return -1;
  }

  for (int i = oldSize; i < newSize; i++) {
    resized[i] = (struct FdWatch){.waiterIndex = -1};
  }

  vm->fdWatches = resized;
  vm->fdWatchCapacity = newSize;
  return 0;
}

static struct FdWatch *findFdWatchLocked(struct VM *vm, int fd) {
  return fd < vm->fdWatchCapacity ? &vm->fdWatches[fd] : NULL;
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

int vm_reserve_park_slot(struct VM *vm, struct GreenThread *gt) {
  if (!gt->vmOwned && !gt->parkSlotReserved) {
    if (reserveGlobalRunQueueSlot(&vm->globalQueue) != 0) {
      return -1;
    }
    gt->parkSlotReserved = true;
  }
  return 0;
}

static void releaseParkSlot(struct VM *vm, struct GreenThread *gt) {
  if (gt->parkSlotReserved) {
    gt->parkSlotReserved = false;
    releaseGlobalRunQueueSlot(&vm->globalQueue);
  }
}

static bool enqueueReadyThread(struct VM *vm, struct GreenThread *gt, bool releaseOnClaim) {
  int expectedQueued = 0;
  if (!atomic_compare_exchange_strong(&gt->queued, &expectedQueued, 1)) {
    return false;
  }
  gt_mark_ready(gt);
  enqueueReservedGlobalRunQueue(&vm->globalQueue, gt, releaseOnClaim);
  return true;
}

static bool completePark(struct VM *vm, struct GreenThread *gt) {
  // The scheduler arrives after saving the context, and the event handler
  // arrives after consuming readiness. Only the second arrival can enqueue.
  if (!atomic_exchange_explicit(&gt->parkHandoff, true, memory_order_acq_rel)) {
    return false;
  }
  bool releaseOnClaim = !gt->vmOwned;
  assert(!releaseOnClaim || gt->parkSlotReserved);
  gt->parkSlotReserved = false;
  if (enqueueReadyThread(vm, gt, releaseOnClaim)) {
    return true;
  }
  if (releaseOnClaim) {
    releaseGlobalRunQueueSlot(&vm->globalQueue);
  }
  return false;
}

void vm_complete_park(struct VM *vm, struct GreenThread *gt) {
  if (completePark(vm, gt)) {
    vm_notify_work(vm, false);
  }
}

int vm_enqueue_ready_thread(struct VM *vm, struct GreenThread *gt) {
  if (vm == NULL || gt == NULL) {
    return -1;
  }

  bool releaseOnClaim = !gt->vmOwned;
  if (releaseOnClaim) {
    if (atomic_load_explicit(&gt->queued, memory_order_relaxed) != 0) {
      return 0;
    }
    if (reserveGlobalRunQueueSlot(&vm->globalQueue) != 0) {
      return -1;
    }
  }
  if (enqueueReadyThread(vm, gt, releaseOnClaim)) {
    vm_notify_work(vm, false);
  } else if (releaseOnClaim) {
    releaseGlobalRunQueueSlot(&vm->globalQueue);
  }
  return 0;
}

int vm_init(struct VM *vm, int workerCount) {
  if (vm == NULL || workerCount <= 0 || workerCount > MAX_WORKERS) {
    errno = EINVAL;
    return -1;
  }

  vm->workerCount = workerCount;
  vm->freeFdWaiterHead = -1;
  vm->fdWatches = NULL;
  vm->fdWatchCapacity = 0;
  vm->fdWaiters = NULL;
  vm->fdWaiterCapacity = 0;
  vm->readableWaiterCount = 0;
  vm->unmanagedWaiterCount = 0;
  vm->nextFdValidationNs = 0;
  vm->workGeneration = 0;
  vm->parkedWorkers = 0;
  vm->notifiedWorkers = 0;
  vm->pollerNotified = false;
  vm->pollerHasWork = false;
  atomic_init(&vm->blockingPoller, false);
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

  vm->wakeFd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  int error = errno;
  if (vm->wakeFd == -1) {
    goto close_epoll;
  }
  struct epoll_event wake = {.events = EPOLLIN, .data.u64 = WAKE_EVENT};
  if (epoll_ctl(vm->epollFd, EPOLL_CTL_ADD, vm->wakeFd, &wake) != 0) {
    error = errno;
    goto close_wake;
  }

  if (initGlobalRunQueue(&vm->globalQueue, GLOBAL_RUN_QUEUE_CAPACITY) != 0) {
    error = errno;
    goto close_wake;
  }
  if (growFdWaiters(vm) != 0) {
    error = errno;
    goto destroy_global;
  }
  error = pthread_mutex_init(&vm->eventLock, NULL);
  if (error != 0) {
    goto free_waiters;
  }
  error = pthread_mutex_init(&vm->idleLock, NULL);
  if (error != 0) {
    goto destroy_event_lock;
  }
  error = pthread_cond_init(&vm->idleWorkers, NULL);
  if (error != 0) {
    goto destroy_idle_lock;
  }
  error = pthread_mutex_init(&vm->lifecycleLock, NULL);
  if (error != 0) {
    goto destroy_idle_workers;
  }
  error = pthread_cond_init(&vm->workersExited, NULL);
  if (error != 0) {
    goto destroy_lifecycle_lock;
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
destroy_lifecycle_lock:
  pthread_mutex_destroy(&vm->lifecycleLock);
destroy_idle_workers:
  pthread_cond_destroy(&vm->idleWorkers);
destroy_idle_lock:
  pthread_mutex_destroy(&vm->idleLock);
destroy_event_lock:
  pthread_mutex_destroy(&vm->eventLock);
free_waiters:
  free(vm->fdWaiters);
  vm->fdWaiters = NULL;
destroy_global:
  destroyGlobalRunQueue(&vm->globalQueue);
close_wake:
  close(vm->wakeFd);
  vm->wakeFd = -1;
close_epoll:
  close(vm->epollFd);
  vm->epollFd = -1;
  errno = error;
  return -1;
}

static int vm_admit_local(struct VM *vm, struct Worker *worker, struct GreenThread *gt) {
  if (reserveGlobalRunQueueSlot(&vm->globalQueue) != 0) {
    return errno;
  }
  // A thief can run and retire the task as soon as enqueue publishes the tail.
  atomic_fetch_add_explicit(&vm->activeThreadCount, 1, memory_order_relaxed);
  if (worker_enqueue(worker, gt) == 0) {
    return 0;
  }
  atomic_fetch_sub_explicit(&vm->activeThreadCount, 1, memory_order_relaxed);
  releaseGlobalRunQueueSlot(&vm->globalQueue);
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
    if (error == 0) {
      vm_notify_work(vm, false);
    }
  } else {
    pthread_mutex_lock(&vm->lifecycleLock);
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
    } else if (reserveGlobalRunQueueSlot(&vm->globalQueue) == 0) {
      atomic_fetch_add_explicit(&vm->activeThreadCount, 1, memory_order_relaxed);
      enqueueReservedGlobalRunQueue(&vm->globalQueue, gt, false);
      vm_notify_work(vm, false);
    } else {
      error = errno;
    }
    pthread_mutex_unlock(&vm->lifecycleLock);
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

  pthread_mutex_lock(&vm->lifecycleLock);
  if (vm->runState != VM_IDLE) {
    pthread_mutex_unlock(&vm->lifecycleLock);
    errno = EBUSY;
    return -1;
  }
  vm->runState = VM_STARTING;
  atomic_store_explicit(&vm->runError, 0, memory_order_relaxed);

  // Workers enter through lifecycleLock, after the startup outcome is known.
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
    pthread_cond_wait(&vm->workersExited, &vm->lifecycleLock);
  }
  pthread_mutex_unlock(&vm->lifecycleLock);

  for (int i = 0; i < started; i++) {
    int joinError = pthread_join(vm->workers[i].os_thread, NULL);
    if (error == 0) {
      error = joinError;
    }
  }
  if (error == 0) {
    error = atomic_load_explicit(&vm->runError, memory_order_relaxed);
  }

  pthread_mutex_lock(&vm->lifecycleLock);
  vm->runState = VM_IDLE;
  pthread_mutex_unlock(&vm->lifecycleLock);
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
      waiter->thread->parkSlotReserved = false;
    }
  }

  close(vm->wakeFd);
  vm->wakeFd = -1;
  close(vm->epollFd);
  vm->epollFd = -1;
  free(vm->fdWatches);
  vm->fdWatches = NULL;
  vm->fdWatchCapacity = 0;
  free(vm->fdWaiters);
  vm->fdWaiters = NULL;
  vm->fdWaiterCapacity = 0;
  vm->freeFdWaiterHead = -1;

  struct GreenThread *ready;
  while ((ready = dequeueGlobalRunQueue(&vm->globalQueue)) != NULL) {
    if (ready->vmOwned) {
      gt_destroy(ready);
    }
  }
  destroyGlobalRunQueue(&vm->globalQueue);
  pthread_cond_destroy(&vm->workersExited);
  pthread_mutex_destroy(&vm->lifecycleLock);
  pthread_cond_destroy(&vm->idleWorkers);
  pthread_mutex_destroy(&vm->idleLock);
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

  bool newSlot = !gt->vmOwned && !gt->parkSlotReserved;
  if (newSlot && vm_reserve_park_slot(vm, gt) != 0) {
    releaseFdWaiterLocked(vm, index);
    return -1;
  }

  struct FdWaiter *waiter = &vm->fdWaiters[index];
  struct FdWatch *watch = &vm->fdWatches[fd];
  waiter->fd = fd;
  waiter->events = EPOLLIN | EPOLLONESHOT;
  waiter->ownsFd = ownsFd;
  waiter->generation++;
  struct epoll_event event = fdWaiterEvent(waiter, index);
  int operation = watch->disabled ? EPOLL_CTL_MOD : EPOLL_CTL_ADD;
  if (epoll_ctl(vm->epollFd, operation, fd, &event) != 0) {
    releaseFdWaiterLocked(vm, index);
    if (newSlot) {
      releaseParkSlot(vm, gt);
    }
    return -1;
  }

  waiter->active = 1;
  waiter->thread = gt;
  watch->disabled = false;
  watch->waiterIndex = index;
  gt->waiterIndex = index;
  gt->waitError = 0;
  gt->state = WAITING;
  bool firstUnmanaged = false;
  if (!ownsFd) {
    vm->readableWaiterCount++;
    if (!watch->managed) {
      firstUnmanaged = vm->unmanagedWaiterCount++ == 0;
    }
  }
  int previous = atomic_fetch_add_explicit(&vm->eventWaiterCount, 1, memory_order_release);
  if (previous == 0 || firstUnmanaged) {
    pthread_mutex_lock(&vm->idleLock);
    if (!atomic_load_explicit(&vm->blockingPoller, memory_order_relaxed)) {
      signalParkedWorkersLocked(vm, 1);
    } else if (firstUnmanaged) {
      // A poller waiting indefinitely must start checking for raw closes.
      wakeBlockingPollerLocked(vm, false);
    }
    pthread_mutex_unlock(&vm->idleLock);
  }
  return 0;
}

static bool fdRegistrationGone(int error) {
  return error == EBADF || error == ENOENT || error == EPERM;
}

enum FdDetachMode { FD_REMOVE, FD_ALREADY_GONE, FD_KEEP_DISABLED };

static struct GreenThread *detachFdWaiterLocked(struct VM *vm, int index,
                                               enum FdDetachMode mode, int error) {
  struct FdWaiter *waiter = &vm->fdWaiters[index];
  struct GreenThread *gt = waiter->thread;
  int fd = waiter->fd;
  struct FdWatch *watch = &vm->fdWatches[fd];
  assert(watch->waiterIndex == index);

  if (mode == FD_REMOVE && epoll_ctl(vm->epollFd, EPOLL_CTL_DEL, fd, NULL) != 0 &&
      error == 0 && !waiter->ownsFd) {
    error = fdRegistrationGone(errno) ? EBADF : errno;
  }
  if (waiter->ownsFd) {
    close(fd);
  } else {
    vm->readableWaiterCount--;
    if (!watch->managed) {
      vm->unmanagedWaiterCount--;
    }
  }
  watch->waiterIndex = -1;
  watch->disabled = mode == FD_KEEP_DISABLED;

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
  struct GreenThread *gt = detachFdWaiterLocked(vm, index, FD_ALREADY_GONE, EBADF);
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
  struct FdWatch *watch = findFdWatchLocked(vm, timerFd);
  if (watch != NULL) {
    int previous = watch->waiterIndex;
    if (previous != -1 && !vm->fdWaiters[previous].ownsFd) {
      struct GreenThread *stale = detachFdWaiterLocked(vm, previous, FD_ALREADY_GONE, EBADF);
      vm_complete_park(vm, stale);
    }
    *watch = (struct FdWatch){.waiterIndex = -1};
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
  struct FdWatch *watch = findFdWatchLocked(vm, fd);
  int previous = watch == NULL ? -1 : watch->waiterIndex;
  int result = -1;
  if (previous != -1 &&
      (watch->managed || vm->fdWaiters[previous].ownsFd ||
       validateReadableWaiterLocked(vm, previous))) {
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
    detachFdWaiterLocked(vm, gt->waiterIndex, FD_REMOVE, 0);
  }
  // Readiness may have arrived, but this context was never saved.
  atomic_store_explicit(&gt->parkHandoff, true, memory_order_relaxed);
  gt->state = RUNNING;
  releaseParkSlot(vm, gt);
  pthread_mutex_unlock(&vm->eventLock);
}

int vm_manage_fd(struct VM *vm, int fd) {
  if (fd < 0) {
    errno = EBADF;
    return -1;
  }
  if (vm == NULL) {
    errno = EINVAL;
    return -1;
  }

  pthread_mutex_lock(&vm->eventLock);
  int result = -1;
  if (fcntl(fd, F_GETFD) != -1 && ensureFdTableCapacity(vm, fd) == 0) {
    struct FdWatch *watch = &vm->fdWatches[fd];
    if (watch->waiterIndex != -1 && !watch->managed) {
      errno = EBUSY;
    } else {
      watch->managed = true;
      result = 0;
    }
  }
  pthread_mutex_unlock(&vm->eventLock);
  return result;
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
  struct FdWatch *watch = findFdWatchLocked(vm, fd);
  int index = watch == NULL ? -1 : watch->waiterIndex;
  struct GreenThread *gt = NULL;
  if (index != -1) {
    if (vm->fdWaiters[index].ownsFd) {
      pthread_mutex_unlock(&vm->eventLock);
      errno = EBADF;
      return -1;
    }
    gt = detachFdWaiterLocked(vm, index, FD_REMOVE, EBADF);
  } else if (watch != NULL && watch->disabled) {
    epoll_ctl(vm->epollFd, EPOLL_CTL_DEL, fd, NULL);
  }
  if (watch != NULL) {
    *watch = (struct FdWatch){.waiterIndex = -1};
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
  if (vm->unmanagedWaiterCount == 0) {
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
  vm->nextFdValidationNs = nowNs + FD_VALIDATION_INTERVAL_MS * UINT64_C(1000000);
  for (int i = 0; i < vm->fdWaiterCapacity; i++) {
    struct FdWaiter *waiter = &vm->fdWaiters[i];
    if (waiter->active && !waiter->ownsFd && !vm->fdWatches[waiter->fd].managed) {
      validateReadableWaiterLocked(vm, i);
    }
  }
}

enum EventPollMode { EVENTS_NONBLOCKING, EVENTS_BLOCKING };

static int processEvents(struct VM *vm, enum EventPollMode mode) {
  int timeout = 0;
  if (mode == EVENTS_BLOCKING) {
    // Leave eventLock available for FD registration and close while waiting.
    pthread_mutex_lock(&vm->eventLock);
    timeout = vm->unmanagedWaiterCount > 0 ? FD_VALIDATION_INTERVAL_MS : -1;
    pthread_mutex_unlock(&vm->eventLock);
  } else if (pthread_mutex_trylock(&vm->eventLock) != 0) {
    return 0;
  }

  struct epoll_event events[MAX_EVENT_WAITERS];
  int readyCount = epoll_wait(vm->epollFd, events, MAX_EVENT_WAITERS, timeout);
  if (mode == EVENTS_BLOCKING) {
    if (readyCount < 0 && errno != EINTR) {
      int error = errno;
      int expected = 0;
      atomic_compare_exchange_strong_explicit(&vm->runError, &expected, error,
                                              memory_order_relaxed, memory_order_relaxed);
      return -1;
    }
    pthread_mutex_lock(&vm->eventLock);
  }

  int queued = 0;
  for (int i = 0; i < readyCount; i++) {
    uint64_t event = events[i].data.u64;
    if (event == WAKE_EVENT) {
      continue;
    }
    uint32_t index = (uint32_t)event;
    uint32_t generation = (uint32_t)(event >> 32);
    if (index >= (uint32_t)vm->fdWaiterCapacity || !vm->fdWaiters[index].active ||
        vm->fdWaiters[index].generation != generation) {
      continue;
    }
    // Managed watches are never rearmed by raw-close validation.
    bool managed = vm->fdWatches[vm->fdWaiters[index].fd].managed;
    struct GreenThread *gt = detachFdWaiterLocked(vm, (int)index,
                                                 managed ? FD_KEEP_DISABLED : FD_REMOVE, 0);
    queued += completePark(vm, gt);
  }
  // Linux can remove a raw-closed descriptor without reporting readiness.
  validateClosedFdsLocked(vm);
  pthread_mutex_unlock(&vm->eventLock);
  return queued;
}

void vm_process_events(struct VM *vm) {
  if (vm == NULL || atomic_load_explicit(&vm->eventWaiterCount, memory_order_acquire) == 0 ||
      atomic_load_explicit(&vm->blockingPoller, memory_order_relaxed)) {
    return;
  }
  int queued = processEvents(vm, EVENTS_NONBLOCKING);
  if (queued > 0) {
    notifyReadyWork(vm, queued);
  }
}

uint64_t vm_work_generation(struct VM *vm) {
  pthread_mutex_lock(&vm->idleLock);
  uint64_t generation = vm->workGeneration;
  pthread_mutex_unlock(&vm->idleLock);
  return generation;
}

static void drainPollerNotificationLocked(struct VM *vm) {
  if (vm->pollerNotified) {
    eventfd_t value;
    while (eventfd_read(vm->wakeFd, &value) == -1 && errno == EINTR) {
    }
    vm->pollerNotified = false;
  }
}

bool vm_wait_for_work(struct VM *vm, uint64_t generation) {
  pthread_mutex_lock(&vm->idleLock);
  // Publishers increment the generation after putting work on a queue.
  if (vm->workGeneration != generation) {
    pthread_mutex_unlock(&vm->idleLock);
    return false;
  }
  if (atomic_load_explicit(&vm->blockingPoller, memory_order_relaxed)) {
    vm->parkedWorkers++;
    pthread_cond_wait(&vm->idleWorkers, &vm->idleLock);
    vm->parkedWorkers--;
    if (vm->notifiedWorkers > 0) {
      vm->notifiedWorkers--;
    }
    bool needsPoller = !atomic_load_explicit(&vm->blockingPoller, memory_order_relaxed);
    pthread_mutex_unlock(&vm->idleLock);
    return needsPoller;
  }

  atomic_store_explicit(&vm->blockingPoller, true, memory_order_relaxed);
  pthread_mutex_unlock(&vm->idleLock);
  for (;;) {
    int queued = processEvents(vm, EVENTS_BLOCKING);
    pthread_mutex_lock(&vm->idleLock);
    drainPollerNotificationLocked(vm);
    if (queued > 0) {
      vm->workGeneration++;
    }
    int available = vm->parkedWorkers - vm->notifiedWorkers;
    if (queued >= 0 && queued <= available && !vm->pollerHasWork) {
      // Keep polling when idle peers can run the whole batch.
      signalParkedWorkersLocked(vm, queued);
      pthread_mutex_unlock(&vm->idleLock);
      continue;
    }

    vm->pollerHasWork = false;
    atomic_store_explicit(&vm->blockingPoller, false, memory_order_relaxed);
    // The poller can run one ready thread. An idle peer can take over I/O.
    int peers = queued - 1;
    if (peers < 1 && atomic_load_explicit(&vm->eventWaiterCount, memory_order_acquire) > 0) {
      peers = 1;
    }
    signalParkedWorkersLocked(vm, peers);
    pthread_mutex_unlock(&vm->idleLock);
    return false;
  }
}

void vm_handoff_poller(struct VM *vm) {
  pthread_mutex_lock(&vm->idleLock);
  if (!atomic_load_explicit(&vm->blockingPoller, memory_order_relaxed) &&
      atomic_load_explicit(&vm->eventWaiterCount, memory_order_acquire) > 0) {
    signalParkedWorkersLocked(vm, 1);
  }
  pthread_mutex_unlock(&vm->idleLock);
}
