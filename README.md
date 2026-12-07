# M:N Scheduler

Small C playground for learning how green threads and runtime schedulers work.

Current milestone: cooperative M:N scheduling with per-worker queues, simple
work stealing, and scheduler-managed event waits.

```sh
make run
```

The demo starts four OS worker threads and runs a simulated crawler:

- a coordinator spawns many fetch and fake-network green threads
- fake-network threads sleep with `gt_sleep_ms()` before writing to pipes
- fetch threads call `gt_read()` on nonblocking pipe fds and park until readable
- fetches then fan out CPU parse tasks, which workers can steal from each other

The example intentionally does not call `gt_yield()`. Real green-thread programs
usually give control back to the scheduler by waiting on time, I/O readiness, a
channel, a mutex, or another runtime event. In this toy runtime the event APIs
are:

```c
void gt_sleep_ms(int milliseconds);
int gt_wait_readable(int fd);
ssize_t gt_read(int fd, void* buffer, size_t size);
int gt_close(int fd);
```

`gt_read()` retries interrupted reads and parks the current green thread when a
nonblocking fd returns `EAGAIN`/`EWOULDBLOCK`.

Use `gt_close()` inside a green thread or `vm_close_fd()` from an external
thread to close a watched fd and immediately deliver `EBADF` to its waiter.
The scheduler also checks for descriptors closed or replaced through raw
system calls. Coordinate close with other users of the fd number if it can be
reused before they finish.

`vm_spawn()` accepts work before a run and while the VM is active. A submission
that races with shutdown returns `-1` with `errno == ESHUTDOWN` once the VM
stops accepting work for that run. After `vm_run()` returns, submissions can
prepare the next run. Call `vm_destroy()` once the run and submissions have
finished.
