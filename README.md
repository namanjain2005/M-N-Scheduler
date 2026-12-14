# M:N Scheduler

Small C playground for learning how green threads and runtime schedulers work.

Current milestone: cooperative M:N scheduling with atomic per-worker
deques, half-queue stealing, and scheduler-managed event waits.

```sh
make run
```

## Project layout

- `app/` contains the runnable demo.
- `src/` and `include/mnscheduler/` contain the runtime implementation and public headers.
- `tests/` and `benchmarks/` contain correctness checks and performance drivers.
- `docs/` contains design notes and benchmark reports.
- `tools/` contains profiling scripts and the FlameGraph submodule. Initialize it with `git submodule update --init --recursive` before generating flame graphs.
- `build/` holds generated binaries, object files, and profiling output. Remove it with `make clean`.
- `artifacts/` preserves profiling and build outputs generated before this layout change.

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

See [Scheduler correctness arguments](docs/scheduler-correctness.md) for
proofs of queue publication, single claims, park/wake handoff, and shutdown
admission.

See [Single-task versus half-queue stealing](docs/steal-benchmark.md) for
wall time and victim-queue transfer counts on balanced and concentrated work.

## Comparison with pthreads

See [Runtime comparison with pthreads](docs/pthread-comparison.md) for
current measurements against the previous VM queue lock, a pthread pool,
and one pthread per job. The report covers CPU scaling, tiny jobs, sleeps,
and yields, with commands to reproduce the results.

### Earlier measurements

Measurements were taken at runtime commit `23bf278` on a Linux x86-64 machine
with an Intel Core i3-3120M (two physical cores, four logical CPUs).
These are median wall times from nine runs with GCC 16.2.1 and `-O2`.
Timing includes worker startup, task execution, joins, and VM teardown.

| Workload | Green threads, 4 workers | Pthread pool, 4 workers | One pthread per task |
| --- | ---: | ---: | ---: |
| 32 CPU-heavy jobs | 141.65 ms | 146.58 ms | 142.20 ms |
| 256 tiny CPU jobs | 3.13 ms | 0.28 ms | 13.48 ms |
| 192 independent 20 ms sleeps | 38.05 ms | 966.30 ms | 27.37 ms |

The comparison used separate processes and matched work across implementations.
Each CPU-heavy job ran six million xorshift64 iterations, and each tiny job ran
128. The CPU results were checked across all runs. The pthread pool assigned
jobs round-robin to four native workers. Both pthread variants used blocking
`nanosleep()`, and every sleep was checked against its requested duration.

- **CPU-heavy work scaled similarly.** With 1, 2, and 4 workers, elapsed times
  were 467, 235, and 142 ms for green threads and 467, 234, and 147 ms for the
  pthread pool. The two-worker runs used separate physical cores.
- **A pthread pool was fastest for tiny jobs.** It reused four native workers
  and ran each job directly. Green threads set up a stack and saved context
  for each job.
- **Parking let four workers overlap 192 sleeps.** Four blocking pthread
  workers processed the sleeps in 48 waves. One pthread per task had the
  shortest wall time, while green threads used about 9 ms of total CPU time
  versus 20 ms. Peak virtual address space was 303 MiB for green threads and
  1,539 MiB for one pthread per task. Peak resident memory was about 3.1 MiB
  for both.
- **Dedicated pthreads were faster at pipe handoffs.** For 1,000 checked
  one-byte round trips with two physical cores available, two green workers
  took 15.58 ms and two pthreads took 9.59 ms. The green tasks used
  `gt_read()` on nonblocking pipes, and the pthreads used blocking `read()`.

Linux preempts native pthreads. A green thread gives its worker back by
yielding, parking through a runtime API, or returning. A blocking syscall
inside a green thread occupies its OS worker, just as it occupies a worker
in a pthread pool.
