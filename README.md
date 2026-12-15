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

For long-lived sockets, call `vm_manage_fd(&vm, fd)` before the first wait to
opt in to epoll registration reuse. After a readiness event, the VM keeps the
disabled one-shot registration and rearms it on the next parked read. While
the VM exists, close an opted-in fd through `gt_close()` in that VM or
`vm_close_fd(&vm, fd)`. Close through the VM before replacing the fd number.
`vm_destroy()` releases the registrations and the caller retains ownership of
the open descriptors.

`vm_spawn()` accepts work before a run and while the VM is active. Each
admitted task reserves one of the VM's 16,384 global ready slots until it
finishes. Spawn returns `EAGAIN` if that budget or the target local deque
is full. A submission that races with shutdown gets `ESHUTDOWN` once the
VM stops accepting work for that run. After `vm_run()` returns, submissions
can prepare the next run. Call `vm_destroy()` once the run and submissions
have finished.

Run `make test` on Linux for the scheduler tests and the deterministic deque
and VM probes. The [scheduler correctness arguments](docs/scheduler-correctness.md)
state each invariant, explain why it holds, and link to the checks that
exercise it.

See [Single-task versus half-queue stealing](docs/steal-benchmark.md) for
wall time and victim-queue transfer counts on balanced and concentrated work.

## Concurrency benchmarks

Run `make bench-scaling` on Linux for five shuffled trials per configuration.
The target writes raw samples and a median summary to `build/benchmarks/scaling/`.
With Matplotlib installed in the selected Python environment, it also writes
`fibonacci-scaling.png` and `io-scaling.png`.

- **Fibonacci DFS** computes the same `F(40)` as a serial DFS and as 64 fixed
  DFS subtrees split at depth six. The parallel runs schedule them on 1, 2, 4, 8, and 16
  native workers in either runtime and verify every result. Speedup uses the
  serial DFS wall time as its baseline. This benchmark binary supports up to
  32 native workers. Counts above the host's logical CPU count measure
  oversubscription.
- **I/O** sends 512 one-byte requests through local socket pairs, with up to
  1, 2, 4, 8, 16, 32, or 64 requests in flight. The same responder echoes each
  request after a 2 ms timer. Green clients use four scheduler workers and
  park on socket reads. Pthread clients use one blocking thread per lane.
  The results include throughput, per-run p95 latency, process CPU time
  including the responder, and the peak number of requests awaiting a reply.

Both parallel runtimes time worker startup, execution, and cleanup. The I/O
timer starts after the sockets and timers have been created. Customize the
sweeps with `SCALING_ARGS` and select Python with `PYTHON`, for example
`make bench-scaling SCALING_ARGS='--fib-workers 1 2 4 8 --concurrency 1 8 32'`.

Use `green-managed` to measure registration reuse with the scaling benchmark.
These commands use four workers, 256 socket lanes, a 2 ms reply delay, and
16,384 CPU iterations per reply.

```sh
make build/bin/scaling_benchmark
./build/bin/scaling_benchmark io green         16384 256 2 4 16384
./build/bin/scaling_benchmark io green-managed 16384 256 2 4 16384
./build/bin/scaling_benchmark io reactor       16384 256 2 4 16384
```

Pass `--baseline PATH` to compare two scheduler builds in the same shuffled
rounds. Build both binaries with the same version of
`benchmarks/scaling_benchmark.c` and the same compiler flags, then pass the
baseline binary alongside the current one.

### Reproduce the I/O graphs and compare scheduler variants

Run the complete I/O sweep on Linux with the default request counts of 512,
8,192, 32,768, and 100,000, lane counts of 64, 128, 192, and 256, and one and
four green workers. Each case runs once as a warm-up and seven times for
measurement. The default pthread reference uses one pthread per lane.

```sh
./benchmarks/run_io_ablation.sh
```

The script interleaves variants and workloads in seeded, shuffled rounds.
It saves `samples.csv`, `summary.csv`, the benchmark binaries, and `run.json`
with build inputs and CPU affinity under `build/benchmarks/io-ablation/`.
Set `PYTHON` to an interpreter with Matplotlib to also generate overview and
full-grid PNGs and a PDF. The script prints the output directory.

Pass a source checkout or an executable built with the current scaling
driver as `--variant NAME=PATH`. Source variants are built with the same
benchmark driver and compiler flags as the current scheduler. Repeat the
flag to compare more variants. Change one runtime setting at a time to
attribute the difference to that setting.

```sh
./benchmarks/run_io_ablation.sh \
  --variant old=/path/to/old-checkout \
  --requests 8192 32768 --lanes 64 128 --workers 1 4 --delay-ms 1 2 \
  --repeats 5 --cpus 0-3
```

Run `./benchmarks/run_io_ablation.sh --help` for output, warm-up, seed, timeout,
and pthread options. Select CPUs available on the benchmark host. To redraw
from saved results, run `python3 benchmarks/plot_io_ablation.py /path/to/summary.csv`
with Matplotlib available.

For mixed I/O and CPU workloads, add `--cpu-rounds` to vary the work per
reply and `--reactors` to include native epoll client threads. See the
[mixed-load benchmark](docs/io-cpu-ablation.md) for the one-thread and
equal-thread comparisons, the measured results, and the commands to
reproduce them.

### Results on an Intel Core i3-3120M

Linux x86-64, two physical cores and four logical CPUs, GCC 16.2.1 with
`-O2`. Runs used CPUs 0–3. Each run sent 100,000 requests over local sockets
with a 2 ms reply delay. The values below are medians from seven shuffled
trials per case after one warm-up. Pthreads used one blocking thread per lane.

| Concurrent lanes | Green, 1 worker (req/s) | Green, 4 workers (req/s) | Pthreads (req/s) |
| ---: | ---: | ---: | ---: |
| 64 | 29,478 | 29,410 | 30,036 |
| 128 | 57,391 | 53,006 | 55,970 |
| 192 | 79,146 | 69,847 | 72,203 |
| 256 | 86,656 | 77,924 | 75,729 |

At 256 lanes, wall time includes worker startup and cleanup. CPU time per
request includes the responder.

| Runtime | Wall time (s) | Request p95 (ms) | Process CPU (µs/request) |
| --- | ---: | ---: | ---: |
| Green, 1 worker | 1.154 | 3.963 | 22.097 |
| Green, 4 workers | 1.283 | 3.958 | 32.561 |
| Pthreads, 256 threads | 1.321 | 4.046 | 26.083 |

The CPU-bound Fibonacci run on the same host took 303.00 ms with serial
DFS, 144.42 ms with four green workers, and 141.55 ms with a four-thread
pthread pool. These are medians of 15 runs of F(40).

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
