# I/O and CPU work per request

This benchmark compares green workers, native epoll reactors, and blocking
pthreads on the same workload. Varying the CPU work per reply shows when
additional client threads help and how much throughput the native reactor
gets with the same thread budget.

## Workload

Each run sends 32,768 one-byte requests through 256 local socket pairs. Each
lane allows one request in flight. A separate responder uses the same
2 ms reply timer in every mode. The load is closed-loop, so a lane sends its
next request after processing the previous reply.

| Client mode | How it runs |
| --- | --- |
| Green | One green thread per lane on the selected number of scheduler workers. The thread parks on a nonblocking read when it needs to wait. |
| Native epoll | One nonblocking event loop per client thread. The client divides lanes across the loops and registers each socket once for the run. |
| Blocking pthreads | One native thread per lane, using a blocking socket read. |

After validating each reply, the client runs the selected number of xorshift64
iterations, starting from a deterministic state for each lane. The runner
checks that all modes produce the same checksum for a given workload.
Zero iterations gives the I/O-only case. The iteration count measures
work performed, independent of the host's CPU frequency.

The single reactor runs on the calling thread. With multiple reactors,
each lane shard runs on its own pthread. The separate responder runs on a
pthread in every mode.

Request p95 measures from send through reply validation and CPU work. Wall
time includes starting and joining the client threads and responder. Process
CPU includes all client threads and the responder.

## Reproduce

Use `--reactors` to select native epoll client thread counts and `--cpu-rounds`
to set the work per reply. This command includes the blocking pthread
reference and runs the wider worker sweep.

```sh
./benchmarks/run_io_ablation.sh \
  --requests 32768 --lanes 256 --delay-ms 2 \
  --workers 1 2 4 --reactors 1 --cpu-rounds 0 4096 16384 \
  --repeats 9 --cpus 0-3
```

Use four client threads in both modes for the matched comparison.

```sh
./benchmarks/run_io_ablation.sh \
  --requests 32768 --lanes 256 --delay-ms 2 \
  --workers 4 --reactors 4 --cpu-rounds 0 16384 \
  --no-pthread --repeats 7 --cpus 0-3
```

Select CPUs available on the benchmark host. Cases run in shuffled rounds
with one warm-up round. Each run directory contains raw samples, median
and quartile summaries, the binaries, and run metadata. Set `PYTHON` to
an interpreter with Matplotlib to generate the CPU-work graph and PDF.
To include an older scheduler revision in a CPU-work comparison, pass its
source checkout with `--variant NAME=PATH` so the runner builds it with
the current benchmark driver.

## Results on an Intel Core i3-3120M

Linux x86-64, two physical cores and four logical CPUs, GCC 16.2.1 with
`-O2`, and affinity to CPUs 0–3. Each entry below is median throughput
in requests per second over nine measured runs.

| CPU iterations per reply | Native epoll, 1 thread | Green, 1 worker | Green, 2 workers | Green, 4 workers | Blocking pthreads, 256 threads |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 96,102 | 85,590 | 82,207 | 77,619 | 74,364 |
| 4,096 | 64,835 | 43,148 | 64,695 | 71,684 | 62,457 |
| 16,384 | 20,430 | 17,453 | 30,904 | 40,167 | 40,433 |

One green worker led the green configurations on I/O alone. At 16,384
iterations, four green workers processed more than twice as many requests
per second as one green worker.

The matched comparison below used four client threads on each side and seven
measured runs per case.

| CPU iterations per reply | Client mode | Throughput (req/s) | Request p95 (ms) | Process CPU (µs/request) |
| ---: | --- | ---: | ---: | ---: |
| 0 | Four native epoll threads | 97,451 | 2.87 | 15.72 |
| 0 | Four green workers | 79,485 | 3.89 | 32.39 |
| 16,384 | Four native epoll threads | 45,799 | 8.96 | 74.04 |
| 16,384 | Four green workers | 39,909 | 7.99 | 90.08 |

At the heavier setting, the native reactor had higher throughput while the
green workers had lower p95 completion latency. The reactor keeps FDs
registered for the run. The green I/O path adds and removes registrations
around parked reads, so the comparison includes both registration costs and
scheduler costs. [Green I/O registration path](../src/VM.c#L456)
