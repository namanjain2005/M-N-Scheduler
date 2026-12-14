# Runtime comparison with pthreads

The scheduler runs many green threads on a fixed set of pthread workers.
Each green thread has its own stack. It returns to the scheduler by
yielding, parking through a runtime API, or finishing. Native pthreads
have kernel scheduled contexts. The kernel can preempt them, and a
blocking syscall suspends the calling pthread.

| Behavior | Green scheduler | Pthreads |
| --- | --- | --- |
| CPU work | One running green thread per available worker. Idle workers can steal from peer deques. | Each runnable pthread can use a CPU. A pool can reuse the same pthread for many jobs. |
| Yield | A green task saves its context and returns to its worker's scheduler. The task can later run on a different worker. | `sched_yield()` asks the kernel scheduler to yield the CPU. It can return to the same pthread without another job running. |
| Wait | The runtime parks the green task and keeps its worker available. The VM uses epoll and timerfds. | A blocking wait suspends that pthread. In a fixed pool, it occupies a pool slot until it returns. |
| Shared work | The local Chase–Lev deques use atomics. External submissions and event wakeups go through the shared queue under a mutex. | A pool defines its own submission policy. The comparison pool below uses a static assignment and has no queue operations during dispatch. |

## Measurements

Linux x86-64, Intel Core i3-3120M, 2 physical cores with 4 logical CPUs,
GCC 16.2.1 with `-O2`. The one-worker run used CPU 0, the two-worker run
used CPUs 0 and 2 on separate physical cores, and the four-worker runs
used CPUs 0–3. Each cell is the median wall time in milliseconds across
15 runs. Brackets give the first and third quartiles. The driver used
separate processes, shuffled the cases in each round, and checked that
all jobs finished and checksums matched across the implementations.

| Workload | Workers | Green with old queue lock | Green with atomic local deques | Pthread pool | One pthread per job |
| --- | ---: | ---: | ---: | ---: | ---: |
| 32 CPU-heavy jobs | 1 | 505.897 [505.526, 506.497] | 505.608 [505.353, 505.923] | 505.302 [504.760, 506.047] | |
| 32 CPU-heavy jobs | 2 | 254.549 [254.101, 255.885] | 254.143 [253.947, 254.673] | 252.657 [252.554, 252.887] | |
| 32 CPU-heavy jobs | 4 | 152.221 [149.806, 153.332] | 150.443 [148.230, 153.735] | 149.328 [147.178, 156.312] | 146.723 [146.121, 148.365] |
| 256 tiny CPU jobs | 4 | 3.046 [2.993, 3.090] | 3.098 [2.995, 3.151] | 0.265 [0.257, 0.289] | 13.696 [13.526, 14.091] |
| 128 independent 10 ms sleeps | 4 | 26.232 [24.794, 28.653] | 25.900 [24.571, 28.086] | 324.335 [324.202, 324.434] | 15.235 [15.149, 15.312] |
| 32 jobs, 1,000 yields each | 4 | 21.783 [21.404, 22.436] | 19.011 [18.636, 19.248] | 12.253 [11.056, 15.985] | 21.948 [20.213, 25.304] |

The four-worker setting applies to the green modes and the pool. In the
last column each job gets its own pthread, pinned to the same four CPUs.

- **Tiny CPU jobs show the largest cost versus a pool.** The pool finishes
  about 12 times faster than the new green runtime. It calls each job
  directly on a reused native thread. The green runtime allocates a stack
  and creates and switches to a context per job.
- **Parked sleeps overlap across four green workers.** The blocking pool
  works through 32 waves of four jobs. A pthread per job overlaps more
  readily in this case and had the shortest median.
- **The yield workload shows the clearest gain over the old runtime.**
  Median wall time dropped about 13%, from 21.783 to 19.011 ms. The
  green-to-green comparison measures the whole local deque change,
  including the change to batch claims. The pthread yield timings use
  a different scheduling operation, as described above.
- **CPU-heavy work scales similarly for the green runtime and pool.** From
  one to four workers, the current green runtime improved by about 3.36×
  and the pool by about 3.38×. The old and new green quartile ranges
  overlap for CPU and sleep workloads.

Each CPU-heavy job runs six million xorshift64 iterations. Each tiny job
runs 128. The sleep driver verifies each requested delay against a
monotonic clock. Timing includes creating and joining native workers,
allocating green contexts, dispatching jobs, and destroying the VM.
The job argument array is allocated and initialized before timing.

## Reproduce

Use the [comparison driver](../benchmarks/pthread_comparison.c) from the
repository root. This builds the same driver against the previous
runtime at `112f2b0` and the current runtime sources, then runs the 330
samples. Adjust the CPU mapping to match physical cores on another host.

```bash
set -euo pipefail
work=$(mktemp -d /tmp/mnscheduler-pthreads.XXXXXX) &&
mkdir "$work/base" "$work/local" &&
git archive 112f2b0 | tar -x -C "$work/base" &&
mkdir -p "$work/base/include/mnscheduler" &&
cp "$work/base"/{GreenThread,RunQueue,VM,Worker}.h "$work/base/include/mnscheduler/" &&
mkdir -p "$work/local/include/mnscheduler" &&
cp src/*.c "$work/local/" &&
cp include/mnscheduler/*.h "$work/local/include/mnscheduler/" &&
for version in base local; do
    runtime=("$work/$version"/{GreenThread,RunQueue,VM,Worker}.c)
    if [[ "$version" == local ]]; then
        runtime+=("$work/$version/GlobalRunQueue.c")
    fi
    gcc -O2 -std=gnu11 -pthread -I "$work/$version" -I "$work/$version/include" benchmarks/pthread_comparison.c \
        "${runtime[@]}" -o "$work/$version/comparison" || exit
done &&
printf '%s\n' "$work" &&
python3 - "$work" <<'PY'
import random, statistics, subprocess, sys

work = sys.argv[1]
matrix = [
    ("cpu-heavy", "cpu", 32, 6_000_000, n) for n in (1, 2, 4)
] + [
    ("cpu-tiny", "cpu", 256, 128, 4),
    ("sleep", "sleep", 128, 10, 4),
    ("yield", "yield", 32, 1000, 4),
]
cases = {}
checksums = {}
randomizer = random.Random(688)
for _ in range(15):
    order = [
        (case, label, version, mode)
        for case in matrix
        for label, version, mode in [
            ("green-locked", "base", "green"),
            ("green-local", "local", "green"),
            ("pool", "local", "pool"),
            ("pthread", "local", "pthread"),
        ]
        if mode != "pthread" or case[4] == 4
    ]
    randomizer.shuffle(order)
    for (name, workload, jobs, amount, workers), label, version, mode in order:
        cpus = {1: "0", 2: "0,2", 4: "0-3"}[workers]
        output = subprocess.check_output([
            "taskset", "-c", cpus, f"{work}/{version}/comparison", mode,
            workload, str(jobs), str(amount), str(workers),
        ], text=True, timeout=15)
        data = dict(item.split("=") for item in output.split())
        key = (name, workers)
        checksum = data["checksum"]
        if checksums.setdefault(key, checksum) != checksum:
            raise ValueError((key, label, checksum, checksums[key]))
        cases.setdefault((name, workers, label), []).append(float(data["elapsed_ms"]))

for (name, workers, label), runs in sorted(cases.items()):
    q1, _, q3 = statistics.quantiles(runs, n=4, method="inclusive")
    print(f"{name:10} {workers} {label:13} {statistics.median(runs):8.3f} [{q1:.3f}, {q3:.3f}]")
print(f"{sum(map(len, cases.values()))} runs")
PY
```
