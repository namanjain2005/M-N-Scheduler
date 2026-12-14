# Single-task versus half-queue stealing

Half-queue stealing reduced successful victim-queue transfers by about 26–35×
when all work started on one worker. Median wall times were close in the
workloads below. Both builds acquire the VM's `queueLock` on each dispatch.
[Worker.c](../src/Worker.c#L139)

## Setup

The single-task baseline was `948061e`. The half-steal implementation was
`aabe388`. Both used the same [benchmark driver](../benchmarks/steal_benchmark.c),
GCC 16.2.1 with `-O2`, and four workers on an Intel Core i3-3120M pinned to its
four logical CPUs across two physical cores.

- **Balanced.** Submit 512 jobs round-robin across the four local queues
  before the workers start.
- **Concentrated.** Submit all 512 jobs to worker 0 before the workers start.
- **Job size.** Each job runs either zero or 50,000 xorshift64 iterations and
  records the worker that completed it. Completion counts and checksums were
  verified in every timed run.

Timing starts after submission and spans `vm_run()`, including worker
startup, dispatch, and joins. The table gives medians and interquartile ranges
from 31 runs per case, in shuffled order.

## Wall time

| Initial layout | Iterations per job | Single-task steal | Half-queue steal |
| --- | ---: | ---: | ---: |
| Balanced | 0 | 2.139 ms (2.103–2.183) | 2.143 ms (2.097–2.208) |
| Concentrated | 0 | 2.190 ms (2.133–2.226) | 2.109 ms (2.073–2.221) |
| Balanced | 50,000 | 22.017 ms (21.609–22.720) | 22.036 ms (21.798–22.840) |
| Concentrated | 50,000 | 22.085 ms (21.829–22.805) | 22.243 ms (21.979–22.829) |

All four interquartile ranges overlap between implementations. For these job
sizes, the measurements show a much larger change in transfer count than in
wall time.

## Successful victim-queue transfers

Separate instrumented runs counted each successful return from
`worker_steal_from_other()`. One batch counts as one transfer, regardless of
its size. The counter was updated under the existing queue lock and read
after all workers joined. These are medians and full ranges from 31
concentrated runs per case. [Worker.c](../src/Worker.c#L139)

| Iterations per job | Single-task steal | Half-queue steal |
| ---: | ---: | ---: |
| 0 | 383 (275–451) | 15 (8–30) |
| 50,000 | 382 (369–430) | 11 (6–27) |

## Reproduce the wall-time comparison

Run from the repo root in Bash. Adjust the CPU list for the machine under
test.

```bash
work=$(mktemp -d)
mkdir "$work/single" "$work/half"
runtime=(GreenThread.c GreenThread.h RunQueue.c RunQueue.h VM.c VM.h Worker.c Worker.h)
git archive 948061e -- "${runtime[@]}" | tar -x -C "$work/single"
git archive aabe388 -- "${runtime[@]}" | tar -x -C "$work/half"

for version in single half; do
    mkdir -p "$work/$version/include/mnscheduler"
    cp "$work/$version"/{GreenThread,RunQueue,VM,Worker}.h "$work/$version/include/mnscheduler/"
    gcc -O2 -std=gnu11 -pthread -I "$work/$version" -I "$work/$version/include" benchmarks/steal_benchmark.c \
        "$work/$version"/{GreenThread,RunQueue,VM,Worker}.c -o "$work/steal-$version"
done

python3 - "$work" <<'PY'
from collections import defaultdict
from itertools import product
from pathlib import Path
from random import Random
from statistics import median, quantiles
from subprocess import check_output
import sys

root = Path(sys.argv[1])
cases = list(product(("single", "half"), ("balanced", "concentrated"), (0, 50_000)))
samples = defaultdict(list)
checksums = defaultdict(set)
rng = Random(122)

for _ in range(31):
    rng.shuffle(cases)
    for version, layout, iterations in cases:
        result = check_output(
            ["taskset", "-c", "0-3", str(root / f"steal-{version}"), layout, str(iterations)],
            text=True,
        )
        fields = dict(field.split("=") for field in result.split())
        assert sum(int(fields[f"worker_{i}_jobs"]) for i in range(4)) == 512
        checksums[iterations].add(fields["checksum"])
        samples[version, layout, iterations].append(float(fields["elapsed_ms"]))

assert all(len(values) == 1 for values in checksums.values())
for case, durations in sorted(samples.items()):
    q1, _, q3 = quantiles(durations, n=4, method="inclusive")
    print(*case, f"{median(durations):.3f} ms ({q1:.3f}–{q3:.3f})")
PY
```
