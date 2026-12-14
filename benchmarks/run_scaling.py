#!/usr/bin/env python3
"""Measure scheduler scaling and plot the median results."""

import argparse
import csv
from dataclasses import dataclass
from pathlib import Path
import random
from statistics import median
import subprocess


@dataclass(frozen=True)
class Case:
    workload: str
    mode: str
    scale: int
    workers: int
    variant: str = "current"


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def run(binary, *args, timeout):
    result = subprocess.run([str(binary), *map(str, args)], check=True,
                            capture_output=True, text=True, timeout=timeout)
    return dict(field.split("=", 1) for field in result.stdout.split())


def measure_io(binary, mode, requests, lanes, delay_ms, workers, *, timeout, cpu_rounds=0):
    payload = (cpu_rounds,) if cpu_rounds else ()
    result = run(binary, "io", mode, requests, lanes, delay_ms, workers, *payload, timeout=timeout)
    peak = int(result["peak_pending"])
    if int(result["requests"]) != requests or not 0 < peak <= lanes:
        raise ValueError(f"I/O count mismatch for {binary}, {mode}, {lanes} lanes: {result}")
    if "cpu_ms" not in result:
        raise ValueError(f"{binary} is missing I/O CPU timing. Rebuild with the current benchmark driver.")
    elapsed = float(result["elapsed_ms"])
    cpu = float(result["cpu_ms"])
    return {
        "elapsed_ms": elapsed,
        "cpu_ms": cpu,
        "cpu_us_per_request": 1000 * cpu / requests,
        "requests_per_second": 1000 * requests / elapsed,
        "p95_ms": float(result["p95_ms"]),
        "peak_pending": peak,
        "requests": requests,
        "delay_ms": delay_ms,
        "cpu_rounds": cpu_rounds,
        "checksum": result.get("checksum", ""),
    }


def measure(args, cases):
    samples = {case: [] for case in cases}
    rng = random.Random(281)
    checksum = None
    for trial in range(1, args.repeats + 1):
        order = list(cases)
        rng.shuffle(order)
        for case in order:
            binary = args.baseline if case.variant == "baseline" else args.binary
            if case.workload == "fib":
                result = run(binary, "fib", case.mode, args.fib_n, case.workers,
                             timeout=args.timeout)
                if checksum is None:
                    checksum = result["checksum"]
                if result["checksum"] != checksum:
                    raise ValueError(f"Fibonacci checksum mismatch for {case}: {result}")
                sample = {
                    "elapsed_ms": float(result["elapsed_ms"]),
                    "cpu_ms": float(result["cpu_ms"]),
                    "checksum": checksum,
                    "subtrees": int(result["subtrees"]),
                    "fib_n": args.fib_n,
                }
            else:
                sample = measure_io(binary, case.mode, args.requests, case.scale,
                                    args.delay_ms, case.workers, timeout=args.timeout)
            samples[case].append({"trial": trial, **sample})
        print(f"Completed round {trial}/{args.repeats}", flush=True)
    return samples


def summarize(samples):
    serial = median(row["elapsed_ms"] for row in samples[Case("fib", "serial", 1, 1)])
    summaries = []
    for case, rows in samples.items():
        elapsed = median(row["elapsed_ms"] for row in rows)
        summary = {**vars(case), "runs": len(rows), "median_ms": elapsed,
                   "median_cpu_ms": median(row["cpu_ms"] for row in rows)}
        if case.workload == "fib":
            summary.update(
                speedup=serial / elapsed,
                median_cpu_cores=median(row["cpu_ms"] / row["elapsed_ms"] for row in rows),
                fib_n=rows[0]["fib_n"],
                subtrees=rows[0]["subtrees"],
            )
        else:
            summary.update(
                median_requests_per_second=median(row["requests_per_second"] for row in rows),
                median_p95_ms=median(row["p95_ms"] for row in rows),
                median_peak_pending=median(row["peak_pending"] for row in rows),
                requests=rows[0]["requests"],
                delay_ms=rows[0]["delay_ms"],
            )
        summaries.append(summary)
    return summaries


def write_csv(path, rows):
    fields = list(dict.fromkeys(field for row in rows for field in row))
    with path.open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def make_plots(plt, args, summaries):
    layouts = {
        "fib": ("Fibonacci DFS", "Native workers", "fibonacci-scaling.png",
                [("median_ms", "Wall time (ms)"), ("speedup", "Speedup vs serial DFS")]),
        "io": ("I/O request concurrency", "Maximum in-flight requests", "io-scaling.png",
               [("median_requests_per_second", "Throughput (requests/s)"),
                ("median_p95_ms", "95th-percentile latency (ms)"),
                ("median_cpu_ms", "Process CPU time (ms)")]),
    }
    modes = [("green", "current", "M:N scheduler", "#137c80"),
             ("pthread", "current", "Pthreads", "#a54134")]
    if args.baseline:
        modes.insert(1, ("green", "baseline", "M:N baseline", "#6a56a3"))
    serial_ms = next(row["median_ms"] for row in summaries if row["mode"] == "serial")
    for workload, (title, xlabel, filename, metrics) in layouts.items():
        rows = [row for row in summaries if row["workload"] == workload]
        scales = sorted({row["scale"] for row in rows if row["mode"] != "serial"})
        fig, axes = plt.subplots(1, len(metrics), figsize=(5 * len(metrics), 4.3),
                                 layout="constrained")
        if workload == "fib":
            subtitle = f"F({args.fib_n}) · median of {args.repeats} runs"
        else:
            subtitle = (f"{args.requests} requests · {args.delay_ms} ms reply delay · "
                        f"{args.io_workers} M:N workers")
        fig.suptitle(f"{title}\n{subtitle}", fontsize=14, fontweight="bold")
        for ax, (metric, ylabel) in zip(axes, metrics):
            for mode, variant, label, color in modes:
                series = [row for row in rows if row["mode"] == mode
                          and row["variant"] == variant]
                ax.plot([row["scale"] for row in series], [row[metric] for row in series],
                        marker="o", linewidth=2, color=color, label=label)
            if workload == "fib":
                ax.axhline(serial_ms if metric == "median_ms" else 1,
                           color="#555555", linestyle="--", label="Serial DFS")
            ax.set_xscale("log", base=2)
            ax.set_xticks(scales, labels=scales)
            ax.set(xlabel=xlabel, ylabel=ylabel)
            ax.grid(axis="y", color="#dddddd")
            ax.legend(frameon=False, fontsize=8)
            ax.spines[["top", "right"]].set_visible(False)
        fig.savefig(args.output / filename, dpi=160)
        plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--baseline", type=Path,
                        help="second scaling binary for interleaved M:N comparisons")
    parser.add_argument("--fib-n", type=positive_int, default=40)
    parser.add_argument("--fib-workers", nargs="+", type=positive_int, default=[1, 2, 4, 8, 16])
    parser.add_argument("--requests", type=positive_int, default=512)
    parser.add_argument("--concurrency", nargs="+", type=positive_int, default=[1, 2, 4, 8, 16, 32, 64])
    parser.add_argument("--delay-ms", type=positive_int, default=2)
    parser.add_argument("--io-workers", type=positive_int, default=4)
    parser.add_argument("--repeats", type=positive_int, default=5)
    parser.add_argument("--timeout", type=positive_int, default=60, help="seconds per benchmark process")
    parser.add_argument("--no-plot", action="store_true", help="write CSV results without Matplotlib")
    args = parser.parse_args()
    args.binary = args.binary.resolve()
    if args.baseline:
        args.baseline = args.baseline.resolve()

    try:
        binaries = [args.binary] if args.baseline is None else [args.binary, args.baseline]
        limits = [run(binary, "limits", timeout=args.timeout) for binary in binaries]
        max_workers = min(int(limit["workers"]) for limit in limits)
        max_concurrency = min(args.requests, *(int(limit["concurrency"]) for limit in limits))
        if args.fib_n > 93 or max(args.fib_workers + [args.io_workers]) > max_workers:
            parser.error(f"fib-n must be at most 93 and worker counts at most {max_workers}")
        if max(args.concurrency) > max_concurrency:
            parser.error(f"request concurrency must be at most {max_concurrency}")
        plt = None
        if not args.no_plot:
            try:
                import matplotlib
                matplotlib.use("Agg")
                import matplotlib.pyplot as plt
            except ImportError:
                print("Matplotlib is unavailable. This run will produce CSV output.", flush=True)

        cases = [Case("fib", "serial", 1, 1)]
        for workers in sorted(set(args.fib_workers)):
            cases.extend(Case("fib", mode, workers, workers) for mode in ("green", "pthread"))
            if args.baseline:
                cases.append(Case("fib", "green", workers, workers, "baseline"))
        for concurrency in sorted(set(args.concurrency)):
            cases.extend((Case("io", "green", concurrency, args.io_workers),
                          Case("io", "pthread", concurrency, concurrency)))
            if args.baseline:
                cases.append(Case("io", "green", concurrency, args.io_workers, "baseline"))

        samples = measure(args, cases)
        summaries = summarize(samples)
        args.output.mkdir(parents=True, exist_ok=True)
        write_csv(args.output / "samples.csv", [{**vars(case), **row}
                                               for case, rows in samples.items() for row in rows])
        write_csv(args.output / "summary.csv", summaries)
        if plt is not None:
            make_plots(plt, args, summaries)
    except subprocess.CalledProcessError as error:
        parser.exit(1, f"{error}\n{error.stderr}")
    except (KeyError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        parser.exit(1, f"{error}\n")
    print(f"Wrote scaling results to {args.output}")


if __name__ == "__main__":
    main()
