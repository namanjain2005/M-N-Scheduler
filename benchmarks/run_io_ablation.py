#!/usr/bin/env python3
"""Build and compare scheduler variants on shuffled I/O workloads."""

import argparse
import csv
from dataclasses import asdict, dataclass
from hashlib import sha256
from itertools import product
import json
import os
from pathlib import Path
import platform
import random
import re
import shlex
import shutil
from statistics import median, quantiles
import subprocess
import tempfile

from run_scaling import measure_io, positive_int, run, write_csv


ROOT = Path(__file__).resolve().parent.parent
RUNTIME_SOURCES = ("GreenThread.c", "RunQueue.c", "GlobalRunQueue.c", "VM.c", "Worker.c")
METRICS = ("elapsed_ms", "requests_per_second", "p95_ms", "cpu_ms",
           "cpu_us_per_request", "peak_pending")


@dataclass(frozen=True)
class Case:
    variant: str
    mode: str
    workers: int
    requests: int
    lanes: int
    delay_ms: int
    cpu_rounds: int


def nonnegative_int(value):
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("expected a nonnegative integer")
    return number


def variant_arg(value):
    name, separator, path = value.partition("=")
    if not separator or not path or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", name):
        raise argparse.ArgumentTypeError("expected NAME=PATH")
    return name, Path(path)


def prepare_output(path):
    if path is None:
        parent = ROOT / "build/benchmarks/io-ablation"
        parent.mkdir(parents=True, exist_ok=True)
        return Path(tempfile.mkdtemp(prefix="run-", dir=parent))
    path = path.resolve()
    path.mkdir(parents=True, exist_ok=True)
    if any(path.iterdir()):
        raise ValueError(f"Output directory already contains files. Use an empty directory: {path}")
    return path


def build_variant(path, binary):
    path = path.resolve(strict=True)
    metadata = {"input": str(path), "binary": str(binary)}
    if path.is_file():
        if not os.access(path, os.X_OK):
            raise ValueError(f"Benchmark binary is not executable: {path}")
        shutil.copy2(path, binary)
    else:
        include = path / "include"
        sources = [ROOT / "benchmarks/scaling_benchmark.c", ROOT / "benchmarks/benchmark_workloads.c",
                   *(path / "src" / name for name in RUNTIME_SOURCES)]
        headers = [ROOT / "benchmarks/benchmark_workloads.h",
                   *sorted((include / "mnscheduler").glob("*.h"))]
        compiler = shlex.split(os.environ.get("CC", "gcc"))
        command = [
            *compiler, *shlex.split(os.environ.get("CPPFLAGS", "")), f"-I{include}",
            "-Wall", "-Wextra", "-Wpedantic", "-g", "-O2", "-DMAX_WORKERS=32",
            *shlex.split(os.environ.get("CFLAGS", "")), *map(str, sources),
            "-pthread", *shlex.split(os.environ.get("LDFLAGS", "")), "-o", str(binary),
        ]
        print(f"Building {binary.name} from {path}", flush=True)
        subprocess.run(command, check=True)
        metadata["command"] = command
        metadata["compiler_version"] = subprocess.check_output(
            [*compiler, "--version"], text=True).splitlines()[0]
        metadata["inputs_sha256"] = {str(file): sha256(file.read_bytes()).hexdigest()
                                    for file in sources + headers}
    metadata["sha256"] = sha256(binary.read_bytes()).hexdigest()
    return metadata


def make_cases(args, binaries):
    for name, binary in binaries.items():
        limits = run(binary, "limits", timeout=args.timeout)
        if max(args.workers) > int(limits["workers"]):
            raise ValueError(f"{name} supports up to {limits['workers']} green workers")
        if max(args.lanes) > int(limits["concurrency"]):
            raise ValueError(f"{name} supports up to {limits['concurrency']} concurrent lanes")
        if max(args.cpu_rounds) and limits.get("cpu_rounds") != "1":
            raise ValueError(f"{name} lacks CPU payload support. Rebuild with the current benchmark driver.")
        if name == "current" and args.reactors and max(args.reactors) > int(limits.get("reactors", 0)):
            raise ValueError(f"current supports up to {limits.get('reactors', 0)} native epoll threads")
    if max(args.lanes) > min(args.requests):
        raise ValueError("Each lane count must fit the smallest request count")
    if args.reactors and max(args.reactors) > min(args.lanes):
        raise ValueError("Each native epoll thread count must fit the smallest lane count")
    cases = []
    for requests, lanes, delay_ms, rounds in product(args.requests, args.lanes, args.delay_ms, args.cpu_rounds):
        cases.extend(Case(variant, "green", workers, requests, lanes, delay_ms, rounds)
                     for variant, workers in product(binaries, args.workers))
        if not args.no_pthread:
            cases.append(Case("current", "pthread", lanes, requests, lanes, delay_ms, rounds))
        cases.extend(Case("current", "reactor", workers, requests, lanes, delay_ms, rounds)
                     for workers in args.reactors)
    return cases


def measure(args, binaries, cases, output):
    rng = random.Random(args.seed)
    samples = {case: [] for case in cases}
    checksums = {}
    with (output / "samples.csv").open("w", newline="") as stream:
        writer = None
        for round_number in range(1, args.warmup + args.repeats + 1):
            trial = round_number - args.warmup
            order = cases.copy()
            rng.shuffle(order)
            for case in order:
                try:
                    result = measure_io(binaries[case.variant], case.mode, case.requests,
                                        case.lanes, case.delay_ms, case.workers,
                                        timeout=args.timeout, cpu_rounds=case.cpu_rounds)
                    checksum = result["checksum"]
                    if case.cpu_rounds and not checksum:
                        raise ValueError("Missing CPU payload checksum")
                    if checksum:
                        workload = case.requests, case.lanes, case.cpu_rounds
                        if checksum != checksums.setdefault(workload, checksum):
                            raise ValueError("CPU payload checksum mismatch")
                except (KeyError, ValueError, subprocess.SubprocessError) as error:
                    detail = getattr(error, "stderr", "") or ""
                    raise ValueError(f"{case} failed in round {round_number}: {error}\n{detail}") from error
                if trial > 0:
                    row = {**asdict(case), "trial": trial, **result}
                    if writer is None:
                        writer = csv.DictWriter(stream, fieldnames=list(row))
                        writer.writeheader()
                    writer.writerow(row)
                    stream.flush()
                    samples[case].append(result)
            if trial <= 0:
                print(f"Completed warm-up {round_number}/{args.warmup}", flush=True)
            else:
                print(f"Completed round {trial}/{args.repeats}", flush=True)
    summaries = []
    for case, rows in samples.items():
        summary = {**asdict(case), "runs": len(rows)}
        for metric in METRICS:
            values = [row[metric] for row in rows]
            center = median(values)
            low, _, high = quantiles(values, method="inclusive") if len(values) > 1 else [center] * 3
            summary.update({f"median_{metric}": center, f"q1_{metric}": low, f"q3_{metric}": high})
        summaries.append(summary)
    write_csv(output / "summary.csv", summaries)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, help="empty output directory (default is a fresh run directory)")
    parser.add_argument("--current", type=Path, default=ROOT, metavar="PATH",
                        help="current scheduler checkout, source snapshot, or scaling binary")
    parser.add_argument("--variant", action="append", default=[], type=variant_arg, metavar="NAME=PATH",
                        help="additional scheduler checkout, source snapshot, or scaling binary (repeatable)")
    parser.add_argument("--requests", nargs="+", type=positive_int, default=[512, 8192, 32768, 100000])
    parser.add_argument("--lanes", nargs="+", type=positive_int, default=[64, 128, 192, 256])
    parser.add_argument("--workers", nargs="+", type=positive_int, default=[1, 4])
    parser.add_argument("--reactors", nargs="+", type=positive_int, default=[],
                        help="native epoll client thread counts to include")
    parser.add_argument("--delay-ms", nargs="+", type=positive_int, default=[2])
    parser.add_argument("--cpu-rounds", nargs="+", type=nonnegative_int, default=[0],
                        help="CPU iterations per reply (default 0)")
    parser.add_argument("--repeats", type=positive_int, default=7)
    parser.add_argument("--warmup", type=nonnegative_int, default=1, help="warm-up rounds per case (default 1)")
    parser.add_argument("--seed", type=int, default=281)
    parser.add_argument("--timeout", type=positive_int, default=60, help="seconds per benchmark process")
    parser.add_argument("--cpus", help="CPU affinity list (taskset format), e.g. 0-3")
    parser.add_argument("--no-pthread", action="store_true", help="omit the pthread reference cases")
    parser.add_argument("--no-plot", action="store_true", help="save CSV results without Matplotlib")
    args = parser.parse_args()
    variants = {"current": args.current}
    for name, path in args.variant:
        if name in variants:
            parser.error(f"duplicate variant name: {name}")
        variants[name] = path
    for argument in ("requests", "lanes", "workers", "reactors", "delay_ms", "cpu_rounds"):
        setattr(args, argument, sorted(set(getattr(args, argument))))

    try:
        if args.cpus:
            subprocess.run(["taskset", "-pc", args.cpus, str(os.getpid())], check=True)
        output = prepare_output(args.output)
        print(f"Output directory: {output}", flush=True)
        (output / "bin").mkdir()
        binaries = {name: output / "bin" / name for name in variants}
        artifacts = {name: build_variant(path, binaries[name]) for name, path in variants.items()}
        cases = make_cases(args, binaries)
        metadata = {
            "platform": platform.platform(),
            "cpu_affinity": sorted(os.sched_getaffinity(0)),
            "arguments": {key: getattr(args, key) for key in
                          ("requests", "lanes", "workers", "reactors", "delay_ms", "cpu_rounds", "repeats",
                           "warmup", "seed", "timeout", "no_pthread")},
            "binaries": artifacts,
        }
        (output / "run.json").write_text(json.dumps(metadata, indent=2) + "\n")
        print(f"Measuring {len(cases)} cases per round", flush=True)
        measure(args, binaries, cases, output)
        if not args.no_plot:
            try:
                from plot_io_ablation import plot
            except ModuleNotFoundError as error:
                if error.name != "matplotlib":
                    raise
                print("Matplotlib is unavailable. Saved the results as CSV.", flush=True)
            else:
                plot(output / "summary.csv", output)
    except (KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"{error}\n")
    print(f"Wrote benchmark results to {output}")


if __name__ == "__main__":
    main()
