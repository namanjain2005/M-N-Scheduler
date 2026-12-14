#!/usr/bin/env python3
"""Render I/O ablation results from a summary CSV."""

import argparse
import csv
from math import ceil
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter, LogLocator, NullLocator


METRICS = {
    "requests_per_second": ("Throughput (k req/s)", 1000),
    "p95_ms": ("Request p95 (ms)", 1),
    "cpu_us_per_request": ("Process CPU per request (µs)", 1),
    "elapsed_ms": ("Run wall time (s, log scale)", 1000),
}
OVERVIEW = ("requests_per_second", "p95_ms", "cpu_us_per_request")
GRID = ("requests_per_second", "elapsed_ms", "p95_ms", "cpu_us_per_request")
COLORS = ("#087E83", "#315DB4", "#8252A2", "#647587", "#79902D", "#C74463")
MARKERS = ("o", "s", "D", "v", "P", "X")

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 10,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.edgecolor": "#A9B5C3",
    "axes.labelcolor": "#263447",
    "axes.titlecolor": "#18283D",
    "text.color": "#18283D",
    "xtick.color": "#405267",
    "ytick.color": "#405267",
    "grid.color": "#DFE5EB",
    "grid.linewidth": 0.8,
    "axes.axisbelow": True,
    "savefig.facecolor": "white",
    "pdf.fonttype": 42,
})


def make_series(keys):
    styles = {}
    index = 0
    for mode, variant, workers in sorted(keys, key=lambda key: (key[0], key[1] != "current", key[1], key[2])):
        if mode == "pthread":
            styles[mode, variant, workers] = ("Pthreads · 1 per lane", "#994A25", "^")
        else:
            name, unit = ("Native epoll", "thread") if mode == "reactor" else (variant, "worker")
            unit = unit if workers == 1 else unit + "s"
            styles[mode, variant, workers] = (f"{name} · {workers} {unit}",
                                              COLORS[index % len(COLORS)], MARKERS[index % len(MARKERS)])
            index += 1
    return styles


def draw(ax, rows, styles, metric, x_key, ticks, delay_ms):
    label, divisor = METRICS[metric]
    for key, (_, color, marker) in styles.items():
        points = sorted((row for row in rows if row["series"] == key), key=lambda row: row[x_key])
        if not points:
            continue
        xs = [row[x_key] for row in points]
        med, low, high = ([float(row[f"{stat}_{metric}"]) / divisor for row in points]
                          for stat in ("median", "q1", "q3"))
        if len(xs) == 1:
            ax.errorbar(xs, med, yerr=[[med[0] - low[0]], [high[0] - med[0]]],
                        color=color, marker=marker, capsize=3, linestyle="none")
        else:
            ax.fill_between(xs, low, high, color=color, alpha=0.11, linewidth=0)
            ax.plot(xs, med, color=color, marker=marker, markersize=5, linewidth=2)
    if x_key == "requests" and len(ticks) > 1:
        ax.set_xscale("log")
        ax.xaxis.set_minor_locator(NullLocator())
    step = ceil(len(ticks) / 6)
    shown = sorted(set(ticks[::step] + ticks[-1:]))
    ax.set_xticks(shown, [f"{value:,}" for value in shown])
    if metric == "elapsed_ms":
        ax.set_yscale("log")
        ax.yaxis.set_major_locator(LogLocator(subs=(1, 2, 5), numticks=6))
        ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}"))
        ax.yaxis.set_minor_locator(NullLocator())
    if metric == "p95_ms":
        ax.axhline(delay_ms, color="#8190A1", linewidth=0.85, linestyle="--")
    ax.set_ylabel(label)
    ax.grid(axis="y")


def set_shared_limits(ax, metric, rows, delay_ms):
    if metric == "requests_per_second":
        lower = 0
    elif metric == "p95_ms":
        lower = min(delay_ms, min(float(row[f"q1_{metric}"]) for row in rows))
    else:
        return
    divisor = METRICS[metric][1]
    upper = max(float(row[f"q3_{metric}"]) / divisor for row in rows)
    ax.set_ylim(lower, upper + max(0.001, 0.08 * (upper - lower)))


def heading(fig, title, subtitle, styles, left):
    fig.text(left, 0.966, title, fontsize=21, fontweight="bold", va="top")
    fig.text(left, 0.913, subtitle, fontsize=10, color="#405267", va="top")
    handles = [Line2D([0], [0], color=color, marker=marker, linewidth=2, label=label)
               for label, color, marker in styles.values()]
    columns = min(3, len(handles))
    fig.legend(handles=handles, loc="upper left", bbox_to_anchor=(left - 0.01, 0.883),
               frameon=False, ncols=columns, columnspacing=1.25, handletextpad=0.55)
    return 0.80 - 0.035 * (ceil(len(handles) / columns) - 1)


def overview(rows, styles, requests, lanes, delay_ms, workload):
    fig, axes = plt.subplots(2, 3, figsize=(13.6, 8.2), sharey="col")
    top = heading(fig, f"I/O scaling to {requests[-1]:,} requests",
                  f"{delay_ms} ms reply delay{workload} · medians and interquartile ranges", styles, 0.08)
    fig.subplots_adjust(left=0.08, right=0.97, bottom=0.115, top=top - 0.046,
                        wspace=0.33, hspace=0.59)
    request_slice = [row for row in rows if row["requests"] == requests[-1]]
    lane_slice = [row for row in rows if row["lanes"] == lanes[-1]]
    labels = (f"{requests[-1]:,} total requests", f"{lanes[-1]:,} concurrent lanes")
    for row, label in enumerate(labels):
        fig.text(0.08, axes[row][0].get_position().y1 + 0.026, label, fontsize=14, fontweight="bold")
    for column, metric in enumerate(OVERVIEW):
        draw(axes[0][column], request_slice, styles, metric, "lanes", lanes, delay_ms)
        draw(axes[1][column], lane_slice, styles, metric, "requests", requests, delay_ms)
        set_shared_limits(axes[0][column], metric, request_slice + lane_slice, delay_ms)
        axes[0][column].set_xlabel("Concurrent lanes")
        axes[1][column].set_xlabel("Total requests")
    fig.text(0.08, 0.04, "CPU time includes the I/O responder.", fontsize=9, color="#405267")
    return fig


def grid(rows, styles, ticks, shown_lanes, delay_ms, x_key, workload):
    fig, axes = plt.subplots(4, len(shown_lanes), squeeze=False, sharex=True, sharey="row",
                             figsize=(max(7, 3.7 * len(shown_lanes)), 11.5))
    left = 0.12 if len(shown_lanes) < 3 else 0.09
    title = "I/O with CPU work per reply" if x_key == "cpu_rounds" else "I/O scaling by lane count"
    xlabel = "CPU iterations per reply" if x_key == "cpu_rounds" else "Total requests"
    top = heading(fig, title,
                  f"{delay_ms} ms reply delay{workload} · medians and interquartile ranges", styles, left)
    fig.subplots_adjust(left=left, right=0.97, bottom=0.083, top=top,
                        wspace=0.20, hspace=0.30)
    for column, lanes in enumerate(shown_lanes):
        lane_rows = [row for row in rows if row["lanes"] == lanes]
        axes[0][column].set_title(f"{lanes:,} lanes", fontsize=13, fontweight="bold")
        for row, metric in enumerate(GRID):
            ax = axes[row][column]
            draw(ax, lane_rows, styles, metric, x_key, ticks, delay_ms)
            if column:
                ax.set_ylabel("")
            if row == len(GRID) - 1:
                ax.set_xlabel(xlabel)
    for row, metric in enumerate(GRID):
        set_shared_limits(axes[row][0], metric, rows, delay_ms)
    fig.text(left, 0.035, "CPU time includes the I/O responder.", fontsize=9, color="#405267")
    return fig


def save_figure(figure, output, name, pdf):
    figure.savefig(output / f"{name}.png", dpi=180)
    pdf.savefig(figure)
    plt.close(figure)


def save_grids(rows, styles, ticks, lanes, delay, x_key, workload, output, name, pdf):
    for index in range(0, len(lanes), 4):
        page = f"-{index // 4 + 1}" if len(lanes) > 4 else ""
        figure = grid(rows, styles, ticks, lanes[index:index + 4], delay, x_key, workload)
        save_figure(figure, output, name + page, pdf)


def plot(summary, output):
    with summary.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    if not rows:
        raise ValueError(f"No cases in {summary}")
    for row in rows:
        for field in ("requests", "lanes", "delay_ms", "workers"):
            row[field] = int(row[field])
        row["cpu_rounds"] = int(row.get("cpu_rounds", 0))
        row["series"] = row["mode"], row["variant"], 0 if row["mode"] == "pthread" else row["workers"]
    delays = sorted({row["delay_ms"] for row in rows})
    output.mkdir(parents=True, exist_ok=True)
    with PdfPages(output / "io-scaling.pdf") as pdf:
        for delay in delays:
            group = [row for row in rows if row["delay_ms"] == delay]
            lanes = sorted({row["lanes"] for row in group})
            requests = sorted({row["requests"] for row in group})
            payloads = sorted({row["cpu_rounds"] for row in group})
            styles = make_series({row["series"] for row in group})
            suffix = f"-{delay}ms" if len(delays) > 1 else ""
            if len(payloads) > 1:
                fixed_requests = [row for row in group if row["requests"] == requests[-1]]
                save_grids(fixed_requests, styles, payloads, lanes, delay, "cpu_rounds",
                           f" · {requests[-1]:,} requests", output, f"io-cpu-work{suffix}", pdf)
                if len(requests) == 1 and len(lanes) == 1:
                    continue
            for rounds in payloads:
                fixed_payload = [row for row in group if row["cpu_rounds"] == rounds]
                workload = f" · {rounds:,} CPU iterations per reply" if rounds or len(payloads) > 1 else ""
                ending = f"{suffix}-{rounds}rounds" if len(payloads) > 1 else suffix
                save_figure(overview(fixed_payload, styles, requests, lanes, delay, workload), output,
                            f"io-scaling-overview{ending}", pdf)
                save_grids(fixed_payload, styles, requests, lanes, delay, "requests",
                           workload, output, f"io-scaling-complete{ending}", pdf)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path)
    parser.add_argument("--output", type=Path, help="output directory (defaults to the summary directory)")
    args = parser.parse_args()
    plot(args.summary, args.output or args.summary.parent)
