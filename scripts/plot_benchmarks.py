#!/usr/bin/env python3
"""Plot BenchmarkMain load sweep results (Phase 1 SRS, Section 7: result graphs from benchmark CSV).

Run the sweep on each machine, then plot:

    java -cp target/classes com.northeastern.cs5010.bench.BenchmarkMain \
        --load-sweep 1,2,4,8,16 --csv results-pi.csv
    python3 scripts/plot_benchmarks.py results-pi.csv:Pi results-mac.csv:Mac --out docs/plots

Each argument is CSV_FILE or CSV_FILE:LABEL. Writes two PNG files to --out:
throughput_vs_clients.png and read_p99_vs_clients.png, with one panel per
machine and one line per concurrency model. Needs matplotlib
(pip install matplotlib).
"""
import argparse
import csv
import os
import sys

MODELS = ["threads+locks", "channels", "actors"]
COLORS = {"threads+locks": "#1F3A5F", "channels": "#E0A41B", "actors": "#2E8B57"}


def load(path):
    rows = {}
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            if r["correct"].strip().lower() != "true":
                print(f"warning: {path}: {r['model']} at {r['clients']} clients was not correct", file=sys.stderr)
            rows.setdefault(r["model"], []).append(
                (int(r["clients"]), float(r["throughput_ops_s"]), float(r["read_p99_us"])))
    for model in rows:
        rows[model].sort()
    return rows


def plot(datasets, column, ylabel, title, filename, out_dir, log_y):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(1, len(datasets), figsize=(5.2 * len(datasets), 3.8), squeeze=False, sharey=True)
    for ax, (label, rows) in zip(axes[0], datasets):
        for model in MODELS:
            if model not in rows:
                continue
            points = [(c, t if column == "throughput" else p) for c, t, p in rows[model]]
            if log_y:
                # A value of 0.0 (below the timer's 0.1 us resolution) cannot be drawn on a log axis.
                skipped = [c for c, y in points if y <= 0]
                if skipped:
                    print(f"note: {label}: {model} {column} is 0.0 at {skipped} clients; point left out of the log plot",
                          file=sys.stderr)
                points = [(c, y) for c, y in points if y > 0]
            xs = [c for c, _ in points]
            ys = [y for _, y in points]
            ax.plot(xs, ys, marker="o", linewidth=2, color=COLORS[model], label=model)
        ax.set_title(label)
        ax.set_xscale("log", base=2)
        ax.set_xticks(sorted({c for m in rows.values() for c, _, _ in m}))
        ax.get_xaxis().set_major_formatter(matplotlib.ticker.ScalarFormatter())
        if log_y:
            ax.set_yscale("log")
        ax.set_xlabel("Client threads")
        ax.grid(True, which="major", alpha=0.3)
    axes[0][0].set_ylabel(ylabel)
    axes[0][-1].legend(frameon=False)
    fig.suptitle(title)
    fig.tight_layout()
    path = os.path.join(out_dir, filename)
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("csv", nargs="+", help="CSV_FILE or CSV_FILE:LABEL from BenchmarkMain --load-sweep --csv")
    parser.add_argument("--out", default=".", help="folder for the PNG files (default: current folder)")
    args = parser.parse_args(argv)

    datasets = []
    for item in args.csv:
        path, _, label = item.partition(":")
        datasets.append((label or os.path.basename(path), load(path)))
    os.makedirs(args.out, exist_ok=True)
    written = [
        plot(datasets, "throughput", "Throughput (operations per second)",
             "Throughput as load grows (higher is better)", "throughput_vs_clients.png", args.out, True),
        plot(datasets, "p99", "Read latency p99 (microseconds)",
             "Read latency p99 as load grows (lower is better)", "read_p99_vs_clients.png", args.out, True),
    ]
    for path in written:
        print("wrote", path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
