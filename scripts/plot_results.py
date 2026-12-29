#!/usr/bin/env python3
"""Draw results/figures/*.png, the figures of docs/measurements.md, from the CSV files."""

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import matplotlib.ticker  # noqa: E402
import numpy as np  # noqa: E402
from run_data import (  # noqa: E402
    DEC,
    NOV,
    NOV29,
    RESULTS,
    constant_load,
    cores_series,
    load,
    local_series,
    means,
    points,
    select,
    unattributed,
)
from summarise_runs import fit_all  # noqa: E402

FIGURES = RESULTS / "figures"

BLUE, ORANGE, AQUA, YELLOW, PINK, GRAY = "#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#c4c4c4"
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update(
    {
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "savefig.dpi": 150,
        "font.family": "DejaVu Sans",
        "font.size": 9,
        "axes.titlesize": 10,
        "axes.titlelocation": "left",
        "text.color": INK,
        "axes.labelcolor": MUTED,
        "xtick.color": MUTED,
        "ytick.color": MUTED,
        "axes.edgecolor": GRID,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.grid": True,
        "grid.color": GRID,
        "grid.linewidth": 0.6,
        "axes.axisbelow": True,
        "legend.frameon": False,
        "lines.linewidth": 1.6,
    }
)


def worker_axis(ax, runs):
    ticks = sorted({r["workers"] for r in runs})
    ax.set_xscale("log")
    ax.set_xticks(ticks, [str(t) for t in ticks])
    ax.minorticks_off()
    ax.set_xlabel("Workers (10 cores each)")


def log_seconds(ax, ticks):
    ax.set_yscale("log")
    ax.set_yticks(ticks, [str(t) for t in ticks])
    ax.minorticks_off()
    ax.set_ylabel("Seconds")


def save(fig, name):
    fig.savefig(FIGURES / name, metadata={"Software": None}, bbox_inches="tight")
    plt.close(fig)


def series(ax, runs, key, color, label, hollow=False, transform=lambda t: t):
    n, t = points(runs, key)
    levels, avg = means(n, t)
    ax.plot(levels, transform(avg), color=color, linestyle=":" if hollow else "-", zorder=2)
    ax.scatter(
        n,
        transform(t),
        s=34,
        zorder=3,
        label=label,
        linewidths=1.2,
        facecolors="white" if hollow else color,
        edgecolors=color if hollow else "white",
    )


def scaling_figure(rows, name, campaigns, seconds, title):
    fig, (left, right) = plt.subplots(1, 2, figsize=(9.6, 3.9), layout="constrained")
    fig.suptitle(title, x=0.01, ha="left", fontsize=11)
    for campaign, suffix, hollow in campaigns:
        for key, color, label in (("count_s", BLUE, "Word count"), ("pipeline_s", ORANGE, "All three jobs")):
            runs = select(rows, campaign, key)
            n, t = points(runs, key)
            base = int(n.min())
            reference = t[n == base].mean()
            series(left, runs, key, color, label + suffix, hollow)
            series(right, runs, key, color, label + suffix, hollow, lambda v, r=reference: r / v)
    shown = [r for campaign, _, _ in campaigns for r in select(rows, campaign)]
    worker_axis(left, shown)
    log_seconds(left, seconds)
    left.set_title("Time, one dot per run")
    left.legend(loc="upper right")
    top = max(r["workers"] for r in shown)
    right.plot([0, top], [0, top / base], color=MUTED, linewidth=1, linestyle="--", zorder=1)
    right.annotate(
        "ideal",
        (top * 0.62, top * 0.62 / base),
        textcoords="offset points",
        xytext=(-6, 4),
        ha="right",
        color=MUTED,
    )
    right.set(
        xlim=(0, top * 1.04),
        ylim=(0, None),
        xlabel="Workers (10 cores each)",
        ylabel=f"Speedup over {base} worker{'s' if base > 1 else ''}",
    )
    right.yaxis.set_major_locator(matplotlib.ticker.MaxNLocator(integer=True, steps=[1, 2, 5, 10]))
    right.set_title(
        f"Speedup, base = mean of the {base}-worker runs"
        if base > 1
        else "Speedup, base = the single 1-worker run"
    )
    save(fig, name)


def amdahl_figure(rows):
    fig, axes = plt.subplots(1, 2, figsize=(9.6, 3.9), layout="constrained", sharey=True)
    fig.suptitle("Word count: fit of T(N) = a + b/N, with s = a / (a + b)", x=0.01, ha="left", fontsize=11)
    fitted = fit_all(rows)
    plans = (
        ("November 21-22", NOV, (("november_count", BLUE, "-"),)),
        (
            "November 30 - December 1",
            DEC,
            (("december_count_up_to_40", BLUE, "-"), ("december_count_up_to_60", ORANGE, "--")),
        ),
    )
    for ax, (title, campaign, fits) in zip(axes, plans, strict=True):
        for name, color, style in fits:
            r, (grid, line, low, high) = fitted[name]
            ax.fill_between(grid, low, high, color=color, alpha=0.15, linewidth=0)
            ax.plot(
                grid,
                line,
                color=color,
                linestyle=style,
                label=f"{r['min_workers']}-{r['max_workers']} workers: s = {r['serial_fraction_pct']}% [{r['ci95_low_pct']}, {r['ci95_high_pct']}]",
            )
        n, t = points(select(rows, campaign), "count_s")
        ax.scatter(n, t, s=30, color=INK, edgecolors="white", linewidths=1, zorder=3, label="Measured runs")
        worker_axis(ax, select(rows, campaign))
        log_seconds(ax, [25, 50, 100, 200, 400, 800])
        ax.set_title(title)
        ax.legend(loc="upper right")
    axes[1].set_ylabel("")
    axes[1].tick_params(labelleft=True)
    save(fig, "amdahl_fit.png")


def phases_figure(rows):
    fig, axes = plt.subplots(1, 2, figsize=(9.6, 4.3), layout="constrained", sharey=True)
    fig.suptitle(
        "Where the time goes: measured phases, share of the three jobs", x=0.01, ha="left", fontsize=11
    )
    parts = (
        ("Count: map", lambda r: r["count_map_s"], BLUE),
        ("Count: shuffle", lambda r: r["count_shuffle_s"], ORANGE),
        ("Count: reduce", lambda r: r["count_reduce_s"], AQUA),
        ("Count: not in any phase", lambda r: max(unattributed(r), 0), GRAY),
        ("Sort job", lambda r: r["sort_s"], YELLOW),
        ("Language job", lambda r: r["language_s"], PINK),
    )
    for ax, campaign, title in zip(
        axes, (NOV, DEC), ("November 21-22", "December 1, last 2025 version"), strict=True
    ):
        runs = select(rows, campaign, "pipeline_s")
        levels = sorted({r["workers"] for r in runs})
        bottom = np.zeros(len(levels))
        totals = [np.mean([r["pipeline_s"] for r in runs if r["workers"] == n]) for n in levels]
        for label, value, color in parts:
            share = np.array(
                [
                    100 * np.mean([value(r) for r in runs if r["workers"] == n]) / total
                    for n, total in zip(levels, totals, strict=True)
                ]
            )
            ax.bar(
                range(len(levels)),
                share,
                bottom=bottom,
                width=0.72,
                color=color,
                edgecolor="white",
                linewidth=0.6,
                label=label,
            )
            bottom += share
        for i, total in enumerate(totals):
            ax.text(i, 102, f"{total:.0f} s", ha="center", fontsize=8)
        ax.set_xticks(range(len(levels)), [str(n) for n in levels])
        ax.set(xlabel="Workers (10 cores each)", ylim=(0, 108))
        ax.set_yticks(range(0, 101, 20))
        ax.grid(axis="x", visible=False)
        ax.set_title(title)
    axes[0].set_ylabel("% of total time")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="outside lower center", ncols=6)
    save(fig, "phases.png")


def constant_load_figure(rows):
    fig, ax = plt.subplots(figsize=(6.6, 3.9), layout="constrained")
    for (files, runs), color in zip(constant_load(rows).items(), (BLUE, ORANGE, AQUA), strict=True):
        series(ax, runs, "count_s", color, f"{files} files per worker")
        last = max(runs, key=lambda r: r["workers"])
        ax.annotate(
            f"{files} files per worker",
            (last["workers"], last["count_s"]),
            textcoords="offset points",
            xytext=(0, 9),
            ha="center",
            color=INK,
        )
    worker_axis(ax, [r for runs in constant_load(rows).values() for r in runs])
    ax.set_xlim(2.7, 80)
    ax.set(ylim=(0, 72), ylabel="Seconds")
    ax.set_title("Word count at constant load per worker (a flat line is ideal), one dot per run")
    save(fig, "constant_load.png")


def cores_figure():
    fig, (left, right) = plt.subplots(1, 2, figsize=(9.6, 3.9), layout="constrained")
    fig.suptitle("November 21: word count on 1 to 10 cores per worker", x=0.01, ha="left", fontsize=11)
    for ((workers, files), cores), color in zip(
        cores_series().items(), (BLUE, ORANGE, AQUA, YELLOW), strict=True
    ):
        label = f"{workers} worker{'s' if workers > 1 else ''}, {files} file{'s' if files > 1 else ''}"
        levels = list(cores)
        avg = np.array([np.mean([count for count, _ in runs]) for runs in cores.values()])
        dots = [(c, count) for c, runs in cores.items() for count, _ in runs]
        left.plot(levels, avg, color=color, zorder=2)
        left.scatter(
            *zip(*dots, strict=True),
            s=26,
            color=color,
            edgecolors="white",
            linewidths=1,
            zorder=3,
            label=label,
        )
        right.plot(levels, avg[0] / avg, color=color, marker="o", markeredgecolor="white", label=label)
    log_seconds(left, [5, 10, 20, 40, 80])
    left.set_title("Time, one dot per run")
    right.plot([1, 5], [1, 5], color=MUTED, linewidth=1, linestyle="--", zorder=1)
    right.annotate("ideal", (4.5, 4.5), textcoords="offset points", xytext=(-6, 4), ha="right", color=MUTED)
    right.set(ylim=(0, 5), ylabel="Speedup over one core per worker")
    right.set_title("Speedup of the mean time")
    right.legend(loc="lower right")
    for ax in (left, right):
        ax.set_xticks(range(1, 11))
        ax.set_xlabel("Cores per worker")
    save(fig, "cores_per_worker.png")


def local_figure():
    fig, (left, right) = plt.subplots(1, 2, figsize=(9.6, 3.9), layout="constrained", sharey=True)
    fig.suptitle(
        "Published code, December 2026: word count of 400 MiB on one 8-vCPU virtual machine",
        x=0.01,
        ha="left",
        fontsize=11,
    )
    panels = (
        (left, ("python_vs_rust",) * 2, 2, (1, 2, 4), "Cores per worker", "4 workers, 4 files"),
        (
            right,
            ("scaling_python", "scaling_rust"),
            1,
            (1, 2, 4, 8),
            "Workers (1 core each)",
            "1 to 8 workers, 8 files",
        ),
    )
    for ax, names, position, levels, xlabel, title in panels:
        for name, engine, color in zip(names, ("python", "rust"), (BLUE, ORANGE), strict=True):
            runs = {
                key[position]: times["count_job_s"]
                for key, times in local_series(name).items()
                if key[0] == engine
            }
            ax.plot(levels, [np.median(runs[n]) for n in levels], color=color, zorder=2)
            ax.scatter(
                [n for n in levels for _ in runs[n]],
                [t for n in levels for t in runs[n]],
                s=30,
                color=color,
                edgecolors="white",
                linewidths=1,
                zorder=3,
                label=engine.capitalize(),
            )
        ax.set_xscale("log", base=2)
        log_seconds(ax, [2, 4, 8, 16, 32])
        ax.set_xticks(levels, [str(n) for n in levels])
        ax.set(xlabel=xlabel)
        ax.set_title(f"{title}: line = median, one dot per run")
    right.set_ylabel("")
    right.tick_params(labelleft=True)
    left.legend(loc="upper right")
    save(fig, "local_engines.png")


def main():
    FIGURES.mkdir(parents=True, exist_ok=True)
    rows = load()
    scaling_figure(
        rows,
        "scaling_november.png",
        ((NOV, "", False),),
        [25, 50, 100, 200, 400, 800],
        "November 21-22: 120 files, 1 to 60 workers",
    )
    scaling_figure(
        rows,
        "scaling_december.png",
        ((DEC, ", Nov 30 - Dec 1", False), (NOV29, ", Nov 29", True)),
        [25, 50, 100, 200],
        "November 29 - December 1: 120 files, 3 to 60 workers",
    )
    amdahl_figure(rows)
    phases_figure(rows)
    constant_load_figure(rows)
    cores_figure()
    local_figure()
    print(f"{len(list(FIGURES.glob('*.png')))} figures written to results/figures/")


if __name__ == "__main__":
    main()
