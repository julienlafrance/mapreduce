#!/usr/bin/env python3
"""Compute results/summary.json, the numbers of docs/measurements.md, from the CSV files.

Reads three independent series, never mixed:
  results/runs.csv                   school cluster, 10 cores per worker
  results/cores_per_worker_runs.csv  school cluster, 1 to 10 cores per worker
  results/local/*.csv                published code, one virtual machine
Only complete runs are used. Times are wall-clock seconds measured by the master.
"""

import json

import numpy as np
from extract_runs import SHUFFLE_WAIT_LIMIT
from run_data import (
    DEC,
    FULL_INPUT,
    NOV,
    NOV29,
    RESULTS,
    constant_load,
    cores_series,
    load,
    local_series,
    means,
    points,
    read_csv,
    rounded,
    select,
    unattributed,
)

BOOTSTRAP_DRAWS = 5000
MIB = 1024**2
FITS = (
    ("november_count", NOV, "count_s", None),
    ("november_pipeline", NOV, "pipeline_s", None),
    ("november29_count", NOV29, "count_s", None),
    ("december_count_up_to_40", DEC, "count_s", 40),
    ("december_count_up_to_60", DEC, "count_s", None),
    ("december_pipeline_up_to_40", DEC, "pipeline_s", 40),
    ("december_pipeline_up_to_60", DEC, "pipeline_s", None),
)


def fit(n, t):
    """T(N) = a + b/N by least squares on relative errors. Serial fraction s = a / (a + b), where
    a + b is the fitted time with one worker of ten cores. No one-worker run is needed."""
    (a, b), *_ = np.linalg.lstsq(np.c_[1 / t, 1 / (n * t)], np.ones(len(t)), rcond=None)
    return a, b, a / (a + b)


def fit_report(runs, key):
    """Each worker count weighs the same: repeated runs are averaged first. The 95% interval is a
    bootstrap of the relative residuals: it describes the fit, not the run-to-run noise."""
    n_runs, t_runs = points(runs, key)
    n, t = means(n_runs, t_runs)
    a, b, s = fit(n, t)
    model = a + b / n
    residual = t / model - 1
    centred = (residual - residual.mean()) * np.sqrt(len(n) / (len(n) - 2))
    rng = np.random.default_rng(0)
    draws = np.array([fit(n, model * (1 + rng.choice(centred, len(n)))) for _ in range(BOOTSTRAP_DRAWS)])
    low, high = np.percentile(draws[:, 2], [2.5, 97.5])
    grid = np.geomspace(n.min(), n.max(), 200)
    curves = draws[:, 0, None] + draws[:, 1, None] / grid
    report = {
        "serial_fraction_pct": rounded(100 * s, 1),
        "ci95_low_pct": rounded(100 * low, 1),
        "ci95_high_pct": rounded(100 * high, 1),
        "serial_fraction_pct_all_runs_weighted_equally": rounded(100 * fit(n_runs, t_runs)[2], 1),
        "fixed_s": rounded(a, 1),
        "parallel_s": rounded(b, 1),
        "fitted_one_worker_s": rounded(a + b, 0),
        "worker_counts": len(n),
        "runs": len(runs),
        "min_workers": int(n.min()),
        "max_workers": int(n.max()),
        "largest_residual_pct": rounded(100 * np.abs(residual).max(), 0),
    }
    return report, (grid, a + b / grid, *np.percentile(curves, [2.5, 97.5], axis=0))


def config_table(rows, campaign):
    table = {}
    count, pipeline = select(rows, campaign), select(rows, campaign, "pipeline_s")
    base = min(r["workers"] for r in count)
    base_count = np.mean([r["count_s"] for r in count if r["workers"] == base])
    base_pipeline = np.mean([r["pipeline_s"] for r in pipeline if r["workers"] == base])
    for n in sorted({r["workers"] for r in count}):
        times = [r["count_s"] for r in count if r["workers"] == n]
        final = [r for r in pipeline if r["workers"] == n]
        mean = lambda key: float(np.mean([r[key] for r in final]))  # noqa: B023, E731
        t, p, volume = np.mean(times), mean("pipeline_s"), final[0]["volume_mib"]
        table[str(n)] = {
            "count_runs": len(times),
            "count_s": rounded(t, 1),
            "count_min_s": rounded(min(times), 1),
            "count_max_s": rounded(max(times), 1),
            "count_speedup": rounded(base_count / t, 1),
            "ideal_speedup": rounded(n / base, 1),
            "count_efficiency_pct": rounded(100 * base_count / t * base / n, 0),
            "count_throughput_mib_s": rounded(
                np.mean([r["count_throughput_mib_s"] for r in count if r["workers"] == n]), 0
            ),
            "pipeline_runs": len(final),
            "pipeline_s": rounded(p, 1),
            "pipeline_speedup": rounded(base_pipeline / p, 1),
            "pipeline_efficiency_pct": rounded(100 * base_pipeline / p * base / n, 0),
            "pipeline_throughput_mib_s": rounded(volume / p, 0),
            "map_s": rounded(mean("count_map_s"), 1),
            "shuffle_s": rounded(mean("count_shuffle_s"), 1),
            "reduce_s": rounded(mean("count_reduce_s"), 1),
            "count_unattributed_s": rounded(np.mean([unattributed(r) for r in final]), 1),
            "sort_s": rounded(mean("sort_s"), 1),
            "language_s": rounded(mean("language_s"), 1),
            "sort_distribute_s": rounded(mean("sort_distribute_s"), 1),
            "map_share_of_pipeline_pct": rounded(100 * mean("count_map_s") / p, 0),
            "shuffle_share_of_pipeline_pct": rounded(100 * mean("count_shuffle_s") / p, 0),
            "sort_share_of_pipeline_pct": rounded(100 * mean("sort_s") / p, 0),
            "language_share_of_pipeline_pct": rounded(100 * mean("language_s") / p, 0),
        }
    return {"base_workers": base, "by_workers": table}


def cores_summary():
    rows, kept = read_csv("cores_per_worker_runs.csv"), cores_series()
    n_kept = sum(len(runs) for cores in kept.values() for runs in cores.values())
    out = {"runs": len(rows), "excluded": len(rows) - n_kept}
    for (workers, files), cores in kept.items():
        mean = {c: np.mean(runs, axis=0) for c, runs in cores.items()}
        out[f"{workers}_workers_{files}_files"] = {
            "runs": sum(map(len, cores.values())),
            "count_s": {str(c): rounded(count, 1) for c, (count, _) in mean.items()},
            "count_speedup_10_cores": rounded(mean[1][0] / mean[10][0], 1),
            "map_speedup_10_cores": rounded(mean[1][1] / mean[10][1], 1),
        }
    return out


def local_summary():
    engines = local_series("python_vs_rust")
    scaling = local_series("scaling_python") | local_series("scaling_rust")

    def point(times):
        job = times["count_job_s"]
        return {
            "runs": len(job),
            "map_s": rounded(np.median(times["map_s"]), 2),
            "count_job_s": rounded(np.median(job), 2),
            "count_job_min_s": min(job),
            "count_job_max_s": max(job),
            "whole_command_s": rounded(np.median(times["total_s"]), 2),
        }

    out = {"engines": {}, "scaling": {}}
    for cores in (1, 2, 4):
        both = {engine: point(engines[engine, 4, cores]) for engine in ("python", "rust")}
        ratios = {
            f"{key}_ratio": rounded(
                np.median(engines["python", 4, cores][column]) / np.median(engines["rust", 4, cores][column]),
                1,
            )
            for key, column in (
                ("map", "map_s"),
                ("count_job", "count_job_s"),
                ("whole_command", "total_s"),
            )
        }
        out["engines"][f"{cores}_cores"] = both | ratios
    for engine in ("python", "rust"):
        base = np.median(scaling[engine, 1, 1]["count_job_s"])
        out["scaling"][engine] = {
            str(n): point(scaling[engine, n, 1])
            | {"count_job_speedup": rounded(base / np.median(scaling[engine, n, 1]["count_job_s"]), 1)}
            for n in (1, 2, 4, 8)
        }
    return out


def input_summary(rows):
    volume = next(r["volume_mib"] for r in rows if r["files"] == FULL_INPUT)
    return {
        "files": FULL_INPUT,
        "volume_gib": rounded(volume / 1024, 1),
        "volume_gb": rounded(volume * MIB / 1e9, 1),
        "cores_per_worker": int(rows[0]["cores_per_worker"]),
    }


def run_counts(rows):
    by_status = {s: sum(r["status"] == s for r in rows) for s in ("complete", "timeout", "incomplete")}
    return {"total": len(rows), **by_status, "excluded": len(rows) - by_status["complete"]}


def campaign_summary(rows, campaign):
    mine = [r for r in rows if r["campaign"] == campaign]
    ok = select(rows, campaign)
    words = [r["top10pct_occurrences"] for r in ok if r["top10pct_occurrences"]]
    return {
        "first_start": min(r["started"] for r in mine),
        "last_start": max(r["started"] for r in mine),
        "runs": len(mine),
        "complete_full_input_runs": len(ok),
        "worker_counts": len({r["workers"] for r in ok}),
        "min_workers": min(r["workers"] for r in ok),
        "max_workers": max(r["workers"] for r in ok),
        "top10pct_occurrences_billion": rounded(max(words) / 1e9, 2),
        **config_table(rows, campaign),
    }


def excluded_runs(rows):
    lost = [r["missing_words_pct"] for r in rows if r["status"] == "timeout" and r["missing_words_pct"]]
    fast = next(r for r in rows if r["status"] == "incomplete")
    return {
        "timeout_missing_pct_min": rounded(min(lost), 1),
        "timeout_missing_pct_max": rounded(max(lost), 1),
        "incomplete_run_workers": fast["workers"],
        "incomplete_run_missing_pct": rounded(fast["missing_words_pct"], 1),
        "incomplete_run_count_s": fast["count_s"],
    }


def details(rows):
    """Numbers quoted in the text of docs/measurements.md and docs/history.md."""
    december = [r for r in rows if r["campaign"] == DEC]
    full = select(rows, DEC)
    at_12 = [r["worker_map_max_s"] / r["worker_map_min_s"] for r in full if r["workers"] == 12]
    at_40 = next(r for r in full if r["workers"] == 40)
    counts = [r["workers"] for r in full]
    thresholds = [r for r in select(rows, NOV, "pipeline_s") if r["workers"] >= 12]
    local_sorts = sorted(r["sort_local_sort_s"] for r in thresholds)
    return {
        **excluded_runs(rows),
        "worker_map_slowest_to_fastest_at_12_workers": [rounded(v, 1) for v in sorted(at_12)],
        "not_in_any_phase_at_40_workers_s": rounded(at_40["uncovered_s"], 0),
        "single_run_worker_counts_december": [n for n in sorted(set(counts)) if counts.count(n) == 1],
        "smallest_worker_combine_s": min(r["worker_combine_min_s"] for r in rows),
        "december_largest_unattributed_count_s": rounded(max(unattributed(r) for r in december), 2),
        "december_runs_without_word_total": sum(r["top10pct_occurrences"] is None for r in december),
        "november_sort_step_from_12_workers_s": [local_sorts[0], local_sorts[-1]],
        "november_sort_step_at_40_workers_s": sorted(
            r["sort_local_sort_s"] for r in thresholds if r["workers"] == 40
        ),
        "december_sort_step_at_40_workers_s": at_40["sort_local_sort_s"],
    }


def constant_load_summary(runs):
    n, t = points(runs, "count_s")
    levels, avg = means(n, t)
    return {
        str(int(level)): {
            "runs": int((n == level).sum()),
            "count_s": rounded(mean, 1),
            "min_s": rounded(t[n == level].min(), 1),
            "max_s": rounded(t[n == level].max(), 1),
            "efficiency_pct": rounded(100 * avg[0] / mean, 0),
        }
        for level, mean in zip(levels, avg, strict=True)
    }


def fit_all(rows):
    """Reports and curves of the Amdahl fits, by name."""
    return {name: fit_report(select(rows, campaign, key, limit), key) for name, campaign, key, limit in FITS}


def summarise(rows):
    return {
        "input": input_summary(rows),
        "shuffle_wait_limit_s": int(SHUFFLE_WAIT_LIMIT),
        "runs": run_counts(rows),
        "campaigns": {c: campaign_summary(rows, c) for c in (NOV, NOV29, DEC)},
        "amdahl": {name: report for name, (report, _curve) in fit_all(rows).items()},
        "constant_load": {str(files): constant_load_summary(r) for files, r in constant_load(rows).items()},
        "cores_per_worker": cores_summary(),
        "local": local_summary(),
        "details": details(rows),
    }


def main():
    with open(RESULTS / "summary.json", "w", encoding="utf-8") as handle:
        json.dump(summarise(load()), handle, indent=2, sort_keys=True)
        handle.write("\n")
    print("numbers written to results/summary.json")


if __name__ == "__main__":
    main()
