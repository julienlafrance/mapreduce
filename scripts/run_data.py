"""The measurements behind docs/measurements.md: loading, choosing the runs, means."""

import csv
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import numpy as np
from extract_runs import SHUFFLE_WAIT_LIMIT

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"

NOV, NOV29, DEC = "2025-11-21_22", "2025-11-29", "2025-11-30_12-01"
FULL_INPUT = 120  # files in the fixed-size runs
FILES_PER_WORKER = (2, 5, 10)  # constant-load series


def rounded(value, digits=0):
    """Round half up in decimal, so that a mean of 37.55 gives 37.6 and not 37.5."""
    exact = Decimal(str(round(float(value), 9)))
    value = exact.quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP)
    return int(value) if digits == 0 else float(value)


def load():
    text = {
        "run_id",
        "campaign",
        "started",
        "status",
        "status_reason",
        "status_evidence",
        "raw_file",
        "final_sort_code",
    }
    with open(RESULTS / "runs.csv", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    for row in rows:
        for key, value in row.items():
            if key not in text:
                row[key] = float(value) if value else None
        row["workers"], row["files"] = int(row["workers"]), int(row["files"])
    return rows


def select(rows, campaign, key="count_s", max_workers=None):
    """Complete fixed-size runs. The sort job changed during the night of December 1, so anything
    that includes it is restricted to the runs made with its final version."""
    return [
        r
        for r in rows
        if r["campaign"] == campaign
        and r["status"] == "complete"
        and r["files"] == FULL_INPUT
        and r[key] is not None
        and (max_workers is None or r["workers"] <= max_workers)
        and (key.startswith("count") or campaign != DEC or r["final_sort_code"] == "yes")
    ]


def points(runs, key):
    return np.array([r["workers"] for r in runs], float), np.array([r[key] for r in runs], float)


def means(n, t):
    levels = np.unique(n)
    return levels, np.array([t[n == level].mean() for level in levels])


def unattributed(run):
    return run["count_s"] - run["count_map_s"] - run["count_shuffle_s"] - run["count_reduce_s"]


def constant_load(rows):
    """December runs with a fixed number of files per worker. The 120-file runs that have this
    load belong to both series."""
    return {
        f: [
            r
            for r in rows
            if r["campaign"] == DEC and r["status"] == "complete" and r["files"] == f * r["workers"]
        ]
        for f in FILES_PER_WORKER
    }


def read_csv(path):
    with open(RESULTS / path, encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def cores_series():
    """Word count job on 1 to 10 cores per worker, by (workers, files), then by cores. The run whose
    shuffle waited for missing messages is excluded, by the same rule as in runs.csv."""
    out = {}
    for r in read_csv("cores_per_worker_runs.csv"):
        if float(r["shuffle_s"]) < SHUFFLE_WAIT_LIMIT:
            setting = out.setdefault((int(r["workers"]), int(r["files"])), {})
            setting.setdefault(int(r["cores_per_worker"]), []).append(
                (float(r["count_s"]), float(r["map_s"]))
            )
    return {setting: dict(sorted(cores.items())) for setting, cores in sorted(out.items())}


def local_series(name):
    """Trials of one benchmarks/bench.py file, by (engine, workers, cores)."""
    out = {}
    for r in read_csv(f"local/{name}.csv"):
        point = out.setdefault((r["engine"], int(r["workers"]), int(r["cores_per_worker"])), {})
        for key in ("map_s", "count_job_s", "sort_job_s", "total_s"):
            point.setdefault(key, []).append(float(r[key]))
    return out
