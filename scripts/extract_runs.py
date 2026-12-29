#!/usr/bin/env python3
"""Build results/runs.csv from the raw run logs in results/raw/ (standard library only).

The logs are in French. One output line per run, and its status is derived from the rules below. Only one
value does not come from the logs: FINAL_SORT_CODE, the date of a commit of the private history.
"""

import csv
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "results" / "raw"

SHUFFLE_WAIT_LIMIT = 300.0  # s: the master stops waiting for missing messages after this delay
WORD_TOLERANCE = 1e-4  # relative gap to the largest total of the campaign, same input
FINAL_SORT_CODE = "20251201_0242"  # last change to the sort job; earlier runs time older versions


def number(pattern, text, cast=float):
    match = re.search(pattern, text, re.M)
    return cast(match.group(1).replace(",", "")) if match else None


def worker_stat(name, text):
    match = re.search(rf"^\| {name} \| ([\d.]+)s \| ([\d.]+)s \| ([\d.]+)s \|", text, re.M)
    return [float(v) for v in match.groups()] if match else [None] * 3


def parse(path):
    text = path.read_text(encoding="utf-8")
    parts = re.split(r"^## .*?(?=[23]ème MapReduce)", text, flags=re.M)
    count = parts[0]
    sort = next((p for p in parts[1:] if p.startswith("2ème")), "")
    lang = next((p for p in parts[1:] if p.startswith("3ème")), "")

    def ph(name, section):
        match = re.search(rf"^\| {name} \| ([\d.]+)s", section, re.M)
        return float(match.group(1)) if match else None

    map_min, map_max, map_mean = worker_stat("MAP", count)
    combine_min, _, _ = worker_stat("COMBINE", count)
    start = path.name[:15]
    run = {
        "run_id": start,
        "campaign": path.parent.name,
        "started": f"{start[:4]}-{start[4:6]}-{start[6:8]} {start[9:11]}:{start[11:13]}:{start[13:15]}",
        "workers": number(r"\*\*Workers:\*\* (\d+)", count, int),
        "cores_per_worker": number(r"\*\*Cores per worker:\*\* (\d+)", count, int),
        "files": number(r"\*\*Files processed:\*\* (\d+)", count, int),
        "volume_mib": number(r"Total data size:\*\* ([\d.]+) MB", count),
        "count_s": number(r"\| \*\*PIPELINE\*\* \| \*\*([\d.]+)s", count),
        "count_throughput_mib_s": number(r"\*\*Throughput:\*\* ([\d.]+) MB/s", count),
        "count_map_s": ph("MAP", count),
        "count_shuffle_s": ph("SHUFFLE", count),
        "count_reduce_s": ph("REDUCE", count),
        "overlap_combine_s": ph("COMBINE", count),
        "overlap_sort_s": ph("SORT", count),
        "sort_s": number(r"\| \*\*TOTAL MR2\*\* \| \*\*([\d.]+)s", sort),
        "sort_histogram_s": ph("HISTOGRAM", sort),
        "sort_distribute_s": ph("DISTRIBUTE", sort),
        "sort_shuffle_s": ph("SHUFFLE", sort),
        "sort_local_sort_s": ph("SORT", sort),
        "language_s": number(r"\| Temps TOTAL \| ([\d.]+)s", lang),
        "pipeline_s": None,
        "count_wall_s": number(r"\| \*\*TOTAL\*\* \| \*\*([\d.]+)s", count),
        "overhead_s": number(r"\| \*\*OVERHEAD\*\* \| \*\*([\d.]+)s", count),
        "startup_s": number(r"^\| Workers startup \| ([\d.]+)s", count),
        "file_listing_s": number(r"^\| File listing \| ([\d.]+)s", count),
        "file_distribution_s": number(r"^\| File distribution \| ([\d.]+)s", count),
        "shutdown_s": number(r"^\| Workers shutdown \| ([\d.]+)s", count),
        "uncovered_s": None,
        "worker_map_min_s": map_min,
        "worker_map_max_s": map_max,
        "worker_map_mean_s": map_mean,
        "worker_combine_min_s": combine_min,
        "top10pct_occurrences": number(r"Mots analysés \| ([\d,]+)", lang, int),
        "final_sort_code": "yes" if start >= FINAL_SORT_CODE else "no",
    }
    if run["language_s"] is not None:
        run["pipeline_s"] = round(run["count_s"] + run["sort_s"] + run["language_s"], 2)
    before_the_end = ("count_s", "startup_s", "file_listing_s", "file_distribution_s")
    run["uncovered_s"] = round(run["count_wall_s"] - sum(run[key] for key in before_the_end), 2)
    detailed = path.with_name(path.name.replace("SUMMARY", "DETAILED"))
    received = None
    if detailed.exists():
        received = [
            int(n)
            for n in re.findall(r"SHUFFLE received \| (\d+) messages", detailed.read_text(encoding="utf-8"))
        ]
        assert len(received) == run["workers"], path.name
    run["workers_missing_messages"] = (
        None if received is None else sum(n < run["workers"] - 1 for n in received)
    )
    run["raw_file"] = str(path.relative_to(ROOT / "results"))
    return run


def set_status(run, reference):
    total = run["top10pct_occurrences"]
    ref = reference.get((run["campaign"], run["files"]))
    missing = None if total is None or ref is None else 1 - total / ref
    run["missing_words_pct"] = None if missing is None else round(100 * missing, 4)
    evidence, reasons = ["no 300 s wait"], []
    if missing is not None:
        evidence.append("word total")
        if missing > WORD_TOLERANCE:
            reasons.append(f"{100 * missing:.1f}% of the occurrences missing")
    if run["workers_missing_messages"] is not None:
        evidence.append("messages received")
        if run["workers_missing_messages"]:
            reasons.append(f"{run['workers_missing_messages']} workers missed at least one message")
    if run["count_shuffle_s"] >= SHUFFLE_WAIT_LIMIT:
        run["status"] = "timeout"
        reasons.insert(0, "shuffle waited 300 s or more for messages that never came")
    else:
        run["status"] = "incomplete" if reasons else "complete"
    run["status_reason"] = "; ".join(reasons)
    run["status_evidence"] = "; ".join(evidence) if run["status"] == "complete" else ""


def main():
    runs = [parse(p) for p in RAW.glob("*/*_SUMMARY.md")]
    runs.sort(key=lambda r: r["run_id"])
    # A reference total needs several runs on the same input.
    totals = {}
    for r in runs:
        if r["top10pct_occurrences"] is not None:
            totals.setdefault((r["campaign"], r["files"]), []).append(r["top10pct_occurrences"])
    reference = {key: max(values) for key, values in totals.items() if len(values) > 1}
    for r in runs:
        set_status(r, reference)
    out = ROOT / "results" / "runs.csv"
    with open(out, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, runs[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(runs)
    print(f"{len(runs)} runs written to {out.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
