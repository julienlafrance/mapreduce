"""Reports of a run in Markdown: summary, metrics of each worker, languages."""

import statistics
from pathlib import Path

MIB = 1024**2
WORKER_TIMES = {
    "map_time": "MAP",
    "combine_time": "COMBINE",
    "shuffle_send_time": "SHUFFLE send",
    "reduce_time": "REDUCE",
}
WORKER_MEMORY = {
    "memory_before_mib": "Mem before count",
    "memory_after_mib": "Mem after count",
    "memory_peak_mib": "Mem peak",
}
MEMORY_NOTE = (
    "Memory of the worker's main process during job 1. The processes that count in Python are not included."
)


def save_reports(run, output_dir: Path, detailed: bool) -> list:
    """Write the reports and return their paths."""
    cores = run.cores_per_worker
    name = f"{run.started:%Y%m%d_%H%M%S}_{len(run.hosts)}w_{cores}c_{len(run.files)}files"
    reports = {"SUMMARY": summary(run)}
    if detailed:
        reports["DETAILED"] = details(run)
    if run.languages:
        reports["LANGUAGES"] = languages(run)
    paths = []
    for kind, text in reports.items():
        paths.append(Path(output_dir) / f"{name}_{kind}.md")
        paths[-1].write_text(text, encoding="utf-8")
    return paths


def summary(run) -> str:
    """Settings, totals and duration of each phase."""
    t = run.times
    count = t["count_job"]
    mebibytes = run.input_bytes / MIB
    lines = [
        "# MapReduce Summary",
        "",
        f"**Date:** {run.started:%Y-%m-%d %H:%M:%S}",
        "",
        "## Configuration",
        "",
        f"- **Workers:** {len(run.hosts)}",
        f"- **Cores per worker:** {run.cores_per_worker}",
        f"- **Files processed:** {len(run.files)}",
        f"- **Total data size:** {mebibytes:.1f} MiB",
        "",
        "## Results",
        "",
        f"- **Total words:** {run.words:,}",
        f"- **Distinct words:** {run.distinct_words:,}",
        f"- **Count throughput:** {mebibytes / count:.1f} MiB/s",
        "",
        "## Job 1: word count",
        "",
        *table(("Phase", "Time", "Share"), _phases(t, count)),
        "",
        "Outside the count:",
        "",
        *table(
            ("Phase", "Time"),
            [
                ("Workers startup", _s(t["startup"])),
                ("File distribution", _s(t["load_files"])),
                ("Workers shutdown", _s(t["shutdown"])),
                ("**From start to end of count**", _s(t["until_counted"])),
            ],
        ),
        "",
        "## Worker metrics",
        "",
        *table(("Metric", "Min", "Max", "Avg", "Std", "CV"), _spread(run.worker_metrics)),
        "",
        MEMORY_NOTE,
    ]
    if "sort_job" in t:
        lines += [
            "",
            "## Job 2: distributed sort",
            "",
            *table(
                ("Phase", "Time", "Description"),
                [
                    ("HISTOGRAMS", _s(t["sort_histograms"]), "frequencies and prefixes of each worker"),
                    ("PLAN", _s(t["sort_plan"]), "boundaries between workers"),
                    ("PARTITION", _s(t["sort_partition"]), "words grouped by destination"),
                    ("SHUFFLE", _s(t["sort_shuffle"]), "exchange between workers"),
                    ("SORT", _s(t["sort_write"]), "local sort and write"),
                    ("**SORT TOTAL**", f"**{_s(t['sort_job'])}**", ""),
                ],
            ),
            "",
            f"Distinct words per worker: {' / '.join(f'{words:,}' for words in run.sorted_words)}",
        ]
    if "languages" in t:
        lines += ["", "## Job 3: languages", "", f"Total time: {_s(t['languages'])}"]
        lines += ["", *_language_table(run, limit=10)]
    return "\n".join(lines) + "\n"


def details(run) -> str:
    """Machine and measurements of each worker."""
    lines = ["# MapReduce Detailed Metrics", "", f"**Date:** {run.started:%Y-%m-%d %H:%M:%S}"]
    for number, (host, metrics) in enumerate(zip(run.hosts, run.worker_metrics, strict=True)):
        rows = [(label, _s(metrics[key])) for key, label in WORKER_TIMES.items()]
        rows += [(label, f"{metrics[key]:.1f} MiB") for key, label in WORKER_MEMORY.items()]
        rows += [
            ("Data sent", f"{metrics['bytes_sent'] / MIB:.2f} MiB"),
            ("Data received", f"{metrics['bytes_received'] / MIB:.2f} MiB"),
            ("Distinct words", f"{metrics['distinct_words']:,}"),
        ]
        lines += ["", f"## Worker {number} ({host})", "", *table(("Metric", "Value"), rows)]
    return "\n".join(lines) + "\n"


def languages(run) -> str:
    """Share of each language, over the 10% most frequent words of each worker."""
    return "\n".join(
        [
            "# Languages",
            "",
            f"**Date:** {run.started:%Y-%m-%d %H:%M:%S}",
            "",
            "Guessed word by word, over the 10% most frequent words of each worker.",
            'Words shorter than three letters are "unknown".',
            "",
            *_language_table(run),
            "",
        ]
    )


def table(header: tuple, rows: list) -> list:
    """Lines of a Markdown table."""
    return [
        "| " + " | ".join(map(str, header)) + " |",
        "|" + "---|" * len(header),
        *("| " + " | ".join(map(str, row)) + " |" for row in rows),
    ]


def _s(seconds: float) -> str:
    return f"{seconds:.2f}s"


def _phases(times: dict, total: float) -> list:
    rows = [
        (label, _s(times[key]), f"{times[key] / total:.1%}")
        for label, key in (("MAP", "map"), ("SHUFFLE", "shuffle"), ("REDUCE", "reduce"))
    ]
    return [*rows, ("**COUNT TOTAL**", f"**{_s(total)}**", "**100%**")]


def _spread(worker_metrics: list) -> list:
    rows = []
    for keys, unit in ((WORKER_TIMES, "s"), (WORKER_MEMORY, " MiB")):
        for key, label in keys.items():
            values = [metrics[key] for metrics in worker_metrics]
            mean, deviation = statistics.mean(values), statistics.pstdev(values)
            cells = [f"{value:.2f}{unit}" for value in (min(values), max(values), mean, deviation)]
            rows.append((label, *cells, f"{deviation / mean if mean else 0:.1%}"))
    return rows


def _language_table(run, limit: int | None = None) -> list:
    total = run.languages.total()
    rows = [
        (rank, language, f"{count:,}", f"{count / total:.2%}")
        for rank, (language, count) in enumerate(_ranked(run.languages)[:limit], 1)
    ]
    return table(("Rank", "Language", "Occurrences", "Share"), rows)


def _ranked(counts: dict) -> list:
    return sorted(counts.items(), key=lambda pair: (-pair[1], pair[0]))
