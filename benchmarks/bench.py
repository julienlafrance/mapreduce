#!/usr/bin/env python3
"""
Reproducible timings in local mode, one trial per line in a CSV file.

    bench.py engines  Python against Rust, with 1, 2 and 4 cores per worker
    bench.py scaling  1, 2, 4 and 8 workers of one core, same corpus

The first result is compared with an independent count, the others with this first result.
"""

import argparse
import csv
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time
from importlib.util import find_spec
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FIELDS = [
    "engine",
    "workers",
    "cores_per_worker",
    "trial",
    "map_s",
    "count_job_s",
    "sort_job_s",
    "total_s",
    "words",
    "distinct_words",
]


def corpus(directory: Path, files: int, size_mib: float) -> Path:
    """Synthetic corpus, built once and then reused."""
    path = directory / f"corpus-{files}x{size_mib:g}MiB"
    if not path.exists():
        partial = path.with_suffix(".partial")
        shutil.rmtree(partial, ignore_errors=True)
        script = ROOT / "demo" / "make_corpus.py"
        subprocess.run([sys.executable, script, partial, str(files), str(size_mib)], check=True)
        partial.rename(path)
    return path


def digest(sorted_dir: Path) -> str:
    """Hash of the whole "word:count" set, whatever the split between workers."""
    paths = sorted_dir.glob("sorted_part_*.txt")
    lines = sorted(line for path in paths for line in path.read_bytes().splitlines(keepends=True))
    return hashlib.sha256(b"".join(lines)).hexdigest()


def number(pattern: str, text: str) -> str:
    return re.search(pattern, text).group(1).replace(",", "")


def run(data: Path, engine: str, workers: int, cores: int, output: Path) -> dict:
    files = len(list(data.iterdir()))
    command = [sys.executable, "-m", "mapreduce.cli", str(workers), "--local", "-q"]
    command += ["--data-dir", data, "--output-dir", output, "--stop-after", "2"]
    command += ["--files-per-worker", str(files // workers), "--cores-per-worker", str(cores)]
    start = time.time()
    done = subprocess.run(command + ["--rust"] * (engine == "rust"), capture_output=True, text=True)
    total = time.time() - start
    if done.returncode:
        sys.exit(f"Failed ({engine}, {workers} workers, {cores} cores): {done.stderr.strip()}")
    summary = next(output.glob("*_SUMMARY.md")).read_text(encoding="utf-8")
    return {
        "engine": engine,
        "workers": workers,
        "cores_per_worker": cores,
        "map_s": number(r"\| MAP \| ([\d.]+)s", summary),
        "count_job_s": number(r"\| \*\*COUNT TOTAL\*\* \| \*\*([\d.]+)s", summary),
        "sort_job_s": number(r"\| \*\*SORT TOTAL\*\* \| \*\*([\d.]+)s", summary),
        "total_s": f"{total:.2f}",
        "words": number(r"Total words:\*\* ([\d,]+)", summary),
        "distinct_words": number(r"Distinct words:\*\* ([\d,]+)", summary),
    }


def machine(data: Path) -> dict:
    cpu = re.findall(r"model name\s*: (.*)", Path("/proc/cpuinfo").read_text())
    commit = subprocess.run(
        ["git", "-C", ROOT, "rev-parse", "HEAD"], capture_output=True, text=True
    ).stdout.strip()
    return {
        "cpu": cpu[0] if cpu else platform.machine(),
        "cpus": os.cpu_count(),
        "load_before": os.getloadavg()[0],
        "python": platform.python_version(),
        "commit": commit or None,
        "corpus": data.name,
        "corpus_bytes": sum(path.stat().st_size for path in data.iterdir()),
    }


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("what", choices=["engines", "scaling"])
    parser.add_argument(
        "--size", type=float, default=200, help="total size of the corpus in MiB (default: 200)"
    )
    parser.add_argument("--trials", type=int, default=3, help="trials per point (default: 3)")
    parser.add_argument("--engine", choices=["python", "rust"], default="python", help="for scaling")
    parser.add_argument("--out", type=Path, default=Path("output/bench"), help="output directory")
    args = parser.parse_args()

    if args.what == "engines":
        points = [(engine, 4, cores) for cores in (1, 2, 4) for engine in ("python", "rust")]
        files, name = 4, "python_vs_rust.csv"
    else:
        points = [(args.engine, workers, 1) for workers in (1, 2, 4, 8)]
        files, name = 8, f"scaling_{args.engine}.csv"
    if any(engine == "rust" for engine, _, _ in points) and find_spec("mapreduce_rust") is None:
        sys.exit("The Rust module is not built: run make rust first")

    args.out.mkdir(parents=True, exist_ok=True)
    data = corpus(args.out, files, args.size / files)
    info = machine(data)
    path = args.out / name
    reference = None
    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, FIELDS)
        writer.writeheader()
        for trial in range(args.trials + 1):  # round 0 is a warm-up, checked but not written
            for engine, workers, cores in points:
                with tempfile.TemporaryDirectory() as output:
                    row = run(data, engine, workers, cores, Path(output))
                    result = digest(Path(output, "sorted"))
                    if reference is None:
                        script = ROOT / "demo" / "check_counts.py"
                        subprocess.run([sys.executable, script, data, Path(output, "sorted")], check=True)
                        reference = result
                if result != reference:
                    sys.exit(f"Different result: {engine}, {workers} workers, {cores} cores")
                label = f"trial {trial}" if trial else "warm-up"
                print(
                    f"{label:8} {engine:6} {workers} workers x {cores}: map {row['map_s']} s, total {row['total_s']} s",
                    flush=True,
                )
                if trial:
                    writer.writerow({**row, "trial": trial})
                    f.flush()
    path.with_suffix(".json").write_text(
        json.dumps(info, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print(f"{path} (machine: {path.with_suffix('.json')})")


if __name__ == "__main__":
    main()
