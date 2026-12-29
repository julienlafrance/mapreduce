"""The mapreduce command: reads the options, chooses the machines, runs the jobs, writes the reports."""

import argparse
import importlib.util
import sys
from pathlib import Path

from mapreduce.config import Config
from mapreduce.master import JOBS, Master
from mapreduce.reports import save_reports
from mapreduce.worker_manager import LOCAL_HOST, MapReduceError, WorkerManager

EXAMPLES = """
Examples:
  %(prog)s 4 --local --data-dir demo/corpus
  %(prog)s 8 --cluster --cores-per-worker 10     (inventory: see mapreduce-cluster --help)
  %(prog)s --hosts node1,node2 --data-dir /shared/texts --output-dir /shared/results

With --cluster or --hosts, the project, its Python environment, --data-dir and --output-dir must have the
same path on all machines, and ssh must connect without a password. Workers then listen on all interfaces
without authentication: use a trusted network only.
"""


def parse_arguments(arguments: list | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="mapreduce",
        description="Distributed MapReduce: word count, sort by frequency, languages",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=EXAMPLES,
    )
    add = parser.add_argument
    add("num_workers", type=_positive, nargs="?", help="number of workers (default: one per host of --hosts)")
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--local", action="store_true", help="workers on this machine")
    where.add_argument("--hosts", type=lambda text: text.split(","), help="[user@]machine,... through ssh")
    where.add_argument("--cluster", action="store_true", help="free machines of the inventory, through ssh")
    add("--config", help="configuration file (default: config.ini)")
    add("--data-dir", help="directory of the files to process")
    add("--output-dir", help="directory of the results (default: output)")
    add("--cores-per-worker", type=_positive, default=1, metavar="N", help="cores per worker (default: 1)")
    add("--files-per-worker", type=_positive, default=1, metavar="N", help="files per worker (default: 1)")
    add("--base-port", type=_positive, help="worker i uses ports base+i and base+1000+i (default: 30000)")
    add("--stop-after", type=int, choices=(1, 2, 3), default=3, help="1: count, 2: sort, 3: languages")
    add(
        "--timeout",
        type=_positive,
        default=600,
        metavar="S",
        help="longest wait for a reply (default: 600)",
    )
    add("--rust", action="store_true", help="count with the Rust module (make rust)")
    add("--save-detailed", action="store_true", help="also write the metrics of each worker")
    add("-q", "--quiet", action="store_true", help="print errors only")

    options = parser.parse_args(arguments)
    if options.hosts is None and options.num_workers is None:
        parser.error("--local and --cluster need a number of workers")
    if options.hosts and len(options.hosts) < (options.num_workers or 1):
        parser.error(f"{options.num_workers} workers requested, {len(options.hosts)} host(s) given")
    try:
        config = Config(options.config)
    except OSError as e:
        parser.error(str(e))
    options.data_dir = options.data_dir or config.data_dir
    if not options.data_dir:
        parser.error("give --data-dir, DATA_DIR or data_dir in config.ini")
    options.output_dir = Path(options.output_dir or config.output_dir)
    options.base_port = options.base_port or config.base_port
    options.settings = config
    return options


def choose_hosts(options: argparse.Namespace) -> list:
    if options.local:
        return [LOCAL_HOST] * options.num_workers
    if options.hosts:
        return options.hosts[: options.num_workers]
    return select_machines(
        options.settings, options.num_workers, options.cores_per_worker, options.files_per_worker
    )


def select_machines(config: Config, count: int, cores_per_worker: int, files_per_worker: int) -> list:
    """Free machines of the inventory; with several files per worker, those with most memory first."""
    from mapreduce.inventory import Inventory, selection_rules  # needs duckdb, which is optional

    with Inventory(config.db_path) as inventory:
        hosts = inventory.select(count, **selection_rules(config, cores_per_worker, files_per_worker))
    if len(hosts) < count:
        raise MapReduceError(
            f"{count} machines requested, {len(hosts)} available (see mapreduce-cluster status)"
        )
    return hosts


def print_result(run, last_job: int, reports: list):
    durations = [run.times[name] for name in ("count_job", "sort_job", "languages")[:last_job]]
    if run.files_found > len(run.files):
        print(f"{len(run.files)} files processed out of {run.files_found} (see --files-per-worker)")
    print(f"{run.words:,} words, {run.distinct_words:,} distinct, in {len(run.files)} files")
    for job, duration in zip(JOBS, durations, strict=False):
        print(f"  {job:9} {duration:7.2f} s")
    for path in reports:
        print(f"  {path}")


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def main():
    options = parse_arguments()
    try:
        if options.rust and importlib.util.find_spec("mapreduce_rust") is None:
            raise MapReduceError("--rust requested, but the module is not built (make rust)")
        manager = WorkerManager(
            choose_hosts(options),
            options.base_port,
            options.output_dir / "logs",
            options.cores_per_worker,
            options.rust,
            options.timeout,
        )
        master = Master(manager, options.data_dir, options.output_dir, options.files_per_worker)
        run = master.run(last_job=options.stop_after)
    except MapReduceError as e:
        sys.exit(f"FAILED: {e}")
    reports = save_reports(run, options.output_dir, options.save_detailed)
    if not options.quiet:
        print_result(run, options.stop_after, reports)


if __name__ == "__main__":
    main()
