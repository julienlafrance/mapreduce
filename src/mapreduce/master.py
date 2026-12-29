"""
Master: runs the three jobs on the workers and checks that no word is lost.

The master never sees the words: it sends commands and receives counters. Each command is a barrier, over
when every worker has replied.
"""

import time
import uuid
from collections import Counter
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path

from mapreduce.sorting import make_plan
from mapreduce.worker_manager import MapReduceError, WorkerManager

SHARED_DIR_DELAY = 10  # seconds given to a shared directory to show a new file
MUST_BE_SHARED = "the data and output directories must be shared by all machines, at the same path"
JOBS = ("count", "sort", "languages")


@dataclass
class Run:
    """What a run processed and measured; the reports use nothing else."""

    hosts: list
    cores_per_worker: int
    started: datetime = field(default_factory=datetime.now)
    files: list = field(default_factory=list)
    files_found: int = 0  # in the data directory, used or not
    input_bytes: int = 0
    times: dict = field(default_factory=dict)  # seconds, on the clock of the master
    worker_metrics: list = field(default_factory=list)
    words: int = 0
    distinct_words: int = 0
    sorted_words: list = field(default_factory=list)  # distinct words sorted by each worker
    languages: Counter = field(default_factory=Counter)

    @contextmanager
    def timed(self, name: str):
        """Add the duration of the block to times[name]."""
        started = time.perf_counter()
        try:
            yield
        finally:
            self.times[name] = self.times.get(name, 0.0) + time.perf_counter() - started


class Master:
    """A complete run, from the choice of the files to the sorted parts."""

    def __init__(self, manager: WorkerManager, data_dir: Path, output_dir: Path, files_per_worker: int = 1):
        self.manager = manager
        self.data_dir = Path(data_dir).resolve()
        self.sorted_dir = Path(output_dir).resolve() / "sorted"
        self.files_per_worker = files_per_worker
        self.result = Run([worker.host for worker in manager.workers], manager.cores)

    def run(self, last_job: int = len(JOBS)) -> Run:
        """Run the jobs up to number last_job; raise MapReduceError if a word may be missing."""
        run = self.result
        self._prepare_output()
        self._select_files()
        try:
            with run.timed("until_counted"):
                with run.timed("startup"):
                    self.manager.start()
                self._check_shared_directories()
                with run.timed("load_files"):
                    self.manager.send_to_all("load_files", self._files_of)
                self.count_words()
            if last_job >= 2:
                self.sort_words()
                self.check_nothing_was_lost()
                self.collect_sorted_parts()
            if last_job >= 3:
                with run.timed("languages"):
                    run.languages = sum(map(Counter, self.manager.send_to_all("languages")), Counter())
        finally:
            with run.timed("shutdown"):
                self.manager.stop()
        return run

    def count_words(self):
        """Count, exchange, add up: each word ends on a single worker, with its total count."""
        run = self.result
        with run.timed("count_job"):
            with run.timed("map"):
                counted = sum(self.manager.send_to_all("count"))
            with run.timed("shuffle"):
                self._exchange()
            with run.timed("reduce"):
                self.manager.send_to_all("reduce")
        run.worker_metrics = self.manager.send_to_all("metrics")
        run.words = sum(metrics["total_words"] for metrics in run.worker_metrics)
        run.distinct_words = sum(metrics["distinct_words"] for metrics in run.worker_metrics)
        if run.words != counted:
            raise MapReduceError(f"{counted:,} occurrences counted, {run.words:,} left after the exchange")

    def sort_words(self):
        """Share the words out by frequency, then each worker sorts its part."""
        run = self.result
        with run.timed("sort_job"):
            with run.timed("sort_histograms"):
                replies = self.manager.send_to_all("sort_histograms")
                frequencies, prefixes = (
                    sum((Counter(dict(reply[name])) for reply in replies), Counter())
                    for name in ("frequencies", "prefixes")
                )
            with run.timed("sort_plan"):
                plan = asdict(make_plan(frequencies, prefixes, len(self.manager.workers)))
            with run.timed("sort_partition"):
                self.manager.send_to_all("sort_partition", lambda _worker: {"plan": plan})
            with run.timed("sort_shuffle"):
                self._exchange()
            with run.timed("sort_write"):
                self.manager.send_to_all("sort_write")

    def check_nothing_was_lost(self):
        """The sorted files, read again, must hold exactly what the count produced."""
        parts = self.manager.send_to_all("sort_check")
        self.result.sorted_words = [part["words"] for part in parts]
        words, occurrences = sum(self.result.sorted_words), sum(part["occurrences"] for part in parts)
        if (words, occurrences) != (self.result.distinct_words, self.result.words):
            raise MapReduceError(
                f"The sort does not return what was counted: {self.result.distinct_words:,} distinct words "
                f"and {self.result.words:,} occurrences counted, {words:,} and {occurrences:,} after the sort"
            )

    def collect_sorted_parts(self):
        """
        Have the parts copied to the output directory and wait until they show there.

        If the directory is not shared, a remote worker writes its part on its own machine.
        """
        copies = self.manager.send_to_all("sort_copy", lambda _worker: {"directory": str(self.sorted_dir)})
        missing = {(name, size) for name, size in copies}
        deadline = time.monotonic() + SHARED_DIR_DELAY
        while missing := missing - {(path.name, path.stat().st_size) for path in self.sorted_dir.iterdir()}:
            if time.monotonic() > deadline:
                raise MapReduceError(
                    f"{', '.join(sorted(name for name, _ in missing))} missing or incomplete in "
                    f"{self.sorted_dir}: {MUST_BE_SHARED}"
                )
            time.sleep(0.5)

    def _exchange(self):
        # Three commands and not one: nobody sends before everybody listens
        for step in ("exchange_open", "exchange_send", "exchange_finish"):
            self.manager.send_to_all(step)

    def _prepare_output(self):
        # Parts of an earlier run with more workers would add up to the new ones
        self.sorted_dir.mkdir(parents=True, exist_ok=True)
        for old in self.sorted_dir.glob("sorted_part_*.txt"):
            old.unlink()

    def _select_files(self):
        """Take the first files of the directory, in alphabetical order."""
        wanted = len(self.manager.workers) * self.files_per_worker
        found = sorted(path for path in self.data_dir.glob("*") if path.is_file())
        if len(found) < wanted:
            raise MapReduceError(f"{wanted} files needed, {len(found)} found in {self.data_dir}")
        self.result.files_found = len(found)
        self.result.files = [str(path) for path in found[:wanted]]
        self.result.input_bytes = sum(path.stat().st_size for path in found[:wanted])

    def _check_shared_directories(self):
        """Fail before counting, not after, if a worker cannot see its files or the output directory."""
        marker = str(self.sorted_dir / f".shared-{uuid.uuid4().hex}")
        Path(marker).touch()
        try:
            deadline = time.monotonic() + SHARED_DIR_DELAY
            while any(
                hidden := self.manager.send_to_all(
                    "hidden_paths", lambda w: {"paths": [marker, *self._files_of(w)["paths"]]}
                )
            ):
                if time.monotonic() > deadline:
                    break
                time.sleep(0.5)
        finally:
            Path(marker).unlink()
        blind = [
            f"{worker} cannot see {self.sorted_dir if paths[0] == marker else paths[0]}"
            for worker, paths in zip(self.manager.workers, hidden, strict=True)
            if paths
        ]
        if blind:
            raise MapReduceError(f"{'; '.join(blind)}: {MUST_BE_SHARED}")

    def _files_of(self, worker) -> dict:
        first = worker.id * self.files_per_worker
        return {"paths": self.result.files[first : first + self.files_per_worker]}
