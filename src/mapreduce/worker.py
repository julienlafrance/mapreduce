"""
Worker: runs the commands of the master, and exchanges data directly with the other workers.

Started by WorkerManager. A command is a JSON line {"command": name, ...arguments}; the reply is
{"result": ...} or {"error": ...}. The worker stops as soon as the master closes the connection.
"""

import contextlib
import json
import multiprocessing
import os
import resource
import shutil
import signal
import socket
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

from mapreduce.exchange import Exchange
from mapreduce.languages import count_languages_on_cores
from mapreduce.sorting import SortPlan, histograms, partition_on_cores, sort_pairs
from mapreduce.wordcount import count_with_python, count_with_rust
from mapreduce.worker_manager import LOCAL_HOST, WORK_ROOT

MASTER_TIMEOUT = 120  # seconds: without a connection from the master, the worker stops
INPUT_CACHE = Path("/var/tmp")


class Worker:
    """Each public method is a command."""

    def __init__(self, worker_id: int, hosts: list, base_port: int, cores: int = 1, use_rust: bool = False):
        self._id = worker_id
        self._addresses = [(host, base_port + i) for i, host in enumerate(hosts)]
        self._cores = cores
        self._count = count_with_rust if use_rust else count_with_python
        self._local = set(hosts) == {LOCAL_HOST}
        self._bind_host = LOCAL_HOST if self._local else ""  # "": all interfaces
        self._pid = os.getpid()
        self._work_dir = Path(tempfile.mkdtemp(prefix=f"mapreduce-{self._pid}-", dir=WORK_ROOT))
        self._sorted_path = self._work_dir / f"sorted_part_{worker_id}.txt"
        self._paths = []
        self._outgoing = []  # one list of (word, count) pairs per worker
        self._incoming = []
        self._exchange = None
        self._counts = {}  # words owned by this worker, with their final counts
        self._metrics = {}

    def status(self) -> dict:
        """What it takes to stop this worker from another machine, with its child processes."""
        return {"pid": self._pid, "work_dir": str(self._work_dir)}

    def hidden_paths(self, paths: list) -> list:
        """Those of these paths that do not exist on this machine."""
        return [path for path in paths if not os.path.exists(path)]

    def load_files(self, paths: list):
        """Files to count: read in place in local mode, otherwise copied to a disk of this machine."""
        self._paths = paths if self._local else [str(_cached_copy(Path(path))) for path in paths]

    def count(self) -> int:
        """First job: count the words, group them by destination worker, return the number of occurrences."""
        self._metrics["memory_before_mib"] = _memory_mib()
        partitions, times = self._count(self._paths, len(self._addresses), self._cores)
        self._outgoing = [list(partition.items()) for partition in partitions]
        self._metrics.update(times, memory_after_mib=_memory_mib())
        return sum(sum(partition.values()) for partition in partitions)

    def exchange_open(self):
        """To be run by all workers before the first exchange_send."""
        self._exchange = Exchange(self._id, self._addresses, self._bind_host)

    def exchange_send(self):
        """Send each worker the share prepared by count or sort_partition."""
        started = time.perf_counter()
        self._exchange.send(self._outgoing)
        self._outgoing = []
        self._metrics.setdefault("shuffle_send_time", time.perf_counter() - started)

    def exchange_finish(self):
        """Wait for the share sent by each worker; fail if one is missing."""
        self._incoming = self._exchange.finish()
        if "bytes_sent" not in self._metrics:  # the metrics describe the first exchange
            self._metrics.update(self._exchange.stats)

    def reduce(self):
        """Add up the counts received for each word."""
        started = time.perf_counter()
        counts = {}
        for pairs in self._incoming:
            for word, count in pairs:
                counts[word] = counts.get(word, 0) + count
        self._counts, self._incoming = counts, []
        self._metrics["reduce_time"] = time.perf_counter() - started

    def metrics(self) -> dict:
        """Durations, volumes and totals of the first job."""
        totals = {"distinct_words": len(self._counts), "total_words": sum(self._counts.values())}
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
        return {**self._metrics, **totals, "memory_peak_mib": peak}

    def sort_histograms(self) -> dict:
        """Second job: what the master needs to share out the sort."""
        frequencies, prefixes = histograms(self._counts)
        return {"frequencies": list(frequencies.items()), "prefixes": list(prefixes.items())}

    def sort_partition(self, plan: dict):
        """Group the counted words by destination worker, following the plan of the master."""
        pairs = list(self._counts.items())
        self._outgoing = partition_on_cores(pairs, SortPlan(**plan), len(self._addresses), self._cores)

    def sort_write(self):
        """Sort the received pairs and write them, one "word:count" line per word."""
        pairs = [pair for received in self._incoming for pair in received]
        self._incoming = []
        with open(self._sorted_path, "w", encoding="utf-8") as f:
            f.writelines(f"{word}:{count}\n" for word, count in sort_pairs(pairs))

    def sort_check(self) -> dict:
        """Read the written file again: the master compares these totals with those of the count."""
        words = occurrences = 0
        with open(self._sorted_path, encoding="utf-8") as f:
            for line in f:
                words += 1
                occurrences += int(line.rsplit(":", 1)[1])
        return {"words": words, "occurrences": occurrences, "bytes": self._sorted_path.stat().st_size}

    def sort_copy(self, directory: str) -> tuple:
        """Copy the sorted part to the output directory; return its name and size."""
        shutil.copy(self._sorted_path, directory)
        return self._sorted_path.name, self._sorted_path.stat().st_size

    def languages(self) -> dict:
        """Third job: languages of the most frequent words of this worker."""
        return count_languages_on_cores(self._counts, self._cores)

    def _serve(self):
        """Run the commands of the master until it closes the connection."""
        signal.signal(signal.SIGINT, self._on_signal)
        signal.signal(signal.SIGTERM, self._on_signal)
        with socket.create_server((self._bind_host, self._addresses[self._id][1])) as server:
            server.settimeout(MASTER_TIMEOUT)
            connection, _address = server.accept()
        threading.Thread(target=self._watch_master, args=(connection,), daemon=True).start()
        for line in connection.makefile("r", encoding="utf-8"):
            print(line[:200].strip(), flush=True)
            connection.sendall((json.dumps(self._execute(json.loads(line))) + "\n").encode())
        threading.Event().wait()  # _watch_master ends the process

    def _execute(self, request: dict) -> dict:
        name = request.pop("command")
        try:
            if name.startswith("_"):
                raise ValueError(f"command refused: {name}")
            return {"result": getattr(self, name)(**request)}
        except Exception as e:  # reported to the master, which stops the job
            traceback.print_exc()
            return {"error": f"{type(e).__name__}: {e}"}

    def _watch_master(self, connection: socket.socket):
        """
        Stop the worker when the master goes away, even during a command.

        Without this thread, a worker waiting for the data of another one would only notice after minutes.
        """
        with contextlib.suppress(OSError):
            while connection.recv(1, socket.MSG_PEEK):  # a command that _serve has not read yet
                time.sleep(0.05)
        for child in multiprocessing.active_children():
            child.kill()
        self._remove_work_dir()
        os._exit(0)

    def _on_signal(self, _signal, _frame):
        self._remove_work_dir()
        os._exit(1)

    def _remove_work_dir(self):
        shutil.rmtree(self._work_dir, ignore_errors=True)


def _cached_copy(source: Path) -> Path:
    """Copy a file to /var/tmp, unless the copy of an earlier run is up to date."""
    copy = INPUT_CACHE / source.name
    wanted = source.stat()
    if copy.exists():
        found = copy.stat()
        if (found.st_size, int(found.st_mtime)) == (wanted.st_size, int(wanted.st_mtime)):
            return copy
    return Path(shutil.copy2(source, copy))


def _memory_mib() -> float:
    """Resident memory of the process."""
    pages = int(Path("/proc/self/statm").read_text().split()[1])
    return pages * resource.getpagesize() / 1024**2


def main():
    settings = json.loads(sys.argv[1])
    if os.getpgrp() != os.getpid():  # own group, to stop the worker and its children and nothing else
        os.setpgrp()
    worker = Worker(**settings)
    try:
        worker._serve()
    finally:
        worker._remove_work_dir()


if __name__ == "__main__":
    main()
