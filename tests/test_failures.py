"""An incomplete run must stop with a non-zero code and say why."""

import contextlib
import json
import os
import shlex
import signal
import socket
import time
from pathlib import Path

import pytest

from conftest import Job, free_base_port, needs_rust
from mapreduce.worker_manager import MapReduceError, WorkerManager

# Acts on a real worker just before it receives a given command
BEFORE = """
import glob, json, os, signal, time
from mapreduce import worker_manager
original = worker_manager.WorkerManager.send
def send(self, worker, command, **arguments):
    if command == {command!r} and worker.id == 1:
        pid = worker.process.pid
        {action}
    return original(self, worker, command, **arguments)
worker_manager.WorkerManager.send = send
"""
EDIT_PART = """
        path = glob.glob(worker_manager.WORK_ROOT + f"/mapreduce-{pid}-*/sorted_part_1.txt")[0]
        lines = open(path, encoding="utf-8").read().splitlines(True)
"""

# Starts worker 1 with an exchange that loses a pair
DROP_ONE_PAIR = """
from mapreduce import worker_manager
LOSSY_WORKER = '''
from mapreduce import worker
finish = worker.Exchange.finish
def lossy_finish(self):
    received = finish(self)
    next(pairs for pairs in received if pairs).pop()
    return received
worker.Exchange.finish = lossy_finish
worker.main()
'''
original = worker_manager.WorkerManager.launch_command
def launch_command(self, worker):
    program, *_module, settings = original(self, worker)
    return [program, "-c", LOSSY_WORKER, settings] if worker.id == 1 else original(self, worker)
worker_manager.WorkerManager.launch_command = launch_command
"""


def test_slow_worker_loses_no_word(corpus, expected, tmp_path):
    """A late worker receives the data of the sort before being told to send its own."""
    patch = BEFORE.format(command="exchange_send", action="time.sleep(0.5)")
    job = Job(corpus, tmp_path, patch=patch)
    assert (job.code, job.words()) == (0, expected), job.err


def assert_failure(job, message):
    assert job.code == 1
    assert "FAILED" in job.err
    assert message in job.err
    assert job.parts() == []  # no partial result that would pass for a complete one


@pytest.mark.parametrize("args", [[], pytest.param(["--rust"], marks=needs_rust)], ids=["python", "rust"])
def test_worker_error(corpus, tmp_path, args):
    remove = "os.remove(sorted(glob.glob(DATA + '/*'))[1])"  # the file of worker 1 disappears
    data = tmp_path / "data"
    data.mkdir()
    for path in corpus.iterdir():
        os.link(path, data / path.name)
    patch = f"DATA = {str(data)!r}\n" + BEFORE.format(command="count", action=remove)
    assert_failure(
        Job(data, tmp_path / "out", *args, patch=patch), "Worker 1 (127.0.0.1), count: FileNotFoundError"
    )


def test_worker_killed(corpus, tmp_path):
    patch = BEFORE.format(command="exchange_send", action="os.kill(pid, signal.SIGKILL)")
    assert_failure(Job(corpus, tmp_path, patch=patch), "Worker 1 (127.0.0.1), exchange_send")


def running_in(groups: list) -> list:
    """Live processes of these groups (a dead one may stay visible in a container)."""
    alive = []
    for stat in Path("/proc").glob("[0-9]*/stat"):
        with contextlib.suppress(OSError):  # ended in the meantime
            state, _, group = stat.read_text().rsplit(")", 1)[1].split()[:3]
            if int(group) in groups and state != "Z":
                alive.append(stat.parent.name)
    return alive


def test_master_killed_during_the_exchange(corpus, tmp_path):
    """Worker 0, busy waiting for the data of worker 1, must leave all the same."""
    pids = tmp_path / "pids"
    action = f"open({str(pids)!r}, 'w').write(' '.join(str(w.process.pid) for w in self.workers))\n"
    action += "        time.sleep(0.5)\n"
    action += "        waiting = json.dumps(dict(command='exchange_finish')) + chr(10)\n"
    action += "        self.workers[0].connection.sendall(waiting.encode())\n"
    action += "        time.sleep(0.5); os.kill(os.getpid(), signal.SIGKILL)"
    job = Job(corpus, tmp_path / "out", patch=BEFORE.format(command="exchange_send", action=action))
    assert job.code == -signal.SIGKILL
    groups = [int(pid) for pid in pids.read_text().split()]
    deadline = time.time() + 5
    while running_in(groups) and time.time() < deadline:
        time.sleep(0.1)
    assert running_in(groups) == []


def test_worker_frozen(corpus, tmp_path):
    """A frozen worker cannot stop by itself: the master must kill it, with its child processes."""
    pids = tmp_path / "pids"
    action = f"open({str(pids)!r}, 'w').write(' '.join(str(w.process.pid) for w in self.workers))\n"
    action += "        os.kill(pid, signal.SIGSTOP)"
    patch = BEFORE.format(command="sort_write", action=action)
    job = Job(corpus, tmp_path / "out", "--timeout", 2, patch=patch)
    assert_failure(job, "Worker 1 (127.0.0.1), sort_write: no reply in 2 s")
    groups = [int(pid) for pid in pids.read_text().split()]
    assert len(groups) == 4
    assert running_in(groups) == []


@pytest.mark.parametrize(
    "edit",
    [
        pytest.param("lines.pop()", id="distinct-word-lost"),
        pytest.param(
            "w, n = lines[0].rsplit(':', 1); lines[0] = f'{w}:{int(n) - 1}\\n'", id="occurrence-lost"
        ),
    ],
)
def test_words_lost_by_the_sort(corpus, tmp_path, edit):
    action = (
        EDIT_PART.strip() + f"\n        {edit}\n        open(path, 'w', encoding='utf-8').writelines(lines)"
    )
    patch = BEFORE.format(command="sort_check", action=action)
    assert_failure(Job(corpus, tmp_path, patch=patch), "The sort does not return what was counted")


def test_words_lost_by_the_first_exchange(corpus, tmp_path):
    """Worker 1 drops one of the (word, count) pairs it has received."""
    assert_failure(Job(corpus, tmp_path, patch=DROP_ONE_PAIR), "left after the exchange")


def test_not_enough_files(corpus, tmp_path):
    assert_failure(Job(corpus, tmp_path, workers=5), "5 files needed, 4 found")


@pytest.mark.parametrize("offset", [2, 1002], ids=["command-port", "exchange-port"])
def test_port_in_use(corpus, tmp_path, offset):
    base = free_base_port()
    with socket.create_server(("127.0.0.1", base + offset)):
        job = Job(corpus, tmp_path, base_port=base)
    assert_failure(job, "is in use" if offset == 2 else "exchange_open: OSError")


def test_rust_requested_but_not_built(corpus, tmp_path):
    patch = "import importlib.util\nimportlib.util.find_spec = lambda name: None"
    assert_failure(Job(corpus, tmp_path, "--rust", patch=patch), "make rust")


def test_output_directory_not_shared(corpus, tmp_path):
    """A worker writes its part elsewhere, as on another machine: no success without it."""
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    patch = "from mapreduce import master\nmaster.SHARED_DIR_DELAY = 0\n"
    patch += BEFORE.format(command="sort_copy", action=f"arguments = dict(directory={str(elsewhere)!r})")
    job = Job(corpus, tmp_path, patch=patch)
    assert job.code == 1
    assert "sorted_part_1.txt missing or incomplete" in job.err


def test_unshared_directory_is_noticed_before_counting(corpus, tmp_path):
    """Worker 1 answers as a machine that does not have the output directory."""
    hidden = tmp_path / "sorted"
    patch = "from mapreduce import master\nmaster.SHARED_DIR_DELAY = 0\n"
    patch += BEFORE.format(command="hidden_paths", action=f"return [{str(hidden)!r}]")
    job = Job(corpus, tmp_path, patch=patch)
    assert_failure(
        job, f"Worker 1 (127.0.0.1) cannot see {hidden}: the data and output directories must be shared"
    )
    logs = (tmp_path / "logs" / "worker_0.log").read_text()
    assert "hidden_paths" in logs
    assert '"count"' not in logs


def test_unknown_machine(tmp_path):
    manager = WorkerManager(["machine.invalid"], 30000, tmp_path)
    with pytest.raises(MapReduceError, match="Machine machine.invalid not found"):
        manager.start()
    manager.stop()


def test_cluster_command_line(monkeypatch):
    """Only the ssh command lines are checked: the tests never run ssh."""
    monkeypatch.setattr("os.getcwd", lambda: "/shared/my project")
    monkeypatch.setattr("sys.executable", "/shared/.venv/bin/python")
    manager = WorkerManager(["node1", "me@node2"], 30000, "logs", cores=2, use_rust=True)
    worker = manager.workers[1]
    command = manager.launch_command(worker)
    assert (command[0], command[-2]) == ("ssh", "me@node2")
    folder, _, launched = command[-1].partition(" && exec ")
    assert folder == "cd '/shared/my project'"
    *program, settings = shlex.split(launched)
    assert program == ["/shared/.venv/bin/python", "-m", "mapreduce.worker"]
    assert json.loads(settings) == {
        "worker_id": 1,
        "hosts": ["node1", "node2"],
        "base_port": 30000,
        "cores": 2,
        "use_rust": True,
    }
    worker.remote = {"pid": 4242, "work_dir": "/dev/shm/mapreduce-4242-x"}
    kill = "kill -KILL -- -4242 2>/dev/null; rm -rf -- /dev/shm/mapreduce-4242-x"
    assert manager.remote_kill_command(worker)[-2:] == ["me@node2", kill]
