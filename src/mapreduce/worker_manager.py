"""Starts, commands and stops the workers, on this machine or through ssh."""

import contextlib
import glob
import json
import os
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

LOCAL_HOST = "127.0.0.1"
# No password and no question; an unknown machine is accepted, a changed key is refused
SSH = [
    "ssh",
    "-n",
    "-o",
    "BatchMode=yes",
    "-o",
    "StrictHostKeyChecking=accept-new",
    "-o",
    "ConnectTimeout=10",
]
START_TIMEOUT = 60  # seconds given to the workers to open their port
STOP_TIMEOUT = 2
# Workers create their working directory mapreduce-<pid>-* here; in memory if possible
WORK_ROOT = "/dev/shm" if os.path.isdir("/dev/shm") else tempfile.gettempdir()


class MapReduceError(Exception):
    """The job cannot give a complete result."""


def host_address(host: str) -> str:
    """Network address of an ssh destination [user@]machine."""
    return host.rsplit("@", 1)[-1]


@dataclass
class WorkerHandle:
    """A worker as seen by the master."""

    id: int
    host: str
    port: int
    process: subprocess.Popen | None = None  # the worker itself, or its ssh client
    connection: socket.socket | None = None
    remote: dict = field(default_factory=dict)  # process id and working directory

    @property
    def local(self) -> bool:
        return self.host == LOCAL_HOST

    def __str__(self):
        return f"Worker {self.id} ({self.host})"


class WorkerManager:
    """Starts one worker per host; any error or late reply raises MapReduceError."""

    def __init__(
        self,
        hosts: list,
        base_port: int,
        log_dir: Path,
        cores: int = 1,
        use_rust: bool = False,
        timeout: int = 600,
    ):
        self.workers = [WorkerHandle(i, host, base_port + i) for i, host in enumerate(hosts)]
        self.base_port = base_port
        self.log_dir = Path(log_dir)
        self.cores = cores
        self.use_rust = use_rust
        self.timeout = timeout

    def start(self):
        """Start all workers and wait until each one answers."""
        self.log_dir.mkdir(parents=True, exist_ok=True)
        for worker in self.workers:
            self._check_port_is_free(worker)
        for worker in self.workers:
            with open(self._log_path(worker), "w") as log:
                # Own session: a worker and its children stop together, and nothing else does
                worker.process = subprocess.Popen(
                    self.launch_command(worker),
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
        deadline = time.monotonic() + START_TIMEOUT
        for worker in self.workers:
            worker.connection = self._connect(worker, deadline)
        for worker, status in zip(self.workers, self.send_to_all("status"), strict=True):
            worker.remote = status

    def stop(self):
        """Stop the workers started by start(), and only them."""
        for worker in self.workers:
            if worker.connection:
                worker.connection.close()  # enough, unless the worker is frozen
        started = [worker for worker in self.workers if worker.process]
        _wait_for_exit(started)
        for worker in started:
            if worker.process.poll() != 0:  # frozen, killed, or never connected
                self._kill(worker)
        _wait_for_exit(started)

    def launch_command(self, worker: WorkerHandle) -> list:
        """Command line of a worker, wrapped in ssh for another machine (same paths everywhere)."""
        settings = {
            "worker_id": worker.id,
            "hosts": [host_address(other.host) for other in self.workers],
            "base_port": self.base_port,
            "cores": self.cores,
            "use_rust": self.use_rust,
        }
        command = [sys.executable, "-m", "mapreduce.worker", json.dumps(settings)]
        if worker.local:
            return command
        return [*SSH, worker.host, f"cd {shlex.quote(os.getcwd())} && exec {shlex.join(command)}"]

    def remote_kill_command(self, worker: WorkerHandle) -> list:
        """Kill the process group of a remote worker and remove its working directory."""
        work_dir = shlex.quote(worker.remote["work_dir"])
        kill = f"kill -KILL -- -{int(worker.remote['pid'])} 2>/dev/null; rm -rf -- {work_dir}"
        return [*SSH, worker.host, kill]

    def send(self, worker: WorkerHandle, command: str, **arguments):
        """
        Send a command and return its result.

        It is sent only once: repeating it after a timeout would run it twice and shift every later reply.
        """
        try:
            worker.connection.settimeout(self.timeout)
            worker.connection.sendall((json.dumps({"command": command, **arguments}) + "\n").encode())
            reply = json.loads(self._read_line(worker))
        except TimeoutError:
            raise MapReduceError(f"{worker}, {command}: no reply in {self.timeout} s") from None
        except OSError as e:
            raise MapReduceError(f"{worker}, {command}: connection lost ({e})") from e
        if "error" in reply:
            raise MapReduceError(f"{worker}, {command}: {reply['error']}")
        return reply["result"]

    def send_to_all(self, command: str, arguments=None) -> list:
        """
        Send a command to all workers at once; return their results in order.

        arguments: function giving those of each worker. All failures are reported together.
        """

        def send(worker):
            try:
                return self.send(worker, command, **(arguments(worker) if arguments else {})), None
            except MapReduceError as e:
                return None, str(e)

        with ThreadPoolExecutor(max_workers=len(self.workers)) as pool:
            replies = list(pool.map(send, self.workers))
        errors = [error for _, error in replies if error]
        if errors:
            raise MapReduceError("; ".join(errors))
        return [result for result, _ in replies]

    def _read_line(self, worker: WorkerHandle) -> bytes:
        deadline = time.monotonic() + self.timeout
        line = b""
        # One second at a time, to notice a dead worker: its child processes keep the connection open, so
        # recv() does not report it
        worker.connection.settimeout(1)
        while not line.endswith(b"\n"):
            try:
                block = worker.connection.recv(65536)
            except TimeoutError:
                if worker.process.poll() is not None:
                    raise ConnectionError(f"the worker stopped, code {worker.process.returncode}") from None
                if time.monotonic() > deadline:
                    raise
                continue
            if not block:
                raise ConnectionError("closed by the worker")
            line += block
        return line

    def _check_port_is_free(self, worker: WorkerHandle):
        """A worker of another run would answer instead of the new one."""
        with socket.socket() as probe:
            probe.settimeout(5)
            try:
                busy = probe.connect_ex((host_address(worker.host), worker.port)) == 0
            except OSError as e:
                raise MapReduceError(f"Machine {worker.host} not found: {e}") from e
        if busy:
            raise MapReduceError(f"Port {worker.port} of {worker.host} is in use: change --base-port")

    def _connect(self, worker: WorkerHandle, deadline: float) -> socket.socket:
        while worker.process.poll() is None:
            try:
                return socket.create_connection((host_address(worker.host), worker.port), timeout=5)
            except OSError as e:
                if time.monotonic() > deadline:
                    raise MapReduceError(f"{worker} unreachable: {e}, see {self._log_path(worker)}") from e
                time.sleep(0.1)
        raise MapReduceError(f"{worker} stopped at startup, see {self._log_path(worker)}")

    def _kill(self, worker: WorkerHandle):
        if not worker.local and worker.remote:
            try:
                subprocess.run(self.remote_kill_command(worker), check=True, capture_output=True, timeout=20)
            except (subprocess.SubprocessError, OSError) as e:
                print(f"{worker} may still be running, pid {worker.remote['pid']}: {e}", file=sys.stderr)
        with contextlib.suppress(ProcessLookupError):  # empty group
            os.killpg(worker.process.pid, signal.SIGKILL)
        if worker.local:
            for path in glob.glob(os.path.join(WORK_ROOT, f"mapreduce-{worker.process.pid}-*")):
                shutil.rmtree(path, ignore_errors=True)

    def _log_path(self, worker: WorkerHandle) -> Path:
        return self.log_dir / f"worker_{worker.id}.log"


def _wait_for_exit(workers: list):
    deadline = time.monotonic() + STOP_TIMEOUT
    while time.monotonic() < deadline and any(worker.process.poll() is None for worker in workers):
        time.sleep(0.02)
