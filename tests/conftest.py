import re
import socket
import subprocess
import sys
from collections import Counter
from importlib.util import find_spec
from pathlib import Path

import pytest

from mapreduce.worker_manager import WORK_ROOT

ROOT = Path(__file__).resolve().parent.parent

SETTINGS = ["DATA_DIR", "OUTPUT_DIR", "DB_PATH", "BASE_PORT", "MIN_CORES", "MAX_LOAD", "RESERVED_CORES"]

needs_rust = pytest.mark.skipif(
    find_spec("mapreduce_rust") is None, reason="the Rust module is not built (make rust)"
)

# The word rule is written again here on purpose: importing the project's own would check nothing.
WORD = re.compile(r"[a-zA-Z\u00C0-\u00FF\u0370-\u03FF\u0400-\u04FF\u0590-\u05FF\u0600-\u06FF]+")


def count_words(data: bytes) -> Counter:
    """Reference count: the whole text at once."""
    return Counter(WORD.findall(data.decode("utf-8", "replace").lower()))


def free_base_port() -> int:
    """Base port whose neighbours (command and exchange ports) are free."""
    for base in range(20000, 28000, 50):
        try:
            for offset in range(5):
                for port in (base + offset, base + 1000 + offset):
                    socket.create_server(("127.0.0.1", port)).close()
            return base
        except OSError:
            continue
    raise RuntimeError("no free port")


class Job:
    """One run of the command, in a separate process."""

    def __init__(self, data_dir, output_dir, *args, workers=4, patch=None, base_port=None):
        self.data_dir, self.output_dir = Path(data_dir), Path(output_dir)
        code = (patch or "") + "\nfrom mapreduce.cli import main\nmain()"
        command = [sys.executable, "-c", code, str(workers), "--local"]
        command += ["--data-dir", str(data_dir), "--output-dir", str(output_dir)]
        command += ["--base-port", str(base_port or free_base_port()), *map(str, args)]
        done = subprocess.run(command, capture_output=True, text=True, timeout=120)
        self.leftovers = list(Path(WORK_ROOT).glob("mapreduce-*"))
        self.code, self.out, self.err = done.returncode, done.stdout, done.stderr

    def parts(self) -> list:
        """Content of each sorted part: [[(word, count), ...], ...]."""
        result = []
        for path in sorted((self.output_dir / "sorted").glob("sorted_part_*.txt")):
            lines = [line.rsplit(":", 1) for line in path.read_text(encoding="utf-8").splitlines()]
            result.append([(word, int(count)) for word, count in lines])
        return result

    def words(self) -> Counter:
        return Counter(dict(pair for part in self.parts() for pair in part))

    def report(self, suffix: str) -> str:
        (path,) = self.output_dir.glob(f"*_{suffix}.md")
        return path.read_text(encoding="utf-8")


def check_counts(data_dir, output_dir) -> subprocess.CompletedProcess:
    """The checker of the demo, which does not import the project."""
    script = ROOT / "demo" / "check_counts.py"
    return subprocess.run(
        [sys.executable, script, data_dir, Path(output_dir) / "sorted"], capture_output=True, text=True
    )


@pytest.fixture(autouse=True)
def default_settings(monkeypatch):
    """The settings of the person running the tests must not change the results."""
    for name in SETTINGS:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture(scope="session")
def corpus(tmp_path_factory) -> Path:
    path = tmp_path_factory.mktemp("corpus")
    script = ROOT / "demo" / "make_corpus.py"
    subprocess.run([sys.executable, script, path, "4", "0.3"], check=True, capture_output=True)
    return path


@pytest.fixture(scope="session")
def expected(corpus) -> Counter:
    return sum((count_words(p.read_bytes()) for p in corpus.iterdir()), Counter())
