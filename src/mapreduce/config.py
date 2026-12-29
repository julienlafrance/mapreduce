"""Settings: command line, then environment variables, then config.ini, then defaults."""

import configparser
import os

DEFAULT_FILE = "config.ini"


class Config:
    """Settings read from the environment or from a file (see config.example.ini)."""

    def __init__(self, path: str | None = None):
        self._parser = configparser.ConfigParser()
        if path and not os.path.isfile(path):
            raise FileNotFoundError(f"configuration file not found: {path}")
        self._parser.read(path or DEFAULT_FILE, encoding="utf-8")

    def _get(self, section: str, option: str, env: str, default, convert=str):
        value = os.environ.get(env) or self._parser.get(section, option, fallback=None)
        return convert(value) if value else default

    @property
    def data_dir(self) -> str | None:
        """Directory of the files to process."""
        return self._get("paths", "data_dir", "DATA_DIR", None)

    @property
    def output_dir(self) -> str:
        """Directory of the results."""
        return self._get("paths", "output_dir", "OUTPUT_DIR", "output")

    @property
    def db_path(self) -> str:
        """DuckDB database of the machine inventory."""
        return self._get("paths", "db_path", "DB_PATH", "machines.duckdb")

    @property
    def base_port(self) -> int:
        """Worker i uses ports base + i and base + 1000 + i."""
        return self._get("network", "base_port", "BASE_PORT", 30000, int)

    @property
    def min_cores(self) -> int:
        """Fewest cores a selected machine may have."""
        return self._get("selection", "min_cores", "MIN_CORES", 1, int)

    @property
    def max_load(self) -> float:
        """Highest one-minute load average of a selected machine."""
        return self._get("selection", "max_load", "MAX_LOAD", 0.10, float)

    @property
    def reserved_cores(self) -> int:
        """Cores left free on each machine."""
        return self._get("selection", "reserved_cores", "RESERVED_CORES", 2, int)
