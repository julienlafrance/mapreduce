"""
Inventory of the machines of the distributed mode, in a DuckDB database.

- import: reads a list of machines (see machines.example.csv)
- probe: asks each machine through ssh for its cores, memory, load, latency and access to code and data
- select: chooses free machines, leaving out the excluded ones
"""

import argparse
import csv
import os
import shlex
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

from mapreduce.config import Config
from mapreduce.worker_manager import SSH, MapReduceError, host_address

SCHEMA = """
CREATE TABLE IF NOT EXISTS machines (
    host VARCHAR PRIMARY KEY, cpu_cores INTEGER, ram_gb DOUBLE,
    up BOOLEAN, configured BOOLEAN, load1 DOUBLE, ssh_latency DOUBLE, error VARCHAR, checked_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS exclusions (host VARCHAR PRIMARY KEY, reason VARCHAR, since TIMESTAMP);
"""


class Inventory:
    """Known machines, their last measured state, and the exclusion list."""

    def __init__(self, db_path: str):
        try:
            import duckdb
        except ImportError:
            raise MapReduceError("the inventory needs duckdb: uv sync --extra cluster") from None
        self.conn = duckdb.connect(db_path)
        self.conn.execute(SCHEMA)

    def __enter__(self):
        return self

    def __exit__(self, *_exception):
        self.conn.close()

    def import_csv(self, path: str) -> int:
        """Add or update the machines of a CSV host,cpu_cores,ram_gb (the last two may be empty)."""
        with open(path, encoding="utf-8", newline="") as f:
            rows = [row for row in csv.DictReader(f) if (row.get("host") or "").strip()]
        for row in rows:
            cores, ram = (row.get("cpu_cores") or "").strip(), (row.get("ram_gb") or "").strip()
            self.conn.execute(
                "INSERT INTO machines (host, cpu_cores, ram_gb) VALUES (?, ?, ?) ON CONFLICT (host) DO UPDATE "
                "SET cpu_cores = COALESCE(EXCLUDED.cpu_cores, cpu_cores), ram_gb = COALESCE(EXCLUDED.ram_gb, ram_gb)",
                [row["host"].strip(), int(cores) if cores else None, float(ram) if ram else None],
            )
        return len(rows)

    def exclude(self, host: str, reason: str = ""):
        self.conn.execute(
            "INSERT OR REPLACE INTO exclusions VALUES (?, ?, ?)", [host, reason, datetime.now()]
        )

    def include(self, host: str):
        self.conn.execute("DELETE FROM exclusions WHERE host = ?", [host])

    def clear_exclusions(self):
        self.conn.execute("DELETE FROM exclusions")

    def hosts(self) -> list:
        """All machines, excluded or not."""
        return [host for (host,) in self.conn.execute("SELECT host FROM machines ORDER BY host").fetchall()]

    def update(self, host: str, state: dict):
        """Store the measured state of a machine."""
        self.conn.execute(
            "UPDATE machines SET cpu_cores = COALESCE(?, cpu_cores), ram_gb = COALESCE(?, ram_gb), up = ?, "
            "configured = ?, load1 = ?, ssh_latency = ?, error = ?, checked_at = ? WHERE host = ?",
            [
                *(
                    state.get(k)
                    for k in ("cpu_cores", "ram_gb", "up", "configured", "load1", "ssh_latency", "error")
                ),
                datetime.now(),
                host,
            ],
        )

    def select(
        self, count=None, min_cores=1, max_load=0.10, by_ram=False, exclude_address: str | None = None
    ) -> list:
        """
        Choose machines that are reachable, ready, idle enough and not excluded.

        Fastest to reach first, or those with most memory (by_ram). A machine that was never probed is not
        selected.
        """
        order = (
            "ram_gb DESC NULLS LAST, load1, host" if by_ram else "ssh_latency, load1, cpu_cores DESC, host"
        )
        rows = self.conn.execute(
            f"SELECT host FROM machines ANTI JOIN exclusions USING (host) "
            f"WHERE up AND configured AND cpu_cores >= ? AND load1 <= ? ORDER BY {order}",
            [min_cores, max_load],
        ).fetchall()
        hosts = [host for (host,) in rows if host_address(host) != exclude_address]
        return hosts[:count]

    def table(self) -> list:
        """Rows shown by status."""
        return self.conn.execute(
            "SELECT host, cpu_cores, ram_gb, up, configured, load1, ssh_latency, "
            "CASE WHEN e.host IS NOT NULL THEN 'excluded: ' || e.reason ELSE COALESCE(m.error, '') END "
            "FROM machines m LEFT JOIN exclusions e USING (host) ORDER BY host"
        ).fetchall()


def selection_rules(config: Config, cores_per_worker: int, files_per_worker: int) -> dict:
    """Arguments of Inventory.select for a job, shared by "mapreduce --cluster" and "mapreduce-cluster select"."""
    return {
        "min_cores": max(config.min_cores, cores_per_worker + config.reserved_cores),
        "max_load": config.max_load,
        "by_ram": files_per_worker > 1,
        "exclude_address": socket.gethostname(),
    }


def probe_command(data_dir: str) -> str:
    """Remote command: cores, memory and load, then access to code and data."""
    checks = {
        "code": f"{shlex.quote(sys.executable)} -c 'import mapreduce.worker'",
        "data": f"test -r {shlex.quote(data_dir)}",
    }
    script = "cut -d' ' -f1 /proc/loadavg; nproc; awk '/MemTotal/ {print $2}' /proc/meminfo"
    for name, check in checks.items():
        script += f"; ({check}) >/dev/null 2>&1 && echo {name}=ok || echo {name}=missing"
    return f"cd {shlex.quote(os.getcwd())} 2>/dev/null; {script}"


def probe(host: str, data_dir: str, timeout: int = 30) -> dict:
    """Ask a machine through ssh; never raises, a failure is part of the returned state."""
    try:
        start = time.time()
        subprocess.run([*SSH, host, "true"], check=True, capture_output=True, text=True, timeout=timeout)
        latency = time.time() - start
        done = subprocess.run(
            [*SSH, host, probe_command(data_dir)], check=True, capture_output=True, text=True, timeout=timeout
        )
        load, cores, ram_kb, code, data = done.stdout.split()
    except subprocess.CalledProcessError as e:
        return {"up": False, "configured": False, "error": (e.stderr or "").strip()[-200:] or "ssh failed"}
    except subprocess.TimeoutExpired:
        return {"up": False, "configured": False, "error": f"no reply in {timeout} s"}
    except ValueError:
        return {"up": True, "configured": False, "error": "unexpected reply"}
    missing = [state for state in (code, data) if not state.endswith("=ok")]
    return {
        "cpu_cores": int(cores),
        "ram_gb": round(int(ram_kb) / 1024**2, 1),
        "up": True,
        "configured": not missing,
        "load1": float(load),
        "ssh_latency": latency,
        "error": ", ".join(missing) or None,
    }


def print_table(rows: list):
    print(f"{'machine':28} {'cores':>5} {'GiB':>6} {'up':>6} {'ready':>5} {'load':>6} {'ssh (s)':>7}  note")
    for host, cores, ram, up, ready, load, latency, note in rows:
        cells = [{True: "yes", False: "no", None: "?"}[value] for value in (up, ready)]
        numbers = ["" if v is None else v for v in (cores, ram, load, latency and round(latency, 2))]
        print(
            f"{host:28} {numbers[0]:>5} {numbers[1]:>6} {cells[0]:>6} {cells[1]:>5} "
            f"{numbers[2]:>6} {numbers[3]:>7}  {note}"
        )


def run_command(args, config: Config, inventory: Inventory):
    if args.command == "import":
        print(f"{inventory.import_csv(args.csv)} machine(s) imported")
    elif args.command == "probe":
        data_dir = os.path.abspath(args.data_dir or config.data_dir or ".")
        hosts = inventory.hosts()
        with ThreadPoolExecutor(max_workers=50) as pool:
            states = list(pool.map(lambda host: probe(host, data_dir), hosts))
        for host, state in zip(hosts, states, strict=True):
            inventory.update(host, state)
    elif args.command == "select":
        rules = selection_rules(config, args.cores_per_worker, args.files_per_worker)
        print("\n".join(inventory.select(args.count, **rules)))
    elif args.command == "exclude":
        inventory.exclude(args.host, args.reason)
    elif args.command == "include":
        inventory.include(args.host)
    elif args.command == "clear":
        inventory.clear_exclusions()
    if args.command in ("status", "probe"):
        print_table(inventory.table())


def main():
    parser = argparse.ArgumentParser(description="Inventory of the machines of the distributed mode")
    parser.add_argument("--config", help="configuration file (default: config.ini)")
    parser.add_argument("--db", help="DuckDB database (default: machines.duckdb)")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("import", help="add the machines of a CSV file").add_argument("csv")
    commands.add_parser("status", help="show the inventory")
    sub = commands.add_parser("probe", help="ask all machines for their state through ssh")
    sub.add_argument("--data-dir", help="data directory whose access is checked")
    sub = commands.add_parser("select", help="show the machines that --cluster would choose")
    sub.add_argument("count", type=int, nargs="?")
    sub.add_argument("--cores-per-worker", type=int, default=1, metavar="N", help="as for mapreduce")
    sub.add_argument("--files-per-worker", type=int, default=1, metavar="N", help="as for mapreduce")
    sub = commands.add_parser("exclude", help="stop using a machine")
    sub.add_argument("host")
    sub.add_argument("reason", nargs="?", default="by hand")
    commands.add_parser("include", help="take a machine off the exclusion list").add_argument("host")
    commands.add_parser("clear", help="empty the exclusion list")
    args = parser.parse_args()

    try:
        config = Config(args.config)
        with Inventory(args.db or config.db_path) as inventory:
            run_command(args, config, inventory)
    except (MapReduceError, OSError, ValueError) as e:
        sys.exit(f"FAILED: {e}")


if __name__ == "__main__":
    main()
