"""Settings and inventory of the machines (without ssh)."""

import pytest

from mapreduce.cli import select_machines
from mapreduce.config import Config
from mapreduce.inventory import Inventory, main
from mapreduce.worker_manager import MapReduceError

READY = {"up": True, "configured": True, "load1": 0.0, "ssh_latency": 0.1}


@pytest.fixture
def inventory(tmp_path):
    csv = tmp_path / "machines.csv"
    csv.write_text(
        "host,cpu_cores,ram_gb\nfast,16,32\nbig,16,128\nsmall,4,8\nbusy,16,64\ndown,16,64\nnew,64,512\n"
    )
    inventory = Inventory(str(tmp_path / "machines.duckdb"))
    assert inventory.import_csv(str(csv)) == 6
    inventory.update("fast", READY)
    inventory.update("big", {**READY, "ssh_latency": 0.5})
    inventory.update("small", {**READY, "ssh_latency": 0.2})
    inventory.update("busy", {**READY, "load1": 3.0})
    inventory.update("down", {"up": False, "configured": False, "error": "ssh failed"})
    yield inventory  # "new" was never probed
    inventory.conn.close()


def test_selection_by_latency_cores_and_load(inventory):
    assert inventory.select() == ["fast", "small", "big"]
    assert inventory.select(min_cores=12) == ["fast", "big"]
    assert inventory.select(min_cores=12, max_load=5) == ["fast", "busy", "big"]
    assert inventory.select(1) == ["fast"]
    assert inventory.select(by_ram=True) == ["big", "fast", "small"]
    assert inventory.select(exclude_address="fast") == ["small", "big"]


def test_exclusions(inventory):
    inventory.exclude("fast", "broken fan")
    assert inventory.select() == ["small", "big"]
    inventory.include("fast")
    assert inventory.select() == ["fast", "small", "big"]
    inventory.exclude("fast")
    inventory.clear_exclusions()
    assert len(inventory.select()) == 3


def test_import_again_keeps_measured_values(inventory, tmp_path):
    csv = tmp_path / "again.csv"
    csv.write_text("host,cpu_cores,ram_gb\nfast,,\n")
    inventory.import_csv(str(csv))
    assert inventory.select(min_cores=16) == ["fast", "big"]


def test_example_inventory_is_valid(tmp_path):
    from conftest import ROOT

    inventory = Inventory(str(tmp_path / "x.duckdb"))
    assert inventory.import_csv(str(ROOT / "machines.example.csv")) == 4
    assert inventory.select() == []  # no machine probed
    inventory.conn.close()


def test_job_keeps_reserved_cores_free(inventory, tmp_path, monkeypatch):
    inventory.conn.close()
    monkeypatch.chdir(tmp_path)  # away from any config.ini
    monkeypatch.setenv("DB_PATH", str(tmp_path / "machines.duckdb"))
    # 4 cores per worker and 2 reserved: "small" (4 cores) is left out
    assert select_machines(Config(), 2, cores_per_worker=4, files_per_worker=1) == ["fast", "big"]
    assert select_machines(Config(), 1, cores_per_worker=4, files_per_worker=2) == ["big"]
    with pytest.raises(MapReduceError, match="3 machines requested, 2 available"):
        select_machines(Config(), 3, cores_per_worker=4, files_per_worker=1)


@pytest.mark.parametrize(
    ("cores", "files", "expected"), [(1, 1, ["small", "big"]), (4, 1, ["big"]), (1, 2, ["big", "small"])]
)
def test_select_shows_what_a_job_would_use(inventory, tmp_path, monkeypatch, capsys, cores, files, expected):
    inventory.conn.close()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DB_PATH", str(tmp_path / "machines.duckdb"))
    monkeypatch.setattr("socket.gethostname", lambda: "fast")  # the machine of the master is left out
    options = ["--cores-per-worker", str(cores), "--files-per-worker", str(files)]
    monkeypatch.setattr("sys.argv", ["mapreduce-cluster", "select", *options])
    main()
    assert capsys.readouterr().out.split() == expected
    assert select_machines(Config(), len(expected), cores, files) == expected


def test_configuration_order(tmp_path, monkeypatch):
    path = tmp_path / "config.ini"
    path.write_text("[paths]\ndata_dir = /from/file\n[selection]\nmin_cores = 12\n")
    config = Config(str(path))
    assert (config.data_dir, config.min_cores, config.base_port) == ("/from/file", 12, 30000)
    monkeypatch.setenv("DATA_DIR", "/from/environment")
    assert config.data_dir == "/from/environment"
    with pytest.raises(FileNotFoundError):
        Config(str(tmp_path / "absent.ini"))
