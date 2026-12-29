# Running on several machines

In distributed mode the master starts one worker per machine over ssh. In December 2026 it was tested on three virtual machines of one host, in Python and in Rust, with output identical to an independent count (raw output not published). The commands of this page were then run against three addresses of a single virtual machine, except where noted. The published version has not run on the school cluster, nor on more than three machines.

## Security

- In distributed mode, workers listen on all network interfaces, without authentication or encryption, on ports 30000 + i and 31000 + i.
- The first client to connect to a waiting worker becomes its master. It can then make the worker read any file that your account can read, and write a result file into any directory that your account can write to.
- The exchange port accepts data from any machine and trusts the sender number written in the message.
- Commands are JSON and data is msgpack. Neither format runs code when it is decoded.

Use this mode only on a network where you trust every machine, or behind a firewall that closes these ports to others. With `--local`, workers listen on 127.0.0.1 only.

## What you need

- Linux on every machine, with `uv` in `~/.local/bin` or in the path.
- ssh from the master to each machine without a password or a question (`ssh -o BatchMode=yes node1 true` must succeed). A host seen for the first time is accepted; a host whose key has changed is refused.
- Ports 30000 + i and 31000 + i open between all machines, for worker i. `--base-port` moves both ranges.
- The same paths on every machine: the project, its `.venv`, the data directory and the output directory.
- A shared directory (NFS for example) for the data and for the output. The master reads the list of files, the workers read the files, and every worker writes its part to the output.

Workers copy their input files to their own `/var/tmp` before the count. The copies stay there and are reused by the next job if size and date still match. Delete them when you are done.

## 1. Install the project on the machines

If the project directory itself is shared, `make install` can be run once for all machines. This works only if the Python interpreter that `.venv` points to also exists on each of them: `uv` may have installed it in your home directory, so check `readlink -f .venv/bin/python`. This arrangement was not tested with the published version.

Otherwise, copy it to each machine at the same path:

```bash
scripts/deploy.sh node1        # or user@node1, and an optional directory
```

The script sends the files known to git, then runs `uv sync` on the other side. It does not build the Rust module. To use `--rust`, build it on each machine with `make rust` (this step was not tested on a deployed copy).

## 2. Run on named machines

```bash
uv run mapreduce --hosts node1,node2,node3 \
    --data-dir /shared/texts --output-dir /shared/results
```

This starts one worker per host. The data directory needs at least one file per worker. Useful options:

| Option | Meaning | Default |
|---|---|---|
| `--cores-per-worker N` | processes, or threads in Rust, used to count | 1 |
| `--files-per-worker N` | files given to each worker | 1 |
| `--rust` | count with the Rust module | off |
| `--stop-after 1\|2\|3` | stop after the count, the sort or the languages | 3 |
| `--timeout S` | longest wait for one reply | 600 |
| `--base-port P` | first port | 30000 |
| `--save-detailed` | also write the measurements of each worker | off |

`--timeout` applies to each command. It must be longer than the longest step, usually the count.

The exchange has two fixed limits, in `exchange.py`: a worker waits at most 30 s for the next connection, and a message must be sent within 300 s. A sender serializes and compresses before it connects, so a very large message could exceed the first limit. On the virtual machine used for the measurements, preparing 10 million pairs took 2.4 s, which would put the limit above 100 million pairs per message. This is an extrapolation, and the case was not observed. A machine that stalls for 30 s during an exchange also ends the job.

The output directory receives `sorted/sorted_part_0.txt`, `sorted_part_1.txt` and so on, a `SUMMARY` report, a `LANGUAGES` report, and `logs/worker_N.log`. Parts of an earlier job in the same directory are deleted at the start.

To compare the result with an independent count, give the checker exactly the files that were processed:

```bash
uv run python demo/check_counts.py /shared/texts /shared/results/sorted
```

If the directory holds more files than the job used, the program says so and this comparison fails.

## 3. Or let the program choose the machines

The inventory needs DuckDB, an optional dependency. `make install` includes it; elsewhere, use `uv sync --extra cluster`.

```bash
cp machines.example.csv machines.csv      # then list your machines
cp config.example.ini config.ini          # then set data_dir and output_dir

uv run mapreduce-cluster import machines.csv
uv run mapreduce-cluster probe            # asks every machine over ssh
uv run mapreduce-cluster select 3 --cores-per-worker 2    # the machines the next command would take
uv run mapreduce 3 --cluster --cores-per-worker 2
```

`probe` prints a table with cores, memory, load, latency and, for a machine that is not ready, the reason: ssh error, `code=missing` when it cannot import the project, or `data=missing` when it cannot read the data directory. Only the host name is required in the CSV file, since `probe` measures the rest.

A machine is chosen if the last `probe` found it ready, if its load was at most `max_load` (0.10), and if it has at least `min_cores` (1) and at least the requested cores plus `reserved_cores` (2). `select` applies the same rules as `--cluster`. The master's own host name is skipped. Run `probe` again before a job: the program uses the last recorded state and does not check the load again.

```bash
uv run mapreduce-cluster exclude node2 "slow disk"
uv run mapreduce-cluster include node2
uv run mapreduce-cluster clear            # empty the exclusion list
```

Settings come from the command line, then environment variables (`DATA_DIR`, `MAX_LOAD`...), then `config.ini`, then defaults (`src/mapreduce/config.py`).

## When something goes wrong

The job stops with exit code 1 and a message. [architecture.md](architecture.md#failures) lists the failures it detects. On several machines, keep in mind:

- A killed worker is reported once the other workers have answered the current command, a frozen one after `--timeout`.
- If a machine does not see its input files or the output directory, the job retries for 10 s, then stops before counting and names the worker and the path.
- If the master cannot reach a frozen machine to stop its worker, it prints the machine and the process number, and you have to stop it by hand.

Start with `logs/worker_N.log` in the output directory: it holds the commands received by worker N, any Python traceback, and the ssh error if the machine could not be reached.
