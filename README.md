# MapReduce

[![CI](https://github.com/julienlafrance/mapreduce/actions/workflows/ci.yml/badge.svg)](https://github.com/julienlafrance/mapreduce/actions/workflows/ci.yml)

A distributed MapReduce written from scratch in Python, without Hadoop or Spark. It counts the words of a set of text files on several machines, sorts them by frequency, and estimates their languages.

![Time and speedup from 3 to 60 workers](results/figures/scaling_december.png)

*Runs on the school cluster, November 29 to December 1, 2025: 120 CommonCrawl files, 10 cores per worker.*

| Result | Value | Source |
|---|---|---|
| Demo on one machine, 4 workers | 1,345,688 words, 26,480 distinct, identical to an independent count | `make demo` |
| Word count of 40.8 GB with 40 workers (400 cores) | 25.2 s, one run | [log of December 1, 2025, in French](results/raw/2025-11-30_12-01/20251201_034245_40w_10c_120files_SUMMARY.md) |
| The same run, all three jobs | 45.4 s | [`results/runs.csv`](results/runs.csv) |
| Word count, 40 workers against 3 | 8.6 times faster (ideal: 13.3) | [measurements](docs/measurements.md#cluster-runs) |
| Rust against Python for the word count | 1.7 to 2.0 times faster depending on the number of cores, on one machine | [measurements](docs/measurements.md#python-and-rust-on-one-machine) |

The cluster times exclude worker startup and the copy of the files to local disks. In the 40-worker run, 319 s belong to no logged phase, and most of it is probably that copy. These times were measured with the 2025 version, which had [counting bugs](docs/history.md#fixed-in-december-2026) fixed since, and the counts were not checked independently. That version is not published, except for [a few extracts](results/code-2025/). [measurements.md](docs/measurements.md) covers the 76 runs, including the ten that were incomplete and are excluded.

## Try it

You need Linux, `git`, `make` and [uv](https://docs.astral.sh/uv/). No cluster, account or data.

```bash
git clone https://github.com/julienlafrance/mapreduce && cd mapreduce
make install
make demo
```

`make demo` generates 6 MiB of synthetic text, starts 4 worker processes, runs the three jobs, then recounts the text with a separate script that does not import the project. The end of its output:

```
1,345,688 words, 26,480 distinct, in 4 files
  count        0.34 s
  sort         0.07 s
  languages    0.22 s
  output/20261229_230411_4w_1c_4files_SUMMARY.md
  output/20261229_230411_4w_1c_4files_LANGUAGES.md
uv run python demo/check_counts.py demo/corpus output/sorted
Corpus:    4 files, 1345688 words, 26480 distinct
MapReduce: 4 parts, 1345688 words, 26480 distinct, 26480 lines
IDENTICAL: every word has exactly the same count
```

The sorted words are in `output/sorted/`, one part per worker. Joined in order, the parts form one list, from `the:128813` to the words that occur once. One wrong count makes the command fail.

Other commands: `make test` and `make demo CORES=4`. With cargo, `make rust` builds the Rust module, which `make demo ARGS=--rust` and `make bench` need. On your own files:

```bash
uv run mapreduce 4 --local --data-dir path/to/texts     # at least one file per worker
```

## How it works

```mermaid
flowchart LR
    M["Master<br/>commands and counters only"]
    subgraph W["Workers"]
        direction LR
        C["count<br/>own files"] -->|"direct exchange<br/>by hash"| R["add up"] -->|"direct exchange<br/>by frequency"| S["sort"]
        R --> L["languages"]
    end
    M -. "one barrier per step" .-> W
    S --> O[("sorted parts")]
```

- **Workers exchange data directly.** The master never receives the word lists. Each exchange has a known number of messages, so a missing one is an error and not a smaller result.
- **The sort is divided into two regions.** Many distinct words occur only once, so giving each worker a range of frequencies would send them all to the same one. Repeated words are divided by frequency and words that occur once by alphabetical prefix, from histograms.
- **A file is counted on several cores without counting a word twice.** Cuts are moved to the next blank. The tests cut nine difficult texts into 1 to 120 pieces and compare every count.
- **An incomplete job fails.** Totals are compared after the first exchange and again after the sort. Tests kill or freeze a worker, remove words, and kill the master.

[architecture.md](docs/architecture.md) follows a job step by step. [history.md](docs/history.md) gives the alternatives that were tried and dropped, the bugs found, and their fixes.

## Where to read the code

| File | Content |
|---|---|
| [`src/mapreduce/master.py`](src/mapreduce/master.py) | start here: the whole job, step by step |
| [`src/mapreduce/sorting.py`](src/mapreduce/sorting.py) | the plan that divides the sort |
| [`src/mapreduce/exchange.py`](src/mapreduce/exchange.py) | the exchange between workers |
| [`src/mapreduce/wordcount.py`](src/mapreduce/wordcount.py) | counting a file on several cores |
| [`rust/src/lib.rs`](rust/src/lib.rs) | the optional Rust version of that count |
| [`tests/test_sorting.py`](tests/test_sorting.py), [`tests/test_failures.py`](tests/test_failures.py) | what the sort guarantees, and what happens when something breaks |

## On several machines

```bash
uv run mapreduce --hosts node1,node2,node3 \
    --data-dir /shared/texts --output-dir /shared/results
```

The master starts one worker per host over ssh. The machines need the project at the same path and a shared directory. An inventory can also choose lightly loaded machines (`--cluster`). Workers listen on the network without authentication, so use this only on a trusted network. [cluster.md](docs/cluster.md) gives the setup and the security limits.

## Limitations

- No fault tolerance: a lost worker ends the job.
- The distinct words of a worker must fit in its memory.
- Scaling inside a worker is limited: in the 2025 runs, ten cores made the word count [2.0 to 2.8 times faster](docs/measurements.md#cores-per-worker) than one.
- The published version was tested on three virtual machines of one host. It has not run on the original cluster.
- No complete run with 120 workers exists, and the best cluster size is not established: 60 workers were faster than 40 in November and slower in December.
- Languages are guessed from single words. The accuracy was not measured.

## Origin and licence

I wrote this project alone in autumn 2025 for a Big Data course at Telecom Paris. The design, the choices and the cluster measurements date from then. In December 2026 the code was reworked for publication with AI coding agents, under my direction: a mode for one machine, exact counts, explicit failures, tests and shorter modules.

Released under the [MIT licence](LICENSE).
