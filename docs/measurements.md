# Measurements

There are three series. They differ in code, machines or inputs, so their times must not be compared with each other.

| Series | Date | Code | Machines | Raw data |
|---|---|---|---|---|
| [Cluster runs](#cluster-runs) | Nov. 21 to Dec. 1, 2025 | original version, Python | school cluster, 10 cores per worker | [`results/runs.csv`](../results/runs.csv), logs in [`results/raw/`](../results/raw/) |
| [Cores per worker](#cores-per-worker) | Nov. 21, 2025 | original version, Python | school cluster, 1 to 10 cores per worker | [`results/cores_per_worker_runs.csv`](../results/cores_per_worker_runs.csv) |
| [Python and Rust on one machine](#python-and-rust-on-one-machine) | Dec. 29, 2026 | published version | one virtual machine | [`results/local/`](../results/local/) |

Every number below is in [`results/summary.json`](../results/summary.json) or in those CSV files. `make figures` rebuilds `runs.csv` from the raw logs, then `summary.json` and the figures from the CSV files.

The cluster runs were made with the code of 2025, which had bugs that are [now fixed](history.md#fixed-in-december-2026). None of their outputs was compared with an independent count. They are published as time measurements and do not show that the counts were exact.

Times are wall-clock seconds seen by the master. "Word count" always means the whole first job: map, exchange and reduce. "Map" is its first phase, counting on each worker.

## Cluster runs

The program ran on shared machines of unequal speed, with 10 processes per worker. The main input was 120 CommonCrawl files: 38.0 GiB (40.8 GB). Other runs used 6 to 160 files. Three jobs follow each other: word count, sort by frequency, language estimate.

76 runs, three campaigns:

- **November 21-22**: 1 to 120 workers, with the only one-worker run on the 120 files. Four other runs used 10, 20, 80 and 160 files.
- **November 29**: 3 to 24 workers.
- **November 30 to December 1**: 3 to 60 workers on the 120 files, and 3 to 20 workers on 6 to 100 files. The sort changed that night: its times come only from later runs.

The times exclude worker startup and file copies to local disks. The logs give no time for these copies, except in the two runs with 120 workers. In the December run with 40 workers, 319 s of the elapsed time belong to no logged phase (`uncovered_s` in `runs.csv`), and most of it is probably the copy. This uncovered time is under 1 s in 45 of the 76 runs, and the program skipped files already present on the local disk.

Ten runs are excluded. In 9, the exchange waited 300 s for messages that never came, then continued. The last, with 120 workers, finished its word count in 21.5 s but 13.7% of the logged occurrences were missing.

### Fixed input, more workers

| Workers | Nov. word count (s) | Nov. all jobs (s) | Dec. word count (s) | Dec. all jobs (s) |
|---|---|---|---|---|
| 1 | 795.9 | 1060.8 | – | – |
| 3 | 266.0 | 323.6 | 217.6 (6 runs) | 266.0 |
| 12 | 81.7 | 111.3 | 62.9 (2 runs) | 79.7 (2 runs) |
| 40 | 37.6 (2 runs) | 72.7 (2 runs) | 25.2 | 45.4 |
| 60 | 30.9 (2 runs) | 69.7 (2 runs) | 30.3 | 58.8 |

Cells without a note are single runs. Cells with a note are means.

![November times and speedup](../results/figures/scaling_november.png)

In November, the word count was 25.8 times faster with 60 workers than with one (43% efficiency). All three jobs together: 15.2 times.

![December times and speedup](../results/figures/scaling_december.png)

December has no one-worker run: its speedups are relative to 3 workers. From 3 to 40 workers, the word count became 8.6 times faster, for an ideal of 13.3. The 40-worker run processed 858 MiB/s over the three jobs.

### Amdahl fit

The model is T(N) = a + b/N, fitted on relative errors with one point per worker count, and a serial fraction s = a / (a + b).

![Amdahl fit](../results/figures/amdahl_fit.png)

| Word count | s | 95% interval |
|---|---|---|
| November, 1 to 60 workers | 2.3% | 2.1 to 2.5 |
| December, 3 to 40 workers | 1.4% | 1.1 to 1.7 |
| December, 3 to 60 workers | 2.0% | 1.4 to 2.9 |

In December, the one-worker time is an extrapolation of the model. The model cannot describe a slowdown and misses the December run at 60 workers by 36%. The intervals describe the fit, not run-to-run variation. The term `a` gathers everything that does not shrink with N: waiting and imbalance, not only serial code.

### Where the time goes

![Phases](../results/figures/phases.png)

In December, map took 77% of the time of the three jobs with 3 workers and 45% with 40. The exchange of the word count did not grow at the largest size: 3.9 s with 40 workers, 2.8 s with 60. Map went from 20.3 to 26.4 s and the sort job from 10.3 to 15.6 s. The cause was not measured.

In November, 170.8 s of the one-worker count fall outside every phase, against at most 0.73 s in December. Workers then returned all their words to the master, which probably explains it. The November speedup includes this cost.

### Constant load per worker

![Constant load](../results/figures/constant_load.png)

With 10 files per worker, the word count took 55.5 s with 3 workers and 62.9 s with 12 (2 runs each). With 2 files per worker, it took 12.1 s with 3 workers (4 runs) and 30.3 s with 60 (single run). Machine speed is mixed in: with 12 workers, the slowest worker's map took 1.9 to 2.0 times as long as the fastest's.

### Reading the raw logs

The logs in `results/raw/` are in French. Machine names were replaced for publication. In 11 logs of November 21-22, the word "TeraSort" is missing from three lines: according to the file dates, it was removed on November 26, 2025. For four edited logs an unedited copy exists, and nothing else differs. The other lines are as the program wrote them.

Several labels are misleading. The program of 2025 is not in this repository, but [`results/code-2025/`](../results/code-2025/) holds the passages that settle these cases, copied from two commits: `ee5ba8b` (November 19), the last one before the campaign of November 21-22, and `8c44ada` (December 1, 02:42), the last one before the runs marked `final_sort_code` in `runs.csv`, and one hour before the 40-worker run. They show what the program did at that commit. They do not prove which copy was installed on the machines.

| In the logs | What it means |
|---|---|
| "TeraSort", the `SAMPLE` row (1%, 0 samples) and the "quantiles" of the `SPLIT` row (November 21-22) | Stale. Nothing was sampled. With N workers the boundaries were the frequencies 1 to N − 1. |
| "Bucket Sort + Hash", "par bucket + hash", "hash ASC" (November 29 to December 1) | Stale. At `8c44ada`, words that occur at least twice were divided by frequency, the others by two-letter prefix, and each worker sorted by decreasing count, then by word. Earlier runs used intermediate versions of this design, not reproduced here. |
| `SORT` "Tri local externe" (same runs) | Stale. The sort ran in memory, with Polars. |
| `DISTRIBUTE`, in the sort (same runs) | Not only the sending of parameters: each worker also divided its words during this step. |
| The detection mode of the language job, "Dictionary (20 langues)" | Stale fixed text. The program used fast-langdetect, and the same logs report 158 to 177 languages. |
| `COMBINE`, in the table of phases | Time from the first worker to finish its map to the last. It mostly measures how unevenly they finished, and it overlaps `MAP`. The combine times of the workers are in their own table. |
| `SORT`, in the word count | Not a sort: the joining of received lists. |
| `File load` and `File distribution`, 0.00 s | Not recorded. Only the two runs with 120 workers have values, up to 343 s. |
| `Efficiency` | Word count time divided by total elapsed time. It is not a parallel efficiency. |
| `Mem peak` | Highest value read after each file. `Mem final` was read later, so it is larger in 74 of the 76 logs. Both are 0 in the other two. |
| "MB" | MiB: the program divides by 1024². |
| "V1.0" | Fixed title of all these logs. The published version is 2.0.0. |

### Known limits of the cluster runs

- **The counts are not known to be exact.** The effect of the [bugs of the 2025 version](history.md#fixed-in-december-2026) on these runs was not measured.
- **The logged word total is a partial check.** It covers the 10% most frequent words of each worker, about 4.67 billion occurrences in December. It would not reveal lost rare words or words lost by the sort, and 33 December runs have no total at all.
- **120 workers**: no complete run exists.
- **Repeatability**: in December, 4, 5, 6, 10, 30, 40 and 60 workers each have a single run on the 120 files.
- **The best cluster size** is open: 60 workers beat 40 in November and lost in December.
- **Rust on the cluster** was not measured. The Rust path of 2025 reported a combine time of 0 for each worker, and every log shows at least 0.85 s.
- **Progress between campaigns** cannot be read from these times: the December code also counts words in Greek, Cyrillic, Hebrew and Arabic letters.

## Cores per worker

54 runs of the word count, made just before the first campaign, with 1 to 10 cores per worker and four fixed inputs. The individual logs of these runs are lost: only the CSV file remains. One run is excluded because its exchange waited more than 300 s.

![Cores per worker](../results/figures/cores_per_worker.png)

| Input | Runs | Word count, 1 core (s) | 10 cores (s) | Speedup, word count | Speedup, map alone |
|---|---|---|---|---|---|
| 1 worker, 1 file | 10 | 13.3 | 4.8 | 2.8 | 4.2 |
| 1 worker, 5 files | 10 | 84.5 | 31.8 | 2.7 | 3.2 |
| 8 workers, 8 files | 23 | 15.7 | 7.1 | 2.2 | 4.6 |
| 16 workers, 16 files | 10 | 17.0 | 8.5 | 2.0 | 4.6 |

In these runs, ten cores made the word count 2.0 to 2.8 times faster than one, and most of the gain is reached with 5. The reason was not isolated. Most points are single runs; only the 8-worker series has repetitions.

## Python and Rust on one machine

The machine is a virtual machine with 8 vCPUs (AMD EPYC 7B13) on a shared host, with Python 3.13. The input is 400 MiB of synthetic text. Each time is the median of 3 runs. The script compares the first output with an independent count and all others with the first, and stops at any difference.

The spread between the 3 runs understates the uncertainty: in an earlier series, not published, on a slightly older version of the code, the medians of the word count were 4 to 17% different, and whether this comes from the code or from the load of the shared host is not known.

![Python and Rust on one machine](../results/figures/local_engines.png)

Four workers on 4 files:

| Cores per worker | Word count, Python (s) | Word count, Rust (s) | Ratio | Whole command, Python (s) | Whole command, Rust (s) | Ratio |
|---|---|---|---|---|---|---|
| 1 | 7.84 | 3.91 | 2.0 | 9.39 | 5.46 | 1.7 |
| 2 | 4.39 | 2.52 | 1.7 | 6.03 | 4.14 | 1.5 |
| 4 | 4.36 | 2.57 | 1.7 | 6.18 | 4.29 | 1.4 |

For the word count, Rust is 1.7 to 2.0 times faster than Python, depending on the number of cores per worker. The module only replaces the map, so the ratio is smaller over the whole command, which here includes startup and the sort but not the languages. With 4 cores per worker, 16 processes or threads share 8 vCPUs: that row says nothing about scaling.

One to 8 workers with one core each, on 8 files:

| Workers | Python (s) | Speedup | Rust (s) | Speedup |
|---|---|---|---|---|
| 1 | 27.49 | 1.0 | 14.32 | 1.0 |
| 2 | 14.88 | 1.8 | 7.52 | 1.9 |
| 4 | 7.54 | 3.6 | 3.82 | 3.7 |
| 8 | 4.15 | 6.6 | 2.19 | 6.5 |

This scaling is local. All workers share one machine and no data crosses a network, so it does not predict the behaviour of a cluster.

To measure on your own machine:

```bash
make rust                                          # needs cargo
make bench SIZE=400                                # Python and Rust, 1, 2 and 4 cores per worker
make bench-scaling SIZE=400                        # Python, 1 to 8 workers
uv run python benchmarks/bench.py scaling --engine rust --size 400
```

The CSV files are written to `output/bench/`. `SIZE` is in MiB. In these files, `map_s` is the map phase and `count_job_s` the whole word count.
