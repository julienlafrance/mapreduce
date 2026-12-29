# Results

Raw measurements, and what is computed from them. [docs/measurements.md](../docs/measurements.md) explains how to read them.

| Path | Content |
|---|---|
| `raw/` | logs of the program in November and December 2025, in French, one folder per campaign |
| `runs.csv` | one line per run, built from `raw/` by `scripts/extract_runs.py` |
| `cores_per_worker_runs.csv` | 54 runs of November 21, 2025, with 1 to 10 cores per worker; their logs are lost |
| `local/` | output of `benchmarks/bench.py` in December 2026, with the published version on one virtual machine |
| `code-2025/` | passages of the 2025 program that explain labels of the logs, copied unchanged; file names give the commit and the lines |
| `summary.json` | numbers quoted in the documentation, computed from the CSV files by `scripts/summarise_runs.py` |
| `figures/` | drawn from the CSV files by `scripts/plot_results.py` |

`make figures` runs the three scripts. The versions of matplotlib and numpy are fixed in `uv.lock`.

In `raw/`, machine names were replaced for publication: `worker-NNN` is a machine, the same in every file, and `group-NN` gathers machines of the same family. Six runs were stored twice; one copy is kept. [Reading the raw logs](../docs/measurements.md#reading-the-raw-logs) lists the labels that mislead.

The logs print "MB" but divide by 1024²: volumes and throughputs are in MiB.

In the `.json` files of `local/`, `commit` names a commit of the private development history. Since then, the code that counts, exchanges and sorts has not changed; names, messages, machine selection and tests have.

## Columns of `runs.csv`

| Column | Meaning |
|---|---|
| `count_s` | word count job, `PIPELINE` in the logs |
| `count_throughput_mib_s` | throughput of that job, as logged |
| `count_map_s`, `count_shuffle_s`, `count_reduce_s` | its successive phases; reduce is the slowest worker's own time |
| `overlap_combine_s`, `overlap_sort_s` | `COMBINE` and `SORT` in the logs: they overlap map and shuffle, so they must not be added to them |
| `sort_s`, `sort_*_s` | frequency sort job and its phases, which do not add up to the total |
| `language_s` | language job; empty when it was not run |
| `pipeline_s` | `count_s + sort_s + language_s` |
| `count_wall_s` | time from the start of the run to the end of the count |
| `startup_s`, `file_listing_s`, `file_distribution_s`, `shutdown_s` | times logged outside the count; `file_distribution_s` is 0 except in the two runs with 120 workers |
| `overhead_s` | sum of these four, as logged; the shutdown comes after `count_wall_s` ends |
| `uncovered_s` | `count_wall_s` minus `count_s` and the three times before the count: probably file copies for the most part |
| `worker_*_s` | times reported by the workers themselves |
| `top10pct_occurrences` | occurrences covered by the 10% most frequent words of each worker, not a full total |
| `final_sort_code` | `yes` if the run started after the last change to the sort job |
| `workers_missing_messages` | workers that received fewer messages than expected; empty without a detailed log |
| `missing_words_pct` | gap to the largest `top10pct_occurrences` of the same campaign and input |
| `status` | `complete`, `timeout` (the shuffle waited 300 s or more) or `incomplete` (words missing without a timeout) |
| `status_evidence` | what the `complete` status rests on |

`cores_per_worker_runs.csv` uses the same names, without the `count_` prefix for the phases. In `local/`, `map_s` is the map phase and `count_job_s` the whole word count job. The column names of these files were changed after the runs; `100MB` in a corpus name means 100 MiB.
