# Design history

This MapReduce was written alone for a Big Data course at Telecom Paris, between September and December 2025. In December 2026 it was reworked for publication. This page tells, subject by subject, what was tried, what was kept and why. How the program works today is in [architecture.md](architecture.md), and all timings are explained in [measurements.md](measurements.md).

The development history is private. Figures marked "reported" come from its commit messages, and their raw output is not published. Run ids such as `20251201_034245` name logs in [`results/raw/`](../results/raw/).

| Period | Main change |
|---|---|
| September 2025 | file transfer between two machines, then a master and three workers |
| October 2025 | first word counts on CommonCrawl files, barriers, combiner, several processes per worker |
| November 10 to 19 | new exchange, distributed sort, language job, several files per worker |
| November 21 to 29 | first two measurement campaigns, optional Rust module, new division of the sort |
| November 30 to December 1 | last fixes to the sort, last campaign |
| December 2026 | rework for publication |

## The exchange between workers

The assignment ruled out routing words through the master, and workers sent data directly to each other from the first word count on. The number of connections grows with the square of the number of workers. An exchange in two levels, with one aggregator per group, was considered and not built.

**Knowing when it is over.** An early master slept for five seconds and assumed that the exchange was finished. Barriers replaced the sleep in October. Receivers still accepted connections until told to stop, so the next step could start too early. In November the exchange was rewritten: one connection to each other worker, and an exact number of senders to expect.

**A wait that hid failures.** If a message was still missing after 300 s, the master logged a warning at most and continued. On November 22, a run with 120 workers spent 338 s in the exchange (`20251122_123004`). Network congestion was blamed, and slow machines were excluded. The logs suggest another reading: exchanges of 300 s or more also occurred with 3, 8, 10, 12, 16 and 20 workers. Those runs had stopped waiting, not finished. The published version ends the job with an error instead.

**Volume.** With 64 workers, some did not receive all their messages. Each worker then began to add up repeated words before sending them, which reduces the volume but not the number of connections.

**Format.** JSON came first, then delimited text, then msgpack: building text in Python held the interpreter lock and blocked the sending threads. The exchange went from a reported 1.5 s to 0.3 s with 8 workers. For compression, LZ4, Snappy, Blosc2 and zstd were compared, and zstd was kept at level 3. `make bench-compression` compares them on one message of the demo: zstd removes 54.0% of it at level 1 and 57.7% at level 3, and a trained dictionary brings that to 58.2%. The ratios depend on the data, and this text is synthetic.

## The sort

**Why it is distributed.** The assignment asked for it. A note of November 2025 estimated 3.6 million distinct words, which one machine can sort. For that volume, sorting them on the master would be simpler and, by that note's estimate, faster. The central version was never written or timed.

**How it is divided.** Three designs were implemented and dropped before the present one:

1. Sampling frequencies to choose the boundaries between workers, as TeraSort does. It was replaced the same day, because so many words occur only once.
2. Fixed frequency thresholds. One worker received every word that occurs once. In the complete runs of November 21-22 with 12 to 60 workers, the local sort took 21.3 to 29.0 s and did not get faster with more machines (`sort_local_sort_s` in [`runs.csv`](../results/runs.csv)).
3. Hashing within groups of frequencies. The load was balanced, but the parts could no longer be joined in order.

The design kept, [two regions divided from histograms](architecture.md#dividing-the-sort), restored the order. With 40 workers, the local sort took 2.15 s in the last campaign (`20251201_034245`), against 26.5 s on November 22 (`20251122_170823`). The sorting code had changed in between, so the gain cannot be credited to the division alone. The labels of these logs describe older designs; [Reading the raw logs](measurements.md#reading-the-raw-logs) gives the evidence for what ran.

**Words lost on the way.** Three bugs of the sort lost words: a worker's own data sent to the wrong buffer (a reported 25 to 30% of the words), a partitioning that outlasted a socket timeout (a reported 66%), and words routed to the wrong group of workers (a reported 40%). The published version compares the sorted files with the count.

## Several files per worker

This took six attempts in two days of November:

1. Joining all files of a worker in memory made the map a reported 3 times slower. The commit blames the copying of large blocks between processes.
2. Shared memory was faster with one file and crashed with eight.
3. One pool of processes for all files: two files took a reported 4.2 times as long as one. The loop over files was blamed.
4. All chunks of all files submitted at once. The commit gives only an expected gain.
5. Processes that receive a position in the file and read their own chunk, instead of receiving text. Two files still took a reported 11 s, against 3 to 4 s expected.
6. The same, but one file after the other, with counts merged after each file. The time per file stayed at a reported 3.9 s from two to six files.

The last version went back to a loop over files, so the loop was probably not the main problem of the third. No experiment isolated the cause. `count_with_python` still works like the sixth.

## The Rust module

It was added on November 26 to count in threads and avoid moving results between Python processes. Python stayed the default, so that the project runs without a Rust toolchain. Its effect on the cluster is unknown, since no published run used it. The comparison made in 2026 is [local](measurements.md#python-and-rust-on-one-machine).

## Machines and files

**Machines.** The cluster was shared and its machines unequal. In October a slowdown at about 20 workers was first blamed on the shared file system; a test with 40 simultaneous reads showed no saturation, and two slow machines were blamed next. Workers were then chosen from a DuckDB inventory instead of a fixed list. In its last 2025 version, it kept machines with at least 12 cores and a load of at most 0.10, lowest ssh latency first. Latency became the first criterion after the 338 s exchange described above, so its link with slowness is not established. Giving more files to faster machines was considered and not implemented.

**Files.** The program takes the first files of the directory. The first files of a crawl may over-represent some sites or languages, so the results describe these files and not the crawl. Between November 10 and 18, files were at times chosen at random. The fixed order came back with a cache of the copied files, and it makes runs comparable. A random choice with a fixed seed is not implemented.

## Measuring the speedup

The method proposed for the course was to time one file on one worker and multiply by the number of files. That assumes that time grows linearly with volume. The one-worker run on all 120 files was measured instead, once, in November.

Startup, file copies and shutdown are left out of the published times.

## Fixed in December 2026

A mode that runs every worker on one machine, and a checker that recounts the words without using the project, showed that the results of the 2025 version were not exact.

| Defect of the 2025 version | Now | Test |
|---|---|---|
| With two or more cores per worker, Python counted some words twice where chunks meet | exact | `tests/test_chunking.py` |
| The Rust version split some words that contain signs such as `×` | exact | `tests/test_chunking.py` |
| A race between the count and the sort could lose words without an error | exact, and totals are compared | `test_slow_worker_loses_no_word`, `test_words_lost_by_the_sort` |
| A failed worker left the master waiting or, with Rust, let the job end with a success code | error, exit code 1 | `test_worker_error`, `test_worker_killed` |
| A missing message was ignored after 300 s | error | `tests/test_exchange.py` |

On the demo corpus of 1,345,688 words, the first defect added 82 words with 2 cores per worker, 248 with 4 and 558 with 8. The 2025 version is not in this repository, so these three figures cannot be reproduced from it.

The code was also cut into short modules, unused code and settings specific to the school were removed, and the inventory now asks each machine over ssh. The three jobs, the direct exchange, the division of the sort and the Rust module are those of 2025.

## Compared with Hadoop

This compares designs only. Hadoop was not run.

| | This project | Hadoop MapReduce |
|---|---|---|
| Exchange | direct between workers, from memory to memory | reducers fetch files that the mappers wrote to local disk |
| Losing a machine | the job fails with an error | the lost tasks run again elsewhere |
| Input data | shared directory, copied to local disks | HDFS, replicated blocks, tasks placed near the data |
| Limit on volume | the distinct words of a worker fit in its memory | intermediate data can exceed memory |
| Unit of work | whole files, divided in advance | blocks, given to machines as they become free |
