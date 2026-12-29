# Architecture

A job is a master process and N workers. The master sends commands and collects counters. The workers hold the words and exchange them directly with each other.

File and function names below refer to `src/mapreduce/` unless a path is given.

## A job from start to end

```mermaid
flowchart LR
    F[("Input files")] --> C
    subgraph J1["Job 1: word count"]
        C["count<br/>words of its own files"] --> X1["exchange<br/>by hash of the word"] --> R["reduce<br/>add the counts"]
    end
    subgraph J2["Job 2: sort by frequency"]
        H["histograms"] --> P["partition<br/>by the master's plan"] --> X2["exchange"] --> S["local sort<br/>and write"]
    end
    subgraph J3["Job 3: languages"]
        L["detect the language<br/>of the top 10% of words"]
    end
    R --> H
    R --> L
    S --> K["check totals,<br/>copy the parts"] --> O[("output/sorted/<br/>sorted_part_N.txt")]
    L --> M[("LANGUAGES report")]
```

Every step runs on all workers at the same time. Job 3 reads the counts of job 1, which each worker keeps in memory.

`Master.run` in `master.py` is the whole sequence:

1. **Select the files.** `Master._select_files` lists the data directory in alphabetical order and takes the first `workers × files per worker`. A file is never split between workers.
2. **Start the workers.** `WorkerManager.start` launches one `python -m mapreduce.worker` per host, directly or through ssh, then waits until each one answers.
3. **Check the shared directories, then load the files.** Every worker must see its input files and the output directory (`Master._check_shared_directories`). A local worker reads them in place. A remote worker first copies them from the shared directory to its own `/var/tmp` (`Worker.load_files` and `_cached_copy` in `worker.py`).
4. **Count** (`Master.count_words`). Each worker counts the words of its files and already adds up repeated words, so it sends one pair per distinct word and not one per occurrence. The pairs are exchanged, then added. The number of occurrences counted before the exchange must equal the total after it. Each word ends on exactly one worker, chosen by hash (`worker_of` in `wordcount.py`).
5. **Sort** (`Master.sort_words`). The workers exchange the words again, this time according to frequency, and each sorts its share.
6. **Check** (`Master.check_nothing_was_lost`). The sorted files are read back. Their number of words and of occurrences must equal what the count produced.
7. **Collect** (`Master.collect_sorted_parts`). Workers copy their part to `output/sorted/`. The master waits until it sees every file there, with the right size.
8. **Languages** (`Worker.languages`), then the reports (`save_reports` in `reports.py`).

`--stop-after 1` or `2` ends the job earlier.

## Who talks to whom

```mermaid
sequenceDiagram
    participant M as Master
    participant A as Worker 0
    participant B as Worker 1
    Note over M,B: every arrow from the master goes to all workers, and it waits for all replies
    M->>A: count
    M->>B: count
    A-->>M: done
    B-->>M: done
    M->>A: exchange_open
    M->>B: exchange_open
    Note over A,B: everyone now listens
    M->>A: exchange_send
    M->>B: exchange_send
    A->>B: words owned by worker 1
    B->>A: words owned by worker 0
    M->>A: exchange_finish
    M->>B: exchange_finish
    A-->>M: all messages received, or an error
    B-->>M: all messages received, or an error
    M->>A: reduce
    M->>B: reduce
```

**Master to worker.** One TCP connection per worker, on port `base + i` (30000 + i by default). A command is one line of JSON, `{"command": "count"}`, and the reply is one line, `{"result": ...}` or `{"error": ...}`. Each public method of the class `Worker` is a command. `WorkerManager.send_to_all` sends one command to every worker and returns when all have replied, so each command is a barrier.

**Worker to worker.** On port `base + 1000 + i`, `exchange.py` opens one connection for each ordered pair of workers and sends one message on it: sender, length, then the `(word, count)` pairs serialized with msgpack and compressed with zstd at level 3. One exchange with N workers makes N × (N − 1) connections.

**Why three commands for one exchange.** `exchange_open`, `exchange_send` and `exchange_finish` are separate barriers (`Master._exchange`). No worker sends before all are listening, and no worker continues before it has one message from each of the others. A worker with nothing to send still sends an empty list. That is how the receiver distinguishes "no data" from "lost data".

The master never receives the word lists. It does see counters and, for the sort, how many words have each frequency and each two-letter prefix.

## Counting on several cores without counting a word twice

`split_file` in `wordcount.py` cuts a file into byte ranges, one per core. A fixed cut could fall inside a word, which would then be counted as two, or inside a multi-byte character. Each boundary is therefore moved forward to the next ASCII blank (space, tab, line feed or carriage return).

Such a byte is never part of a word, and in UTF-8 it is never part of a longer character. The ranges touch without overlapping. The sum of their counts is the count of the whole file, whatever the number of ranges.

`tests/test_chunking.py` checks this on nine short texts chosen to break it, cut into 1 to 120 pieces: accents, invalid UTF-8, the Greek final sigma, a file without any blank. That last case also shows the cost of the rule. Without blanks, a file stays in one piece and only one core works on it.

`count_with_python` runs `count_chunk` on each range, in one process per core. The processes come from `process_pool` in `pools.py`, which uses the `forkserver` method: the worker already has threads and signal handlers, and a plain fork would copy them in an arbitrary state.

A word is a run of Latin, Greek, Cyrillic, Hebrew or Arabic letters after lowercasing (`WORD` in `wordcount.py`). The Latin range stops at U+00FF, so `złoty` gives two words, `z` and `oty`; it also contains the signs × and ÷. The program does not interpret the WET format: the headers of a CommonCrawl file are counted as text.

## Dividing the sort

The module is `sorting.py`.

The output must be one sorted list, cut into one part per worker: joined in order, the parts must form the full list, by decreasing frequency and then by word. The obvious plan gives each worker a range of frequencies. It fails when a large share of the distinct words occur exactly once, as in text. One frequency, 1, holds them all, and they all go to the same worker.

In the demo corpus, which is synthetic, 22,911 of the 26,480 distinct words occur once. Splitting by frequency alone would send at least 22,911 words to one of the four workers. The actual parts hold 3,569, 8,067, 7,964 and 6,880 (`make demo`, then `wc -l output/sorted/*`).

The plan has two regions:

```mermaid
flowchart LR
    subgraph A["words that occur at least twice"]
        W0["part 0<br/>from the:128813<br/>to zozovipo:2"]
    end
    subgraph B["words that occur once, split by prefix"]
        W1["part 1<br/>starts at bababagri"] --> W2["part 2<br/>starts at lababa"] --> W3["part 3<br/>starts at rubababa"]
    end
    W0 --> W1
```

1. Each worker sends two histograms: distinct words per frequency, and per two-letter prefix (`histograms`).
2. The master adds them up and fills the workers one by one, up to an equal number of distinct words (`make_plan`). Words that occur at least twice are divided by frequency range. The remaining workers divide the words that occur once by alphabetical prefix. Within one frequency the order is alphabetical, so the global order holds.
3. Each worker finds the destination of each word with a binary search (`partition`), and the exchange runs again.
4. Each worker sorts what it received with Polars (`sort_pairs`) and writes one `word:count` per line.

The unit of balance is the number of distinct words and not of occurrences, because that is what a sort has to process.

Two limits remain. One frequency is never split, except 1: if half of the words occurred exactly twice, one worker would get them all. The prefix histogram covers all words, although it only places those that occur once, so the alphabetical shares are approximate.

`tests/test_sorting.py` compares the joined parts with a plain `sorted()`, on six vocabularies and six numbers of workers.

## Languages

`languages.py` takes the 10% most frequent distinct words of each worker (`most_frequent`) and asks `fast-langdetect` for the language of each word, alone. Words of one or two letters are filed as `unknown`. Occurrences are then added per language.

A single word says little about its language, and frequent short words are shared by several. The result is an indication, and its accuracy has not been measured. The tests only check that it does not depend on the number of cores or on arrival order.

## The optional Rust module

`rust/src/lib.rs` exposes one function, `map_and_combine_many_msgpack`. With `--rust` it replaces the counting step, and only that: splitting, matching, counting and adding up within a worker. The exchange, the sort and everything else stay in Python.

It counts with threads in one process, where Python needs several processes and has to move their results between them. It returns a single msgpack buffer, which Python decodes once (`count_with_rust` in `wordcount.py`).

Two rules must be the same on both sides, or a job would be wrong. Both use the same word pattern, and both send a word to worker `xxh64(word) mod N`. Python's built-in `hash` cannot be used, since it changes from one process to the next. `tests/test_chunking.py` and `tests/test_partition.py` check the counts and the destinations of both versions.

Decoding and lowercasing are not parallel in the Rust version: it does both on the whole file before splitting it.

Timings are in [measurements.md](measurements.md#python-and-rust-on-one-machine).

## Failures

There is no fault tolerance. A lost worker ends the job, because its data is only in its memory. The program is written so that an incomplete job does not pass for a successful one: in each case below, it exits with code 1 and a message that says what failed. The exception is a killed master, which cannot report anything.

| Event | Detected by | Test in `tests/test_failures.py` |
|---|---|---|
| A step raises an error in a worker | the `error` field of the reply (`Worker._execute`) | `test_worker_error` |
| A worker dies | the closed connection or the ended process (`WorkerManager._read_line`) | `test_worker_killed` |
| A worker freezes | no reply within `--timeout`, 600 s by default | `test_worker_frozen` |
| A message is missing or cut | `Exchange.finish` | in `tests/test_exchange.py` |
| The first exchange loses an occurrence | `Master.count_words` | `test_words_lost_by_the_first_exchange` |
| The sort loses a word or an occurrence | `Master.check_nothing_was_lost` | `test_words_lost_by_the_sort` |
| A machine does not see its input files or the output directory | `Master._check_shared_directories`, before the count | `test_unshared_directory_is_noticed_before_counting` |
| A part does not reach the output directory | `Master.collect_sorted_parts` | `test_output_directory_not_shared` |
| A port is already in use | `WorkerManager._check_port_is_free`, or `exchange_open` | `test_port_in_use` |
| The master is killed | `Worker._watch_master`: each worker stops, even during a command | `test_master_killed_during_the_exchange` |

A command is sent once and never repeated. After a timeout, a second copy could run twice and shift all later replies.

`WorkerManager.stop` closes the connections, which is enough for a healthy worker. If one does not leave within 2 s, the master kills that worker's process group and removes its work directory, over ssh if it is remote. It does not touch any other process.

These checks compare totals: occurrences after the first exchange, distinct words and occurrences after the sort. They cannot see a mistake made while reading the words. For that, `demo/check_counts.py` recounts the corpus without importing the project and compares every word.

## Choosing machines

`mapreduce-cluster` (`inventory.py`) keeps a DuckDB table of known machines, their last measured state, and a list of exclusions. `Inventory.select` ranks the usable machines by ssh latency, or by memory when each worker has several files. [cluster.md](cluster.md#3-or-let-the-program-choose-the-machines) gives the commands and the criteria.

## Limits of the design

- The words of a worker must fit in its memory. Nothing is written to disk between steps, except the sorted part, which goes to `/dev/shm` when it exists.
- Work is divided by number of files, in alphabetical order. Files of unequal size, or machines of unequal speed, make everyone wait for the slowest at each barrier.
- The number of connections in an exchange grows with the square of the number of workers.
- Linux only: the program relies on `/proc` and `/var/tmp`.
