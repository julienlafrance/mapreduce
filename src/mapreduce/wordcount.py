"""Word count of a file, shared between cores without counting any word twice."""

import itertools
import os
import re
import time
from collections import Counter

import msgpack
import xxhash

from mapreduce.pools import process_pool

try:
    import mapreduce_rust
except ImportError:
    mapreduce_rust = None

# Latin, Greek, Cyrillic, Hebrew and Arabic letters. Same pattern in rust/src/lib.rs.
WORD = re.compile(r"[a-zA-Z\u00C0-\u00FF\u0370-\u03FF\u0400-\u04FF\u0590-\u05FF\u0600-\u06FF]+")
ASCII_BLANK = re.compile(rb"[ \t\r\n]")


def worker_of(word: str, num_workers: int) -> int:
    """Worker that adds up the counts of this word; the Rust module must agree."""
    return xxhash.xxh64_intdigest(word) % num_workers


def split_file(path: str, num_chunks: int, min_chunk_size: int = 1024) -> list:
    """
    Cut a file into contiguous byte ranges [start, end).

    Each boundary is moved to the next ASCII blank. Such a byte is never part of a word nor of a multi-byte
    UTF-8 character, and changes neither the decoding of invalid bytes nor the lower case of the text around
    it (Greek final sigma). The ranges therefore add up to exactly the count of the whole file.
    """
    size = os.path.getsize(path)
    chunk_size = max(min_chunk_size, -(-size // num_chunks))
    bounds = [0]
    with open(path, "rb") as f:
        for target in range(chunk_size, size, chunk_size):
            if target > bounds[-1]:  # otherwise a very long word already went past this boundary
                bounds.append(_next_blank(f, target))
    bounds.append(size)
    return [(start, end) for start, end in itertools.pairwise(bounds) if start < end]


def _next_blank(f, position: int) -> int:
    f.seek(position)
    while block := f.read(65536):
        if blank := ASCII_BLANK.search(block):
            return position + blank.start()
        position += len(block)
    return position


def count_chunk(path: str, start: int, end: int, num_workers: int) -> list:
    """Count the words of a range; return one {word: count} dictionary per destination worker."""
    with open(path, "rb") as f:
        f.seek(start)
        text = f.read(end - start).decode("utf-8", errors="replace").lower()
    partitions = [{} for _ in range(num_workers)]
    for word, count in Counter(WORD.findall(text)).items():
        partitions[worker_of(word, num_workers)][word] = count
    return partitions


def count_with_python(paths: list, num_workers: int, cores: int) -> tuple:
    """Count files with one process per core; return (partitions, durations)."""
    partitions = [{} for _ in range(num_workers)]
    times = {"map_time": 0.0, "combine_time": 0.0}
    with process_pool(cores) as pool:
        for path in paths:
            started = time.perf_counter()
            jobs = [pool.submit(count_chunk, path, *chunk, num_workers) for chunk in split_file(path, cores)]
            results = [job.result() for job in jobs]
            counted = time.perf_counter()
            for result in results:
                for total, part in zip(partitions, result, strict=True):
                    for word, count in part.items():
                        total[word] = total.get(word, 0) + count
            times["map_time"] += counted - started
            times["combine_time"] += time.perf_counter() - counted
    return partitions, times


def count_with_rust(paths: list, num_workers: int, cores: int) -> tuple:
    """Same result as count_with_python, computed by threads in the Rust module."""
    if mapreduce_rust is None:
        raise RuntimeError("the Rust module is not built on this machine (make rust)")
    started = time.perf_counter()
    packed = mapreduce_rust.map_and_combine_many_msgpack(paths, num_workers, cores)
    partitions = msgpack.unpackb(packed, raw=False)
    return partitions, {"map_time": time.perf_counter() - started, "combine_time": 0.0}
