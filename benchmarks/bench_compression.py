#!/usr/bin/env python3
"""
Which compression suits the data that workers exchange?

The payload is what one worker really sends to another after the count: (word, count) pairs in msgpack. Every
codec must give it back unchanged. "zstd-3 + dictionary" uses a dictionary trained on the other files.

Usage: python benchmarks/bench_compression.py <corpus directory> [--workers 4] [--repeats 50]
"""

import argparse
import csv
import statistics
import time
from pathlib import Path

import blosc2
import lz4.frame
import msgpack
import snappy
import zstandard

from mapreduce.wordcount import count_chunk, split_file

DICTIONARY_BYTES = 64 * 1024
SAMPLES_PER_FILE = 64
FIELDS = ["codec", "bytes", "saved_percent", "compress_ms", "decompress_ms"]


def payload(path: Path, workers: int, chunk: tuple | None = None) -> bytes:
    """Message from the worker that counts this file (or a chunk of it) to worker 1."""
    start, end = chunk or (0, path.stat().st_size)
    return msgpack.packb(list(count_chunk(path, start, end, workers)[1].items()))


def train_dictionary(paths: list, workers: int) -> zstandard.ZstdCompressionDict:
    samples = [
        payload(path, workers, chunk) for path in paths for chunk in split_file(path, SAMPLES_PER_FILE)
    ]
    size = min(DICTIONARY_BYTES, sum(map(len, samples)) // 100)  # zstd advises 100 times more samples
    return zstandard.train_dictionary(size, samples)


def codecs(dictionary: zstandard.ZstdCompressionDict) -> dict:
    """(compress, decompress) functions by name."""

    def zstd(level, **options):
        return (
            zstandard.ZstdCompressor(level=level, **options).compress,
            zstandard.ZstdDecompressor(**options).decompress,
        )

    return {
        "none": (bytes, bytes),
        "lz4-0": (lambda data: lz4.frame.compress(data, compression_level=0), lz4.frame.decompress),
        "lz4-9": (lambda data: lz4.frame.compress(data, compression_level=9), lz4.frame.decompress),
        "snappy": (snappy.compress, snappy.decompress),
        "blosc2-lz4": (lambda data: blosc2.compress(data, typesize=1, clevel=1), blosc2.decompress),
        "zstd-1": zstd(1),
        "zstd-3": zstd(3),
        "zstd-3 + dictionary": zstd(3, dict_data=dictionary),
    }


def median_ms(function, data: bytes, repeats: int) -> float:
    durations = []
    for _ in range(repeats):
        started = time.perf_counter()
        function(data)
        durations.append(time.perf_counter() - started)
    return statistics.median(durations) * 1000


def measure(name: str, compress, decompress, data: bytes, repeats: int) -> dict:
    compressed = compress(data)
    if decompress(compressed) != data:
        raise ValueError(f"{name} does not give the data back")
    return {
        "codec": name,
        "bytes": len(compressed),
        "saved_percent": round(100 * (1 - len(compressed) / len(data)), 1),
        "compress_ms": round(median_ms(compress, data, repeats), 3),
        "decompress_ms": round(median_ms(decompress, compressed, repeats), 3),
    }


def main():
    parser = argparse.ArgumentParser(description="Compression of the data exchanged between workers")
    parser.add_argument("corpus", type=Path)
    parser.add_argument(
        "--workers", type=int, default=4, help="number of workers sharing the words, at least 2"
    )
    parser.add_argument("--repeats", type=int, default=50, help="measurements per codec, median kept")
    parser.add_argument("--out", type=Path, default=Path("output/bench/compression.csv"))
    args = parser.parse_args()

    tested, *others = sorted(path for path in args.corpus.iterdir() if path.is_file())
    data = payload(tested, args.workers)
    print(f"One message between {args.workers} workers, from {tested.name}: {len(data):,} bytes")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with open(args.out, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, FIELDS)
        writer.writeheader()
        print(f"{'codec':20} {'bytes':>10} {'saved':>7} {'compress':>12} {'decompress':>12}")
        for name, (compress, decompress) in codecs(train_dictionary(others, args.workers)).items():
            row = measure(name, compress, decompress, data, args.repeats)
            writer.writerow(row)
            print(
                f"{name:20} {row['bytes']:>10,} {row['saved_percent']:>6}% "
                f"{row['compress_ms']:>9.3f} ms {row['decompress_ms']:>9.3f} ms"
            )
    print(args.out)


if __name__ == "__main__":
    main()
