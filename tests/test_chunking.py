"""Cutting a file into chunks: each word is counted once and only once."""

from collections import Counter

import msgpack
import pytest

from conftest import count_words, needs_rust
from mapreduce.wordcount import count_chunk, split_file

CASES = {
    "ascii": b"the quick brown fox jumps over the lazy dog " * 12,
    "accents": "el ñandú pingüino y la canción, CIGÜEÑA schön ".encode() * 10,
    # × ÷ and Arabic digits belong to the word pattern without being alphabetic
    "not_alphabetic": "a×b 3×4 8÷2 سلام، ١٢٣ מֶלֶךְ ".encode() * 10,
    # the lower case of Σ depends on the letters around it, even behind an apostrophe
    "sigma": "ΟΔΥΣΣΕΥΣ ΟΣ'Α ΟΣ.Α Σ ".encode() * 10,
    "invalid_bytes": b"abc\xff\xfedef \xc3 \xe2\x82 x\xf0\x9f " * 12,
    "no_blank": "word,other;señal.".encode() * 20,
    "giant_word": b"a " + b"b" * 300 + b" c",
    "smaller_than_the_cores": "ñu fú".encode(),
    "empty": b"",
}


def count_python(path, chunks, workers=3) -> Counter:
    total = Counter()
    for start, end in split_file(path, chunks, min_chunk_size=1):
        for part in count_chunk(path, start, end, workers):
            total.update(part)
    return total


def count_rust(path, chunks, workers=3) -> Counter:
    import mapreduce_rust

    parts = msgpack.unpackb(
        mapreduce_rust.map_and_combine_many_msgpack([str(path)], workers, chunks), raw=False
    )
    return sum((Counter(part) for part in parts), Counter())


@pytest.fixture(params=CASES)
def sample(request, tmp_path):
    path = tmp_path / "sample.txt"
    path.write_bytes(CASES[request.param])
    return path, CASES[request.param]


def test_known_counts(tmp_path):
    """Counts written by hand, so as not to depend on the reference function."""
    path = tmp_path / "sample.txt"
    path.write_bytes("The cat and the dog; THE Cat, naš pán 3×4".encode())  # š is not in the pattern
    expected = {"the": 3, "cat": 2, "and": 1, "dog": 1, "na": 1, "pán": 1, "×": 1}
    for chunks in range(1, 45):
        assert count_python(path, chunks) == expected


def test_python_exact_for_every_chunk_count(sample):
    path, data = sample
    for chunks in range(1, 121):
        assert count_python(path, chunks) == count_words(data), f"{chunks} chunks"


@needs_rust
def test_rust_exact_for_every_chunk_count(sample):
    path, data = sample
    for chunks in range(1, 121):
        assert count_rust(path, chunks) == count_words(data), f"{chunks} chunks"


def test_ranges_cover_the_file_without_overlap(sample):
    path, data = sample
    for chunks in range(1, 121):
        ranges = split_file(path, chunks, min_chunk_size=1)
        assert b"".join(data[start:end] for start, end in ranges) == data
        assert len(ranges) <= chunks


def test_file_is_really_split(tmp_path):
    """Without this check, cutting into a single chunk every time would pass the tests above."""
    path = tmp_path / "sample.txt"
    path.write_bytes(CASES["ascii"])
    assert len(split_file(path, 8, min_chunk_size=1)) == 8
    assert len(split_file(path, 8)) == 1  # less than 1 KiB per chunk: not cut
