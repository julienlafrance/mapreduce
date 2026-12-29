"""Destination of a word: a single worker, the same in Python and in Rust."""

import pytest

from conftest import needs_rust
from mapreduce.wordcount import count_with_python, count_with_rust, worker_of


def test_known_workers():
    """Reference values: xxh64 with seed 0, modulo the number of workers."""
    assert [worker_of(word, 1000) for word in ("", "a", "abc")] == [
        0xEF46DB3751D8E999 % 1000,
        0xD24EC4F1A98C6E5B % 1000,
        0x44BC2CF5AD770999 % 1000,
    ]


def test_each_word_goes_to_one_worker(corpus):
    paths = [str(path) for path in sorted(corpus.iterdir())]
    partitions, _times = count_with_python(paths, num_workers=4, cores=2)
    words = [word for partition in partitions for word in partition]
    assert all(partitions)
    assert len(words) == len(set(words))


@needs_rust
@pytest.mark.parametrize("cores", [1, 3])
def test_rust_gives_the_same_partitions(corpus, cores):
    paths = [str(path) for path in sorted(corpus.iterdir())]
    assert count_with_rust(paths, 4, cores)[0] == count_with_python(paths, 4, cores)[0]
