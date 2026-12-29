"""Distributed sort: no word lost, balanced parts, and a sorted list once joined."""

import random

import pytest

from mapreduce.sorting import (
    PARALLEL_THRESHOLD,
    SortPlan,
    histograms,
    make_plan,
    partition,
    partition_on_cores,
    sort_pairs,
)


def zipf_words(size: int, seed: int = 7) -> dict:
    """Vocabulary distributed as in a text: few frequent words, many that occur once."""
    rng = random.Random(seed)
    letters = "abcdefghijklmnopqrstuvwxyzñáωж×"
    words = sorted({"".join(rng.choices(letters, k=rng.randint(1, 9))) for _ in range(size)})
    rng.shuffle(words)
    return {word: max(1, size // (5 * rank)) for rank, word in enumerate(words, 1)}


def test_histograms():
    frequencies, prefixes = histograms({"th": 3, "the": 1, "a": 1, "×": 1})
    assert frequencies == {3: 1, 1: 3}
    assert prefixes == {"th": 2, "a": 1}


def test_partition_by_frequency_then_prefix():
    pairs = [("the", 90), ("cat", 12), ("zoo", 2), ("abc", 1), ("mop", 1), ("zip", 1)]
    plan = SortPlan(frequency_workers=2, frequency_bounds=[50], prefix_bounds=["mo"])
    assert partition(pairs, plan, 4) == [
        [("the", 90)],
        [("cat", 12), ("zoo", 2)],
        [("abc", 1), ("mop", 1)],
        [("zip", 1)],
    ]


@pytest.mark.parametrize("num_workers", [1, 2, 3, 4, 7, 16])
@pytest.mark.parametrize(
    "counts",
    [
        pytest.param(zipf_words(3000), id="zipf"),
        pytest.param(dict.fromkeys(zipf_words(500), 1), id="all-words-once"),
        pytest.param(dict.fromkeys(zipf_words(500), 8), id="single-frequency"),
        pytest.param({word: i + 2 for i, word in enumerate(zipf_words(500))}, id="no-word-once"),
        pytest.param({"single": 1}, id="one-word"),
        pytest.param({}, id="empty"),
    ],
)
def test_parts_joined_in_order_are_the_sorted_list(counts, num_workers):
    parts = partition(list(counts.items()), make_plan(*histograms(counts), num_workers), num_workers)
    joined = [pair for part in parts for pair in sort_pairs(part)]
    assert joined == sorted(counts.items(), key=lambda pair: (-pair[1], pair[0]))


@pytest.mark.parametrize("size", [0, 1, 2, 3])
def test_very_short_lists_are_sorted(size):
    """Received pairs are lists, and polars could take two of them for columns."""
    pairs = [["b", 1], ["a", 1], ["c", 5]][:size]
    assert sort_pairs(pairs) == sorted(map(tuple, pairs), key=lambda pair: (-pair[1], pair[0]))


def test_plan_values():
    """12 words on 3 workers, so 4 each: 2 frequent words then 3 that occur 5 times, then 7 that occur once."""
    plan = make_plan({90: 1, 40: 1, 5: 3, 1: 7}, {"aa": 4, "bb": 4, "cc": 4}, 3)
    assert plan == SortPlan(frequency_workers=2, frequency_bounds=[6], prefix_bounds=[])
    plan = make_plan({9: 1, 1: 11}, {"aa": 4, "bb": 4, "cc": 4}, 4)
    assert plan == SortPlan(frequency_workers=1, frequency_bounds=[], prefix_bounds=["aa", "bb"])


def test_work_is_balanced():
    counts = zipf_words(20000)
    parts = partition(list(counts.items()), make_plan(*histograms(counts), 4), 4)
    share = len(counts) / 4
    assert max(map(len, parts)) < 1.25 * share


def test_parallel_partition_gives_the_same_parts():
    pairs = list(zipf_words(15000).items())
    assert len(pairs) > PARALLEL_THRESHOLD
    plan = make_plan(*histograms(dict(pairs)), 4)
    assert partition_on_cores(pairs, plan, 4, cores=3) == partition(pairs, plan, 4)
    assert sum(map(len, partition(pairs, plan, 4))) == len(pairs)
