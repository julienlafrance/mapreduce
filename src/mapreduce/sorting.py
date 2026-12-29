"""
Distributed sort by frequency: which worker gets which words, so that all have as much work.

In a text, a few words are very frequent and a large share occurs only once. Splitting by frequency alone
would send all the words that occur once to the same worker. Instead, the first workers share the repeated
words, by range of frequency, and the last ones share the words that occur once, by alphabetical prefix. The
parts joined in order are the complete sorted list.
"""

import itertools
from bisect import bisect_left
from collections import Counter
from dataclasses import dataclass, field

import polars as pl

from mapreduce.pools import process_pool

PREFIX_LENGTH = 2
OVERFLOW = 1.10  # a worker may exceed its ideal share by 10%
NEARLY_EMPTY = 0.01  # below 1% of its share, a worker keeps filling up
PARALLEL_THRESHOLD = 10_000  # below, starting processes costs more than partitioning


@dataclass
class SortPlan:
    """Boundaries between workers."""

    frequency_workers: int = 0  # how many workers share the repeated words
    frequency_bounds: list = field(default_factory=list)  # decreasing: lowest frequency of each
    prefix_bounds: list = field(default_factory=list)  # increasing: last prefix of each


def histograms(counts: dict) -> tuple:
    """Number of distinct words per frequency, and per prefix."""
    frequencies = Counter(counts.values())
    prefixes = Counter(word[:PREFIX_LENGTH] for word in counts if word[0].isalpha())
    return frequencies, prefixes


def make_plan(frequencies: dict, prefixes: dict, num_workers: int) -> SortPlan:
    """Fill the workers one by one up to an equal number of distinct words."""
    share = sum(frequencies.values()) / num_workers
    plan = SortPlan()
    load = 0
    for frequency in sorted((f for f in frequencies if f > 1), reverse=True):
        words = frequencies[frequency]
        if load + words > share * OVERFLOW and load > share * NEARLY_EMPTY:
            plan.frequency_bounds.append(frequency + 1)
            load = 0
        load += words
    if load:
        plan.frequency_workers = len(plan.frequency_bounds) + 1

    prefix_workers = num_workers - plan.frequency_workers
    if prefix_workers > 1:
        share = sum(prefixes.values()) / prefix_workers
        total = 0
        for prefix in sorted(prefixes):
            total += prefixes[prefix]
            if total >= (len(plan.prefix_bounds) + 1) * share:
                plan.prefix_bounds.append(prefix)
            if len(plan.prefix_bounds) == prefix_workers - 1:
                break
    return plan


def partition(pairs: list, plan: SortPlan, num_workers: int) -> list:
    """Put each (word, count) pair in the list of the worker that will sort it."""
    parts = [[] for _ in range(num_workers)]
    bounds = [-bound for bound in plan.frequency_bounds]
    for word, count in pairs:
        if count > 1:
            target = bisect_left(bounds, -count)
        else:
            target = plan.frequency_workers + bisect_left(plan.prefix_bounds, word[:PREFIX_LENGTH])
        parts[min(target, num_workers - 1)].append((word, count))
    return parts


def partition_on_cores(pairs: list, plan: SortPlan, num_workers: int, cores: int) -> list:
    """Same as partition(), in parallel when there are enough words."""
    if cores == 1 or len(pairs) < PARALLEL_THRESHOLD:
        return partition(pairs, plan, num_workers)
    size = -(-len(pairs) // cores)
    chunks = [pairs[i : i + size] for i in range(0, len(pairs), size)]
    with process_pool(cores) as pool:
        results = list(pool.map(partition, chunks, itertools.repeat(plan), itertools.repeat(num_workers)))
    return [list(itertools.chain.from_iterable(parts)) for parts in zip(*results, strict=True)]


def sort_pairs(pairs: list) -> list:
    """Decreasing frequency, then word order."""
    # explicit types and orientation: polars would read two rows or fewer as columns
    table = pl.DataFrame(pairs, schema={"word": pl.String, "count": pl.Int64}, orient="row")
    return table.sort(["count", "word"], descending=[True, False]).rows()
