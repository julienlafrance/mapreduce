"""Language of the most frequent words, guessed word by word: a rough hint, one word says little."""

import heapq
from collections import Counter

from mapreduce.pools import process_pool

SHARE_ANALYSED = 0.10
MIN_LENGTH = 3
UNKNOWN = "unknown"


def detect(word: str) -> str:
    """Language code given by fast-langdetect, or "unknown" for a word that is too short."""
    from fast_langdetect import detect as fast_detect  # loaded here: only this job needs the model

    if len(word) < MIN_LENGTH:
        return UNKNOWN
    results = fast_detect(text=word, model="lite", k=1)
    return results[0]["lang"] if results else UNKNOWN


def count_languages(pairs: list) -> Counter:
    """Occurrences per language."""
    totals = Counter()
    for word, count in pairs:
        totals[detect(word)] += count
    return totals


def most_frequent(counts: dict) -> list:
    """The 10% most frequent words; ties are broken by the word itself."""
    size = max(1, int(len(counts) * SHARE_ANALYSED))
    return heapq.nlargest(size, counts.items(), key=lambda pair: (pair[1], pair[0]))


def count_languages_on_cores(counts: dict, cores: int) -> Counter:
    """Languages of the most frequent words of one worker."""
    pairs = most_frequent(counts)
    size = max(1, -(-len(pairs) // cores))
    chunks = [pairs[i : i + size] for i in range(0, len(pairs), size)]
    with process_pool(cores) as pool:
        return sum(pool.map(count_languages, chunks), Counter())
