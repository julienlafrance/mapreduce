"""Languages: same result whatever the order of the words and the number of cores."""

import pytest

from mapreduce.languages import UNKNOWN, count_languages_on_cores, detect, most_frequent


def test_ties_are_broken_by_word():
    counts = dict.fromkeys(["b", "d", "a", "c", *"efghijklmnopqrst"], 5) | {"z": 9}
    assert most_frequent(counts) == [("z", 9), ("t", 5)]  # 10% of 21 words
    assert most_frequent(dict(reversed(counts.items()))) == [("z", 9), ("t", 5)]


def test_known_words():
    assert detect("москва") == "ru"
    assert detect("שלום") == "he"
    assert detect("le") == UNKNOWN  # too short


@pytest.mark.parametrize("cores", [1, 3])
def test_every_analysed_occurrence_is_counted(cores):
    counts = {"москва": 7, "שלום": 5, "le": 3} | {
        f"word{letter}": 1 for letter in "abcdefghijklmnopqrstuvwxyz"
    }
    assert count_languages_on_cores(counts, cores) == {"ru": 7, "he": 5}  # the first 2 words out of 29
