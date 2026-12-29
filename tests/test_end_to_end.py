"""Complete run in local mode, compared with an independent count."""

import itertools
import re
import shutil

import pytest

from conftest import Job, check_counts, needs_rust


@pytest.mark.parametrize(
    "args",
    [
        pytest.param([], id="python-1-core"),
        pytest.param(["--cores-per-worker", 4], id="python-4-cores"),
        pytest.param(["--rust"], id="rust-1-core", marks=needs_rust),
        pytest.param(["--rust", "--cores-per-worker", 4], id="rust-4-cores", marks=needs_rust),
    ],
)
def test_job_equals_independent_count(corpus, expected, tmp_path, args):
    job = Job(corpus, tmp_path, *args)
    assert job.code == 0, job.err
    assert job.words() == expected
    assert job.leftovers == []
    assert check_counts(corpus, tmp_path).returncode == 0
    # each part: decreasing frequency, then word order
    assert len(job.parts()) == 4
    for part in job.parts():
        assert part == sorted(part, key=lambda pair: (-pair[1], pair[0]))
    # the reported count (first job) and the sorted files (second job) agree
    summary = job.report("SUMMARY")
    assert f"**Total words:** {expected.total():,}" in summary
    assert f"**Distinct words:** {len(expected):,}" in summary


def test_large_vocabulary_on_several_cores(tmp_path):
    """From 10,000 distinct words per worker, the sort partitions the words in parallel."""
    data = tmp_path / "data"
    data.mkdir()
    letters = "abcdefghijklmnopqrstuvwxyz"
    words = ["".join(w) for w in itertools.islice(itertools.product(letters, repeat=4), 60000)]
    for i in range(4):
        (data / f"{i}.txt").write_text(" ".join(words[i * 5000 :]))
    job = Job(data, tmp_path / "out", "--cores-per-worker", 2)
    assert job.code == 0, job.err
    assert job.words() == {word: min(i // 5000, 3) + 1 for i, word in enumerate(words)}


def test_two_workers_two_files_each(corpus, expected, tmp_path):
    job = Job(corpus, tmp_path, "--files-per-worker", 2, workers=2)
    assert (job.code, job.words()) == (0, expected)


def test_check_detects_a_difference(corpus, tmp_path):
    """Negative control: one more word in the corpus must make the checker fail."""
    data = tmp_path / "data"
    shutil.copytree(corpus, data)
    job = Job(data, tmp_path / "out")
    assert job.code == 0, job.err
    with open(min(data.iterdir()), "ab") as f:
        f.write(b" the")
    result = check_counts(data, tmp_path / "out")
    assert result.returncode == 1
    assert "1 words differ" in result.stdout


def test_fewer_words_than_workers(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    for i, text in enumerate(["one two", "three", "four one", "one"]):
        (data / f"{i}.txt").write_text(text)
    job = Job(data, tmp_path / "out")
    assert job.code == 0, job.err
    assert job.words() == {"one": 3, "two": 1, "three": 1, "four": 1}


def test_old_parts_are_removed(corpus, tmp_path):
    assert Job(corpus, tmp_path).code == 0
    job = Job(corpus, tmp_path, "--files-per-worker", 2, "--stop-after", 2, workers=2)
    assert (job.code, len(job.parts())) == (0, 2)


def test_language_table_is_deterministic(corpus, tmp_path):
    tables = []
    for i, cores in enumerate([1, 1, 3]):
        job = Job(corpus, tmp_path / str(i), "--cores-per-worker", cores)
        assert job.code == 0, job.err
        tables.append(re.findall(r"^\| \d+ \| .*$", job.report("LANGUAGES"), re.M))
    assert len(tables[0]) > 2
    assert tables[0] == tables[1] == tables[2]
