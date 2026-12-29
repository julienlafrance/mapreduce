#!/usr/bin/env python3
"""Compare the output of the MapReduce with an independent count (the project is not imported).

Usage: python demo/check_counts.py <corpus directory> <directory of the sorted parts>
"""

import glob
import re
import sys
from collections import Counter

# Same rule as wordcount.py: UTF-8 text (invalid bytes replaced), in lower case, then the longest runs of
# Latin, Greek, Cyrillic, Hebrew and Arabic letters.
WORD = re.compile(r"[a-zA-Z\u00C0-\u00FF\u0370-\u03FF\u0400-\u04FF\u0590-\u05FF\u0600-\u06FF]+")

expected = Counter()
files = sorted(glob.glob(sys.argv[1] + "/*"))
for path in files:
    with open(path, "rb") as f:
        expected.update(WORD.findall(f.read().decode("utf-8", "replace").lower()))

got, lines = Counter(), 0
parts = sorted(glob.glob(sys.argv[2] + "/sorted_part_*.txt"))
for path in parts:
    previous = None
    with open(path, encoding="utf-8") as f:
        for line in f:
            word, count = line.rstrip("\n").rsplit(":", 1)
            key = (-int(count), word)
            if previous is not None and key < previous:
                sys.exit(f"FAILED: {path} is not sorted ({word})")
            previous = key
            got[word] += int(count)
            lines += 1

print(f"Corpus:    {len(files)} files, {sum(expected.values())} words, {len(expected)} distinct")
print(f"MapReduce: {len(parts)} parts, {sum(got.values())} words, {len(got)} distinct, {lines} lines")
diff = [(w, expected[w], got[w]) for w in expected.keys() | got.keys() if expected[w] != got[w]]
if diff or lines != len(got):
    print(f"FAILED: {len(diff)} words differ, {lines - len(got)} duplicate lines")
    for w, e, g in sorted(diff, key=lambda d: -abs(d[1] - d[2]))[:10]:
        print(f"  {w!r}: expected {e}, got {g}")
    sys.exit(1)
print("IDENTICAL: every word has exactly the same count")
