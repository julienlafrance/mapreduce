#!/usr/bin/env python3
"""Build a small corpus in the WET format of CommonCrawl (synthetic text, fixed seed).

The text is English and French, with edge cases of the word rule: a ligature outside the pattern, the signs of
multiplication and division inside it, accented capitals, the Greek final sigma, Cyrillic, Hebrew and Arabic.

Usage: python demo/make_corpus.py [directory] [number of files] [MiB per file]
"""

import json
import os
import random
import sys
from pathlib import Path

VOCABULARY = json.loads(Path(__file__).with_name("vocabulary.json").read_text(encoding="utf-8"))


def page(rng, lang, url_id, out):
    vocab = VOCABULARY[lang]
    weights = [1 / (i + 1) for i in range(len(vocab))]
    lines = []
    for _ in range(rng.randint(5, 40)):
        ws = rng.choices(vocab, weights, k=rng.randint(5, 18))
        if rng.random() < 0.3:  # a tail of rare words, as in a real corpus
            ws.insert(
                rng.randrange(len(ws)), "".join(rng.choices(VOCABULARY["syllables"], k=rng.randint(3, 5)))
            )
        if rng.random() < 0.05:
            ws.append(rng.choice(VOCABULARY["edge_cases"]))
        ws[0] = ws[0].capitalize()
        lines.append(" ".join(ws) + rng.choice(".?!"))
    body = "\n".join(lines).encode()
    if rng.random() < 0.05:
        body += b" abc\xff\xfedef \xc3"  # invalid UTF-8
    out.write(
        (
            "WARC/1.0\r\nWARC-Type: conversion\r\n"
            f"WARC-Target-URI: http://example.org/{lang}/{url_id}\r\n"
            "WARC-Date: 2023-01-01T00:00:00Z\r\n"
            f"WARC-Identified-Content-Language: {lang}\r\n"
            f"Content-Type: text/plain\r\nContent-Length: {len(body)}\r\n\r\n"
        ).encode()
    )
    out.write(body + b"\r\n\r\n")


def main():
    dest = sys.argv[1] if len(sys.argv) > 1 else "demo/corpus"
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 4
    size = float(sys.argv[3]) if len(sys.argv) > 3 else 1.5
    os.makedirs(dest, exist_ok=True)
    for i in range(n):
        rng = random.Random(1000 + i)
        path = os.path.join(dest, f"sample-{i:05d}.warc.wet")
        with open(path, "wb") as f:
            k = 0
            while f.tell() < size * 1024 * 1024:
                page(rng, "eng" if rng.random() < 0.6 else "fra", k, f)
                k += 1
        print(f"{path}: {os.path.getsize(path) / 1024 / 1024:.2f} MiB, {k} pages")


if __name__ == "__main__":
    main()
