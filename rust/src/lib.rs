//! Counting phase in Rust: same words and same destinations as wordcount.py, with threads.

use std::collections::HashMap;
use std::fs::File;

use memmap2::Mmap;
use once_cell::sync::Lazy;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use rayon::prelude::*;
use regex::Regex;
use xxhash_rust::xxh64::xxh64;

// Latin, Greek, Cyrillic, Hebrew and Arabic letters. Same pattern in wordcount.py.
static WORD_PATTERN: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"[a-zA-Z\u00C0-\u00FF\u0370-\u03FF\u0400-\u04FF\u0590-\u05FF\u0600-\u06FF]+").unwrap()
});

#[inline]
fn hash_word(word: &str) -> usize {
    xxh64(word.as_bytes(), 0) as usize
}

/// Cuts a text into at most n chunks without splitting a word.
fn safe_split(text: &str, n: usize) -> Vec<&str> {
    if text.is_empty() || n == 0 {
        return vec![text];
    }

    let chunk_size = text.len() / n;
    let mut chunks = Vec::with_capacity(n);
    let mut start = 0;

    for i in 0..n {
        let mut end = if i == n - 1 {
            text.len()
        } else {
            ((i + 1) * chunk_size).min(text.len())
        };

        // Move to a valid UTF-8 boundary.
        while end < text.len() && !text.is_char_boundary(end) {
            end += 1;
        }

        // Then to the next ASCII blank, as split_file() does in Python. Testing is_alphabetic() would not
        // be enough: the multiplication sign, Arabic digits and Arabic marks belong to WORD_PATTERN without
        // being alphabetic.
        let blank = text[end..].find([' ', '\t', '\r', '\n']);
        end = blank.map_or(text.len(), |offset| end + offset);

        if start < end {
            chunks.push(&text[start..end]);
        }
        start = end;
    }

    chunks
}

/// Counts the words of a lower-case chunk, grouped by destination worker.
fn process_chunk(text: &str, num_workers: usize) -> Vec<HashMap<String, u32>> {
    let mut partitions = vec![HashMap::new(); num_workers];

    for mat in WORD_PATTERN.find_iter(text) {
        let word = mat.as_str().to_string();
        let target = hash_word(&word) % num_workers;
        *partitions[target].entry(word).or_insert(0) += 1;
    }

    partitions
}

fn merge_partitions(
    mut acc: Vec<HashMap<String, u32>>,
    other: Vec<HashMap<String, u32>>,
) -> Vec<HashMap<String, u32>> {
    for (i, map) in other.into_iter().enumerate() {
        for (word, count) in map {
            *acc[i].entry(word).or_insert(0) += count;
        }
    }
    acc
}

/// Counts the words of several files; returns one {word: count} dictionary per worker, in msgpack.
#[pyfunction]
fn map_and_combine_many_msgpack(
    py: Python,
    file_paths: Vec<String>,
    num_workers: usize,
    num_threads: usize,
) -> PyResult<Py<PyBytes>> {

    if file_paths.is_empty() {
        let empty: Vec<HashMap<String, u32>> = vec![HashMap::new(); num_workers];
        let bytes = rmp_serde::to_vec(&empty).expect("msgpack serialize empty");
        return Ok(PyBytes::new(py, &bytes).into());
    }

    // An unreadable file is an error: skipping it would give an incomplete count.
    let final_partitions = py.allow_threads(|| -> std::io::Result<_> {
        let mut global = vec![HashMap::new(); num_workers];

        for path in &file_paths {
            let file = File::open(path)?;
            let mmap = unsafe { Mmap::map(&file) }?;
            let content = String::from_utf8_lossy(&mmap[..]);
            let text = content.to_lowercase();

            let chunks = safe_split(&text, num_threads);

            let file_result: Vec<HashMap<String, u32>> = chunks
                .par_iter()
                .map(|chunk| process_chunk(chunk, num_workers))
                .reduce(
                    || vec![HashMap::new(); num_workers],
                    merge_partitions,
                );

            global = merge_partitions(global, file_result);
        }

        Ok(global)
    })?;

    // One object to hand back to Python instead of one per word.
    let bytes = rmp_serde::to_vec(&final_partitions).expect("msgpack serialize");
    Ok(PyBytes::new(py, &bytes).into())
}

#[pymodule]
fn mapreduce_rust(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(map_and_combine_many_msgpack, m)?)?;
    Ok(())
}
