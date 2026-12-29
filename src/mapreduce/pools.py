"""Compute processes of a worker."""

import multiprocessing
from concurrent.futures import ProcessPoolExecutor


def process_pool(cores: int) -> ProcessPoolExecutor:
    """
    One process per core, created by a dedicated server instead of a fork of the worker.

    A worker has several threads and its own signal handlers. A forked child inherits locks and handlers in
    an arbitrary state, and can hang.
    """
    return ProcessPoolExecutor(max_workers=cores, mp_context=multiprocessing.get_context("forkserver"))
