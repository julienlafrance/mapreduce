"""Exchange between workers: everything arrives, or the exchange fails."""

import socket

import pytest

from conftest import free_base_port
from mapreduce import exchange
from mapreduce.exchange import HEADER, PORT_OFFSET, Exchange


@pytest.fixture
def addresses():
    base = free_base_port()
    return [("127.0.0.1", base + i) for i in range(3)]


def test_each_worker_receives_its_share(addresses):
    workers = [Exchange(i, addresses, "127.0.0.1") for i in range(3)]
    for sender, worker in enumerate(workers):
        # worker 2 only sends empty lists: they must arrive too
        worker.send([[(f"{sender}to{to}", sender + 1)] if sender != 2 else [] for to in range(3)])
    for receiver, worker in enumerate(workers):
        pairs = sorted(tuple(pair) for received in worker.finish() for pair in received)
        assert pairs == [(f"0to{receiver}", 1), (f"1to{receiver}", 2)]


def test_silent_worker_is_an_error(addresses, monkeypatch):
    monkeypatch.setattr(exchange, "ACCEPT_TIMEOUT", 0.3)
    first, second = (Exchange(i, addresses, "127.0.0.1") for i in range(2))
    second._send_to(0, [["word", 1]])
    with pytest.raises(ConnectionError, match=r"nothing received from workers \[2\]"):
        first.finish()


def test_truncated_message_is_an_error(addresses, monkeypatch):
    monkeypatch.setattr(exchange, "ACCEPT_TIMEOUT", 0.3)
    worker = Exchange(0, addresses, "127.0.0.1")
    with socket.create_connection(("127.0.0.1", addresses[0][1] + PORT_OFFSET)) as connection:
        connection.sendall(HEADER.pack(1, 100) + b"too short!")
    with pytest.raises(ConnectionError, match="worker 1: message cut at 10 of 100 bytes"):
        worker.finish()
