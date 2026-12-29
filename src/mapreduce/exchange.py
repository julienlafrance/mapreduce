"""
Direct exchange between workers (shuffle): each one sends every other its share.

One TCP connection per pair of workers and one message: sender, length, then the (word, count) pairs in
msgpack, compressed with zstd. The receiver waits for exactly one message from each peer. A missing or
truncated message is an error, never an incomplete result.
"""

import socket
import struct
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import msgpack
import zstandard

HEADER = struct.Struct("!QQ")  # sender, message length in bytes
PORT_OFFSET = 1000  # exchange port = command port + 1000
ACCEPT_TIMEOUT = 30
TRANSFER_TIMEOUT = 300
ZSTD_LEVEL = 3
MAX_THREADS = 64


class Exchange:
    """One exchange. Create it on every worker, then send() on every worker, then finish()."""

    def __init__(self, worker_id: int, addresses: list, bind_host: str):
        self.worker_id = worker_id
        self.addresses = addresses
        self.peers = [i for i in range(len(addresses)) if i != worker_id]
        self.received = {}
        self.errors = []
        self.stats = dict.fromkeys(
            ("bytes_sent", "bytes_received", "serialize_time", "compress_time", "network_time"), 0
        )
        self._lock = threading.Lock()
        port = addresses[worker_id][1] + PORT_OFFSET
        self._server = socket.create_server((bind_host, port), backlog=max(32, len(addresses)))
        self._listener = threading.Thread(target=self._listen, daemon=True)
        self._listener.start()

    def send(self, partitions: list):
        """Send partitions[i] to worker i; our own share stays here."""
        with self._lock:
            self.received[self.worker_id] = partitions[self.worker_id]
        with ThreadPoolExecutor(self._threads()) as pool:
            jobs = [pool.submit(self._send_to, peer, partitions[peer]) for peer in self.peers]
        for job in jobs:
            job.result()

    def finish(self) -> list:
        """Wait for every message and return the lists of pairs received, ours included."""
        self._listener.join()
        missing = sorted(set(self.peers) - self.received.keys())
        if missing:
            self.errors.append(f"nothing received from workers {missing}")
        if self.errors:
            raise ConnectionError("; ".join(self.errors))
        return list(self.received.values())

    def _threads(self) -> int:
        return max(1, min(len(self.peers), MAX_THREADS))

    def _send_to(self, peer: int, pairs: list):
        started = time.perf_counter()
        packed = msgpack.packb(pairs)
        serialized = time.perf_counter()
        message = zstandard.ZstdCompressor(level=ZSTD_LEVEL).compress(packed)
        compressed = time.perf_counter()
        host, port = self.addresses[peer]
        with socket.create_connection((host, port + PORT_OFFSET), timeout=TRANSFER_TIMEOUT) as connection:
            connection.sendall(HEADER.pack(self.worker_id, len(message)) + message)
        with self._lock:
            self.stats["bytes_sent"] += len(message)
            for name, duration in (
                ("serialize_time", serialized - started),
                ("compress_time", compressed - serialized),
                ("network_time", time.perf_counter() - compressed),
            ):
                self.stats[name] = max(self.stats[name], duration)  # parallel sends: keep the longest

    def _listen(self):
        with self._server, ThreadPoolExecutor(self._threads()) as pool:
            self._server.settimeout(ACCEPT_TIMEOUT)
            try:
                for _ in self.peers:
                    connection, _address = self._server.accept()
                    pool.submit(self._receive, connection)
            except OSError as e:
                self.errors.append(f"waiting for a connection: {e or type(e).__name__}")

    def _receive(self, connection: socket.socket):
        sender = "unknown"
        try:
            connection.settimeout(TRANSFER_TIMEOUT)
            with connection, connection.makefile("rb") as stream:
                sender, length = HEADER.unpack(stream.read(HEADER.size))
                message = stream.read(length)
            if len(message) != length:
                raise ConnectionError(f"message cut at {len(message)} of {length} bytes")
            pairs = msgpack.unpackb(zstandard.ZstdDecompressor().decompress(message), raw=False)
            with self._lock:
                self.received[sender] = pairs
                self.stats["bytes_received"] += length
        except Exception as e:  # reported by finish(), on the main thread
            self.errors.append(f"receiving from worker {sender}: {e or type(e).__name__}")
