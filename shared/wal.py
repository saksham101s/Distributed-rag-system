"""Append-only write-ahead log for a shard's index changes.

Each record is `>II` (payload length, crc32) + a JSON payload carrying a sequence number `seq`. A shard appends (and
by default fsyncs) the record before applying the change, and a snapshot stores the last `seq` it contains, so after
a crash the shard loads the snapshot and replays only newer records. A torn or corrupt tail (crash mid-append) ends
replay there and is truncated.

Rotation: when a snapshot is captured, the live file is renamed to `<path>.<seq>.old` and a new one is started;
once the snapshot is durably written the rotated files are deleted. Replay reads rotated files first, so a crash
anywhere in between loses nothing.
"""
import base64
import glob
import json
import logging
import os
import re
import struct
import threading
import zlib
from typing import Any, Dict, Iterator, List, Optional

import numpy as np

logger = logging.getLogger("WriteAheadLog")

_HEADER = struct.Struct(">II")
_ROTATED = re.compile(r"\.(\d+)\.old$")


def encode_vectors(vecs: np.ndarray) -> str:
    return base64.b64encode(np.ascontiguousarray(vecs, dtype=np.float32).tobytes()).decode("ascii")


def decode_vectors(data: str, dim: int) -> np.ndarray:
    return np.frombuffer(base64.b64decode(data), dtype=np.float32).reshape(-1, dim).copy()


class WriteAheadLog:
    """Durable, ordered log of `{"op": ...}` records. Thread-safe."""

    def __init__(self, path: str, fsync: bool = True):
        self.path = path
        self.fsync = fsync
        self._lock = threading.Lock()
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.last_seq = max((r["seq"] for r in self.replay()), default=0)
        self._file = open(path, "ab")
        self.bytes_written = self._file.tell()

    def _files(self) -> List[str]:
        rotated = sorted(glob.glob(f"{glob.escape(self.path)}.*.old"),
                         key=lambda p: int(_ROTATED.search(p).group(1)) if _ROTATED.search(p) else 0)
        return rotated + ([self.path] if os.path.exists(self.path) else [])

    def append(self, record: Dict[str, Any]) -> int:
        """Writes one record (assigning its seq) and returns the seq. Durable on return when `fsync` is on."""
        with self._lock:
            self.last_seq += 1
            payload = json.dumps({**record, "seq": self.last_seq}, separators=(",", ":")).encode("utf-8")
            self._file.write(_HEADER.pack(len(payload), zlib.crc32(payload)) + payload)
            self._file.flush()
            if self.fsync:
                os.fsync(self._file.fileno())
            self.bytes_written += _HEADER.size + len(payload)
            return self.last_seq

    def replay(self, after_seq: int = 0) -> Iterator[Dict[str, Any]]:
        """Yields records with seq > `after_seq`, oldest first, across rotated files and the live one."""
        for path in self._files():
            yield from (r for r in self._read(path) if r["seq"] > after_seq)

    @staticmethod
    def _read(path: str) -> Iterator[Dict[str, Any]]:
        good = 0
        with open(path, "rb") as f:
            data = f.read()
        while good + _HEADER.size <= len(data):
            length, crc = _HEADER.unpack_from(data, good)
            payload = data[good + _HEADER.size: good + _HEADER.size + length]
            if len(payload) < length or zlib.crc32(payload) != crc:
                break
            try:
                record = json.loads(payload)
            except ValueError:
                break
            yield record
            good += _HEADER.size + length
        if good < len(data):
            logger.warning(f"WAL {path}: dropping {len(data) - good} bytes of torn/corrupt tail")
            with open(path, "r+b") as f:
                f.truncate(good)

    def rotate(self) -> Optional[str]:
        """Starts a new live file; the old one is kept as `<path>.<last_seq>.old` until `purge_rotated()`."""
        with self._lock:
            if self._file.tell() == 0:
                return None
            self._file.close()
            rotated = f"{self.path}.{self.last_seq}.old"
            os.replace(self.path, rotated)
            self._file = open(self.path, "ab")
            self.bytes_written = 0
            return rotated

    def purge_rotated(self, up_to_seq: int):
        """Deletes rotated files whose records are all covered by a durable snapshot at `up_to_seq`."""
        for path in glob.glob(f"{glob.escape(self.path)}.*.old"):
            m = _ROTATED.search(path)
            if m and int(m.group(1)) <= up_to_seq:
                os.remove(path)

    def reset(self):
        """Drops every record (used when the shard discards its state)."""
        with self._lock:
            self._file.close()
            for path in self._files():
                os.remove(path)
            self._file = open(self.path, "ab")
            self.bytes_written = 0

    def close(self):
        with self._lock:
            self._file.close()
