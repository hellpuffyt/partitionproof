"""Reads the export format: `partition timestamp key-length key`, one record after another.

The length comes first, so a key may hold any bytes, newlines included. A length of -1 is a null key.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from typing import BinaryIO

HEADER = re.compile(rb"(\d{1,10}) (-?\d{1,19}) (-1|\d{1,9}) ")
MAX_KEY = 100_000_000


class BadInput(Exception):
    """The question cannot be answered from this input. The message is safe to print."""


def read(stream: BinaryIO) -> Iterator[tuple[int, int, bytes | None]]:
    """Yields (partition, timestamp in ms or -1, key or None)."""
    number = 0
    while line := stream.readline(4096):
        number += 1
        header = HEADER.match(line)
        if not header:
            raise BadInput(f"record {number} is not `partition timestamp key-length key`. See docs/export.md")
        length = int(header[3])
        if length > MAX_KEY:
            raise BadInput(f"record {number} says its key is longer than {MAX_KEY} bytes")
        rest = line[header.end() :]
        size = max(length, 0)
        if len(rest) <= size:
            rest += stream.read(size + 1 - len(rest))
        if len(rest) != size + 1 or rest[-1:] != b"\n":
            raise BadInput(f"record {number}: the key does not have the length given, or the file is cut off")
        yield int(header[1]), int(header[2]), None if length < 0 else rest[:-1]
