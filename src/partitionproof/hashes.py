"""The hash functions Kafka clients use to choose a partition.

tests/vectors.json holds what the clients' own code answers; see tools/vectors.
"""

from __future__ import annotations

import zlib
from collections.abc import Callable
from typing import NamedTuple

U32 = 0xFFFFFFFF


def murmur2(data: bytes) -> int:
    m, n = 0x5BD1E995, len(data)
    h = 0x9747B28C ^ n
    for i in range(0, n & ~3, 4):
        k = int.from_bytes(data[i : i + 4], "little") * m & U32
        k = (k ^ k >> 24) * m & U32
        h = h * m & U32 ^ k
    if n & 3:
        h = (h ^ int.from_bytes(data[n & ~3 :], "little")) * m & U32
    h = (h ^ h >> 13) * m & U32
    return h ^ h >> 15


def fnv1a(data: bytes) -> int:
    h = 0x811C9DC5
    for byte in data:
        h = (h ^ byte) * 0x01000193 & U32
    return h


def kafkajs_legacy(data: bytes) -> int:
    """murmur2 as kafkajs 1.x computed it: in 64-bit floats, which round the products.

    Its loop also runs once more for a tail of 1 to 3 bytes. Both are bugs that decide placement.
    """
    m, n = float(0x5BD1E995), len(data)
    h = 0x9747B28C ^ n
    padded = data + b"\0" * (-n % 4)
    for i in range(0, len(padded), 4):
        k = _signed(int.from_bytes(padded[i : i + 4], "little")) * m
        k = _signed(int(k) ^ (int(k) & U32) >> 24) * m
        h = _signed(int(_signed(h) * m) ^ int(k))
    tail = data[n & ~3 :]
    product: float = _signed(h ^ int.from_bytes(tail, "little"))
    if tail:
        product *= m
    product = _signed(int(product) ^ (int(product) & U32) >> 13) * m
    return (int(product) ^ (int(product) & U32) >> 15) & U32


def _signed(value: int) -> int:
    """JavaScript's ToInt32."""
    value &= U32
    return value - (1 << 32) if value >> 31 else value


def _unsigned(h: int) -> int:
    return h


def _mask(h: int) -> int:
    return h & 0x7FFFFFFF


def _abs(h: int) -> int:
    return h if h < 1 << 31 else (1 << 32) - h


class Partitioner(NamedTuple):
    name: str
    hash: Callable[[bytes], int]
    positive: Callable[[int], int]  # how a client makes the 32-bit hash non-negative
    clients: str  # empty: the formula is tried, but no client is known to ship it

    def number(self, key: bytes) -> int:
        """The partition is this number modulo the partition count."""
        return self.positive(self.hash(key))


PARTITIONERS = [
    Partitioner(
        "murmur2",
        murmur2,
        _mask,
        "default of the Java client, kafkajs 2 and franz-go",
    ),
    Partitioner(
        "crc32",
        zlib.crc32,
        _unsigned,
        "default of librdkafka: confluent-kafka for Python, .NET and Go",
    ),
    Partitioner("fnv1a", fnv1a, _abs, "default of Sarama; kafka-go's Hash; librdkafka's fnv1a_random"),
    Partitioner(
        "kafkajs-legacy", kafkajs_legacy, _mask, "default of kafkajs 1; LegacyPartitioner in kafkajs 2"
    ),
    Partitioner("fnv1a-mask", fnv1a, _mask, "Sarama's NewReferenceHashPartitioner; kafka-go's ReferenceHash"),
    Partitioner(
        "fnv1a-unsigned", fnv1a, _unsigned, "franz-go's SaramaHasher with FNV-1a, on 64-bit machines"
    ),
    Partitioner("crc32-abs", zlib.crc32, _abs, "Sarama's NewCustomHashPartitioner with crc32.NewIEEE"),
    Partitioner("crc32-mask", zlib.crc32, _mask, ""),
    Partitioner("murmur2-unsigned", murmur2, _unsigned, ""),
    Partitioner("murmur2-abs", murmur2, _abs, ""),
]
