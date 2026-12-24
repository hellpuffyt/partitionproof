"""Asks the clients' own code where it puts each key, and writes the answers to tests/vectors.json.

Usage: python generate.py WORKDIR
WORKDIR holds: v/ (a venv with confluent-kafka), js/node_modules/kafkajs, kafka-clients.jar, slf4j.jar
and go/vec (main.go, built). README.md in this folder lists the commands that prepare it.
"""

import ctypes
import json
import random
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).parent
work = Path(sys.argv[1]).resolve()
COUNTS = [2, 6, 7, 16, 50, 1000]

rnd = random.Random(20261224)
keys = [
    b"",
    b"0",
    b"21",
    b"foobar",
    b"kafka",
    b"hejsan",
    b"SheetJS",
    b"\x00",
    b"\xff" * 7,
    b"a\nb\tc",
    b"\x1b[31m",
]
keys += [s.encode() for s in ("काठमाडौँ", "naïve", "鍵-42", "🔑")]
keys += [i.to_bytes(4, "big") for i in (0, 1, 42, 2**31)] + [i.to_bytes(8, "big") for i in (1, 42, 2**63)]
keys += [b"order-%d" % i for i in range(30)]
keys += [rnd.randbytes(n) for n in range(1, 65)] + [rnd.randbytes(n) for n in (255, 1000, 1001, 1002, 1003)]

keyfile = work / "keys.hex"
keyfile.write_text("".join(k.hex() + "\n" for k in keys))
counts = ",".join(map(str, COUNTS))


def run(*cmd, cwd=None):
    out = subprocess.run([str(c) for c in cmd], cwd=cwd, check=True, capture_output=True, text=True).stdout
    rows = [[int(x) for x in line.split(",")] for line in out.splitlines()]
    assert [len(r) for r in rows] == [len(keys)] * len(COUNTS)
    return rows


dylib = next(
    p
    for p in work.glob("v/lib/python*/site-packages/confluent_kafka*/**/librdkafka*")
    if p.suffix != ".py" and p.suffix != ".pyc"
)
rdkafka = ctypes.CDLL(str(dylib))
rdkafka.rd_kafka_version_str.restype = ctypes.c_char_p
rdver = rdkafka.rd_kafka_version_str().decode()


def librdkafka(name):
    f = getattr(rdkafka, "rd_kafka_msg_partitioner_" + name)
    f.restype = ctypes.c_int32
    f.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.c_int32,
        ctypes.c_void_p,
        ctypes.c_void_p,
    ]
    return [[f(None, k, len(k), n, None, None) for k in keys] for n in COUNTS]


gomod = (work / "go/go.mod").read_text()


def go(module, name):
    return re.search(re.escape(module) + r" v(\S+)", gomod)[1], run(work / "go/vec", keyfile, counts, name)


def js(name):
    return run("node", HERE / "vectors.js", keyfile, counts, name)


jsver = json.loads((work / "js/node_modules/kafkajs/package.json").read_text())["version"]
java = run(
    sys.argv[2] if len(sys.argv) > 2 else "java",
    "-cp",
    f"{work}/kafka-clients.jar:{work}/slf4j.jar",
    HERE / "Vectors.java",
    keyfile,
    counts,
)
answers = [
    ("murmur2", "Apache Kafka kafka-clients 4.1.0, BuiltInPartitioner.partitionForKey", java),
    ("murmur2", f"librdkafka {rdver}, murmur2", librdkafka("murmur2")),
    ("crc32", f"librdkafka {rdver}, consistent", librdkafka("consistent")),
    ("fnv1a", f"librdkafka {rdver}, fnv1a", librdkafka("fnv1a")),
    ("murmur2", f"kafkajs {jsver}, DefaultPartitioner", js("DefaultPartitioner")),
    ("kafkajs-legacy", f"kafkajs {jsver}, LegacyPartitioner", js("LegacyPartitioner")),
]
for expected, module, name, label in [
    ("fnv1a", "github.com/IBM/sarama", "sarama-hash", "NewHashPartitioner"),
    ("fnv1a-mask", "github.com/IBM/sarama", "sarama-reference", "NewReferenceHashPartitioner"),
    ("crc32", "github.com/IBM/sarama", "sarama-crc", "NewConsistentCRCHashPartitioner"),
    ("crc32-abs", "github.com/IBM/sarama", "sarama-customcrc", "NewCustomHashPartitioner(crc32.NewIEEE)"),
    ("murmur2", "github.com/IBM/sarama", "sarama-murmur2", "NewMurmur2Partitioner"),
    ("fnv1a", "github.com/segmentio/kafka-go", "kafkago-hash", "Hash"),
    ("fnv1a-mask", "github.com/segmentio/kafka-go", "kafkago-ref", "ReferenceHash"),
    ("crc32", "github.com/segmentio/kafka-go", "kafkago-crc32", "CRC32Balancer"),
    ("murmur2", "github.com/segmentio/kafka-go", "kafkago-murmur2", "Murmur2Balancer"),
    ("murmur2", "github.com/twmb/franz-go", "franz-default", "StickyKeyPartitioner(nil)"),
    ("fnv1a-unsigned", "github.com/twmb/franz-go", "franz-sarama", "SaramaHasher(fnv32a), 64-bit"),
    ("fnv1a", "github.com/twmb/franz-go", "franz-compat", "SaramaCompatHasher(fnv32a)"),
]:
    version, rows = go(module, name)
    answers.append((expected, f"{module.split('/')[-1]} {version}, {label}", rows))

lines = [
    '{"counts": ' + json.dumps(COUNTS) + ",",
    '"keys_hex": ' + json.dumps([k.hex() for k in keys]) + ",",
    '"clients": [',
    ",\n".join(
        json.dumps({"name": n, "client": c, "partitions": r}, separators=(",", ":")) for n, c, r in answers
    ),
    "]}",
]
(HERE.parent.parent / "tests/vectors.json").write_text("\n".join(lines) + "\n")
print(len(keys), "keys,", len(COUNTS), "counts,", len(answers), "clients")
