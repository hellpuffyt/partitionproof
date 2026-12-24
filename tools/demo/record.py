"""Writes topics with real Kafka clients and exports them to examples/.

The broker is the mock cluster inside librdkafka. It runs in this process, on 127.0.0.1 and a free port, and
no other Kafka is contacted. The clients choose every partition themselves. The timestamps are made up, so
that the example covers some weeks.

Usage: python record.py WORKDIR [JAVA]     (see tools/vectors/README.md for WORKDIR)
"""

import ctypes
import json
import os
import random
import subprocess
import sys
from pathlib import Path

from confluent_kafka import Producer

HERE = Path(__file__).parent
ROOT = HERE.parent.parent
work = Path(sys.argv[1]).resolve()
java = sys.argv[2] if len(sys.argv) > 2 else "java"
DAY = 86_400_000
START = 1_796_083_200_000  # 2026-12-01 00:00 UTC

dylib = next(
    p for p in work.glob("v/lib/python*/site-packages/confluent_kafka*/**/librdkafka*") if ".py" not in p.name
)
lib = ctypes.CDLL(str(dylib))
for name, result, arguments in [
    ("rd_kafka_new", ctypes.c_void_p, [ctypes.c_int, ctypes.c_void_p, ctypes.c_char_p, ctypes.c_size_t]),
    ("rd_kafka_mock_cluster_new", ctypes.c_void_p, [ctypes.c_void_p, ctypes.c_int]),
    ("rd_kafka_mock_cluster_bootstraps", ctypes.c_char_p, [ctypes.c_void_p]),
    (
        "rd_kafka_mock_topic_create",
        ctypes.c_int,
        [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int, ctypes.c_int],
    ),
]:
    getattr(lib, name).restype, getattr(lib, name).argtypes = result, arguments
cluster = lib.rd_kafka_mock_cluster_new(lib.rd_kafka_new(0, None, ctypes.create_string_buffer(512), 512), 1)
server = lib.rd_kafka_mock_cluster_bootstraps(cluster).decode()
assert server.startswith("127.0.0.1:")

rnd = random.Random(7)


def topic(name, partitions):
    assert lib.rd_kafka_mock_topic_create(cluster, name.encode(), partitions, 1) == 0


def records(keys, count, first_day, days):
    at = sorted(START + first_day * DAY + rnd.randrange(days * DAY) for _ in range(count))
    return [(t, rnd.choice(keys)) for t in at]


def lines(rows):
    return "".join(f"{t} {k}\n" for t, k in rows)


def with_java(name, rows):
    # 2.3.1, because newer Java clients start with an ApiVersions request that this mock answers wrongly.
    jars = f"{work}/kafka-clients-2.3.1.jar:{work}/slf4j.jar"
    command = [java, "-cp", jars, HERE / "Produce.java", server, name]
    subprocess.run(command, input=lines(rows), text=True, check=True, timeout=90)


def with_kafkajs(name, rows, partitioner):
    env = {**os.environ, "NODE_PATH": str(work / "js/node_modules")}
    command = ["node", HERE / "produce.js", server, name, partitioner]
    subprocess.run(command, input=lines(rows), text=True, check=True, env=env)


def with_python(name, rows, **config):
    producer = Producer({"bootstrap.servers": server, **config})
    for at, key in rows:
        producer.produce(name, key=key, value=b"x", timestamp=at)
    assert producer.flush(30) == 0


def export(name, file):
    with open(file, "wb") as out:
        subprocess.run([sys.executable, ROOT / "examples/export.py", server, name], stdout=out, check=True)


customers = [f"customer-{n}" for n in rnd.sample(range(1000, 10000), 300)]

# 1. The README example: a Java service, joined on 14 December by a Python service that uses the defaults.
topic("orders", 12)
with_java("orders", records(customers, 1200, 0, 23))
with_python("orders", records(customers[:120], 250, 13, 10))
with_python("orders", [(START + d * DAY, None) for d in range(20)])
export("orders", ROOT / "examples/orders.txt")

# 2. The same customers in a healthy topic.
topic("payments", 12)
with_java("payments", records(customers, 800, 0, 23))
export("payments", ROOT / "examples/payments.txt")

# 3. For the tests: which client wrote which key is known. Every key is written once.
truth = {
    "crc32": [f"python-{n}" for n in range(151)] + ["a\nb", "\x1b[31mred", "नेपाल"],
    "murmur2": [f"js2-{n}" for n in range(100)],
    "kafkajs-legacy": [f"js1-{n}" for n in range(100)],
}
topic("mixed", 6)
with_python("mixed", [(START, k) for k in truth["crc32"]])
with_kafkajs("mixed", [(START, k) for k in truth["murmur2"]], "DefaultPartitioner")
with_kafkajs("mixed", [(START, k) for k in truth["kafkajs-legacy"]], "LegacyPartitioner")
with_python("mixed", [(START, None)] * 5 + [(START, b"")] * 7)
export("mixed", ROOT / "tests/mixed.txt")
(ROOT / "tests/mixed.json").write_text(json.dumps(truth) + "\n")

if "--serve" in sys.argv:
    print(server, flush=True)
    sys.stdin.read()
sys.stdout.flush()
os._exit(0)  # the mock cluster has no orderly shutdown from here
