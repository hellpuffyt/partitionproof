import json
import os
import random
import re
import signal
import struct
import subprocess
import sys
import unicodedata
import zlib
from pathlib import Path

import pytest

from partitionproof import cli
from partitionproof.hashes import PARTITIONERS, fnv1a, kafkajs_legacy, murmur2
from partitionproof.infer import keys_needed, name_partitioners

HERE = Path(__file__).parent
EXAMPLES = HERE.parent / "examples"
VECTORS = json.loads((HERE / "vectors.json").read_text())
BY_NAME = {p.name: p for p in PARTITIONERS}


def record(partition, key, timestamp=1_796_083_200_000):
    return b"%d %d %d %s\n" % (partition, timestamp, -1 if key is None else len(key), key or b"")


def place(name, count, keys):
    return [record(BY_NAME[name].number(k) % count, k) for k in keys]


def keys(n, seed=1):
    rnd = random.Random(seed)
    return [b"key-%d" % i for i in rnd.sample(range(10**9), n)]


def run(data, partitions, *options):
    """Runs the real program and returns its exit code, standard output and standard error."""
    command = [sys.executable, "-m", "partitionproof", "-", "--partitions", str(partitions), *options]
    done = subprocess.run(
        command, input=data if isinstance(data, bytes) else b"".join(data), capture_output=True
    )
    return done.returncode, done.stdout.decode(), done.stderr.decode()


def as_json(data, partitions, *options):
    code, out, err = run(data, partitions, "--json", *options)
    assert not err
    report = json.loads(out)
    assert report["exit_code"] == code
    return report


def found(report):
    return [(p["name"], p["partitions"]) for p in report["partitioners"]]


# Hashes, against what the clients' own code answered (tools/vectors)


@pytest.mark.parametrize("client", VECTORS["clients"], ids=lambda c: c["client"])
def test_same_partition_as_the_client(client):
    partitioner = BY_NAME[client["name"]]
    all_keys = [bytes.fromhex(k) for k in VECTORS["keys_hex"]]
    for count, expected in zip(VECTORS["counts"], client["partitions"], strict=True):
        assert [partitioner.number(k) % count for k in all_keys] == expected


def test_every_partitioner_with_a_client_was_checked():
    assert {p.name for p in PARTITIONERS if p.clients} == {c["name"] for c in VECTORS["clients"]}


@pytest.mark.parametrize(
    ("function", "key", "expected"),
    [
        # Apache Kafka, UtilsTest.testMurmur2
        (murmur2, b"21", -973932308),
        (murmur2, b"foobar", -790332482),
        (murmur2, b"a-little-bit-long-string", -985981536),
        (murmur2, b"a-little-bit-longer-string", -1486304829),
        (murmur2, b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971),
        (murmur2, b"abc", 479470107),
        # librdkafka, rdmurmur2.c, rdfnv1a.c (which stores the absolute value) and test 0048
        (murmur2, b"", 0x106E08D9),
        (murmur2, b"giberish123456789", 0x8F552B0C),
        (fnv1a, b"hejsan", 0x17B1E27A),
        (zlib.crc32, b"hejsan", 0xD077037E),
        # kafkajs, legacy/murmur2.spec.js
        (kafkajs_legacy, b"0", 272173970),
        (kafkajs_legacy, b"2187", -2081355488),
        (kafkajs_legacy, b"16384", 204404061),
        (kafkajs_legacy, b"10000000", -1778616326),
        (kafkajs_legacy, b"170859375", 102939717),
    ],
)
def test_vectors_published_by_the_clients(function, key, expected):
    assert function(key) in (expected & 0xFFFFFFFF, -expected & 0xFFFFFFFF if function is fnv1a else None)


# Topics written by real producers (tools/demo)


def test_mixed_topic_is_named_and_never_attributed_wrongly():
    truth = {
        k.encode(): name for name, ks in json.loads((HERE / "mixed.json").read_text()).items() for k in ks
    }
    data = (HERE / "mixed.txt").read_bytes()
    report = as_json(data, 6)
    assert sorted(found(report)) == [("crc32", 6), ("kafkajs-legacy", 6), ("murmur2", 6)]
    assert (report["null_keys"], report["empty_keys"], report["keys"]) == (5, 7, len(truth))
    assert not report["unexplained"] and not report["split_keys"]

    path = HERE / "mixed.txt"
    with path.open("rb") as stream:
        full = cli.Report(stream, 6, None)
    only = dict.fromkeys(["crc32", "murmur2", "kafkajs-legacy"], 0)
    for (key, _), fits in full.explained.items():
        names = [f.partitioner.name for f in fits]
        assert truth[key] in names
        if len(names) == 1:
            only[truth[key]] += 1
    assert {p["name"]: p["only_this_explains"]["key_placements"] for p in report["partitioners"]} == only
    assert sum(only.values()) + report["more_than_one_explains"] == len(truth)
    assert sum(only.values()) > len(truth) / 2


def test_example_orders():
    report = as_json((EXAMPLES / "orders.txt").read_bytes(), 12)
    assert report["exit_code"] == 3
    assert found(report) == [("murmur2", 12), ("crc32", 12)]
    assert not report["unexplained"]
    assert len(report["split_keys"]) > 50
    # The Python producer started on 14 December.
    assert (
        1_797_206_400_000 <= report["partitioners"][1]["only_this_explains"]["first_ms"] < 1_797_292_800_000
    )


def test_healthy_topic():
    report = as_json((EXAMPLES / "payments.txt").read_bytes(), 12)
    assert (report["exit_code"], found(report)) == (0, [("murmur2", 12)])


# Faults planted in a healthy topic


def test_one_moved_record_of_a_repeated_key_is_a_split_key():
    lines = place("murmur2", 12, keys(50) * 2)
    victim = keys(50)[7]
    lines[7] = record((int(lines[7].split()[0]) + 1) % 12, victim)
    report = as_json(lines, 12)
    assert report["exit_code"] == 3
    assert [k["key_hex"] for k in report["split_keys"]] == [victim.hex()]
    assert [u["key_hex"] for u in report["unexplained"]] == [victim.hex()]


def test_one_misplaced_key_among_many():
    lines = place("crc32", 12, keys(5000))
    lines[123] = record((int(lines[123].split()[0]) + 5) % 12, keys(5000)[123])
    report = as_json(lines, 12)
    assert report["exit_code"] == 3
    assert [u["key_hex"] for u in report["unexplained"]] == [keys(5000)[123].hex()]


def test_a_small_second_writer_in_a_big_topic_is_found():
    lines = place("murmur2", 12, keys(20_000)) + place("crc32", 12, keys(30, seed=2))
    assert found(as_json(lines, 12)) == [("murmur2", 12), ("crc32", 12)]


def test_a_few_records_of_a_second_writer_are_hinted_not_named():
    lines = place("murmur2", 12, keys(500)) + place("crc32", 12, keys(4, seed=2))
    code, out, _ = run(lines, 12)
    assert code == 3
    assert "Found murmur2, and" in out
    assert "would fit crc32" in out


@pytest.mark.parametrize(("old", "new"), [(6, 12), (5, 12), (6, 9), (2, 3)])
def test_partition_count_that_grew(old, new):
    lines = place("murmur2", old, keys(200)) + place("murmur2", new, keys(200, seed=2))
    report = as_json(lines, new)
    assert sorted(found(report)) == [("murmur2", old), ("murmur2", new)]
    assert report["exit_code"] == 3 and not report["unexplained"]


def test_grown_topic_with_no_new_records():
    report = as_json(place("murmur2", 6, keys(200)), 12)
    assert (report["exit_code"], found(report)) == (3, [("murmur2", 6)])
    out = run(place("murmur2", 6, keys(200)), 12)[1]
    assert "the topic grew, a producer uses an old count, or --partitions is wrong" in out


def test_grown_topic_with_another_writer():
    lines = place("murmur2", 6, keys(200)) + place("crc32", 12, keys(200, seed=2))
    assert sorted(found(as_json(lines, 12))) == [("crc32", 12), ("murmur2", 6)]


# When there is no answer


@pytest.mark.parametrize("count", [2, 3, 6, 12, 100])
def test_too_few_keys_give_no_name_and_enough_do(count):
    needed = keys_needed(count)
    code, out, _ = run(place("murmur2", count, keys(needed - 1)), count)
    assert code == 2
    assert f"{count} partitions need {needed}" in out
    code, out, _ = run(place("murmur2", count, keys(needed)), count)
    assert (code, out.startswith("Found murmur2.")) == (0, True)


def test_records_without_a_key():
    code, out, _ = run(
        [record(i % 6, None) for i in range(500)] + [record(i % 6, b"") for i in range(500)], 6
    )
    assert code == 2
    assert "no record has a key" in out


def test_placement_that_has_nothing_to_do_with_the_key():
    rnd = random.Random(3)
    for seed in range(20):
        count = rnd.choice([2, 3, 6, 12])
        ks = keys(300, seed)
        assert name_partitioners([(k, rnd.randrange(count)) for k in ks], count) == []
        assert name_partitioners([(k, 0) for k in ks], count) == []
        assert name_partitioners([(k, rnd.randrange(2)) for k in ks], count) == []


INTEGERS = {
    "int16": lambda i: struct.pack(">h", i),
    "int32": lambda i: struct.pack(">i", i),
    "int64": lambda i: struct.pack(">q", i),
    "prefix + int32": lambda i: b"\0\0\0\0\7shop" + struct.pack(">i", i),
    "little-endian": lambda i: struct.pack("<i", i),
    "text": lambda i: b"%d" % i,
}


@pytest.mark.parametrize("encode", INTEGERS.values(), ids=INTEGERS)
def test_a_rule_on_the_number_in_the_key_is_not_named_as_a_hash(encode):
    named = []
    for count in (2, 3, 4, 6, 8, 12, 15, 16, 32):
        for ids in (range(30), range(50), range(200), range(5000, 5200), range(0, 400, 2)):
            for step, start in ((1, 0), (1, 1), (-1, 0), (7, 3), (3, 1)):
                fits = name_partitioners([(encode(i), (step * i + start) % count) for i in ids], count)
                named += [(count, ids, step, start, fit.label) for fit in fits]
    assert named == []


def test_a_rule_on_the_number_gives_no_answer_even_with_a_stray_record():
    lines = [record((i + 1) % 2, struct.pack(">i", i)) for i in range(200)]
    code, out, _ = run(lines, 2)
    assert code == 2
    assert "follows the number in the key" in out
    assert run(lines, 2, "--plan", "3")[0] == 2
    lines[5] = record(1, struct.pack(">i", 5))
    assert as_json(lines, 2)["partitioners"] == []


@pytest.mark.parametrize("name", ["murmur2", "crc32", "kafkajs-legacy", "crc32-abs"])
@pytest.mark.parametrize("encode", INTEGERS.values(), ids=INTEGERS)
def test_real_hashes_of_integer_keys_are_still_named(name, encode):
    for count in (3, 6, 12, 16):
        report = as_json(place(name, count, map(encode, range(1000, 1200))), count)
        assert (report["exit_code"], found(report)) == (0, [(name, count)])


def test_a_single_coincidence_does_not_hide_a_real_hash():
    # Of 13 running ids, only two share a remainder of 12. If they share a partition too, that is not a rule.
    for start in range(0, 1300, 13):
        ks = [struct.pack(">i", i) for i in range(start, start + 13)]
        placements = [(k, BY_NAME["murmur2"].number(k) % 12) for k in ks]
        assert [fit.label for fit in name_partitioners(placements, 12)] == ["murmur2 % 12"], start


def test_names_that_give_the_same_answer_are_said_to():
    # With a power of two, dropping the sign bit changes nothing.
    report = as_json(place("fnv1a-mask", 16, keys(200)), 16)
    assert found(report) == [("fnv1a-mask", 16)]
    assert report["partitioners"][0]["same_answer"] == ["fnv1a-unsigned"]
    assert found(as_json(place("fnv1a-unsigned", 12, keys(200)), 12)) == [("fnv1a-unsigned", 12)]


# The plan


def test_plan_lists_exactly_the_keys_that_move():
    ks = keys(300)
    report = as_json(place("crc32", 6, ks), 6, "--plan", "9")
    moving = {bytes.fromhex(m["key_hex"]): (m["from"], m["to"]) for m in report["plan"]["moving_keys"]}
    assert moving == {
        k: (zlib.crc32(k) % 6, zlib.crc32(k) % 9) for k in ks if zlib.crc32(k) % 6 != zlib.crc32(k) % 9
    }
    assert report["exit_code"] == 0


def test_plan_refuses_when_two_clients_agree_today_but_not_later():
    ks = [b"cust-%d" % i for i in range(400)]
    lines = place("fnv1a-unsigned", 8, ks)
    assert run(lines, 8)[0] == 0
    code, out, err = run(lines, 8, "--plan", "12")
    assert (code, out) == (2, "")
    assert "fnv1a-mask or fnv1a-unsigned" in err
    assert "190 of 400 keys" in err
    # With 16 partitions both give the same answer again.
    assert run(lines, 8, "--plan", "16")[0] == 0


@pytest.mark.parametrize(
    ("home_made", "named", "differ"), [("crc32-mask", "crc32", 222), ("murmur2-unsigned", "murmur2", 205)]
)
def test_plan_says_what_it_assumes_about_variants_no_client_ships(home_made, named, differ):
    lines = place(home_made, 8, [b"cust-%d" % i for i in range(400)])
    code, out, _ = run(lines, 8, "--plan", "12")
    assert code == 0
    assert f"This plan assumes {named}. With {home_made}, which" in out
    assert f"{differ} of 400 keys" in out
    plan = as_json(lines, 8, "--plan", "12")["plan"]
    assert {"name": home_made, "different_keys": differ} in plan["if_instead"]
    assert "assumes" not in run(lines, 8, "--plan", "16")[1]


def test_plan_on_a_topic_that_has_already_grown():
    ks = keys(400)
    number = BY_NAME["murmur2"].number
    lines = place("murmur2", 6, ks) + place("murmur2", 12, ks)
    report = as_json(lines, 12, "--plan", "24")
    moving = {bytes.fromhex(m["key_hex"]): (m["from"], m["to"]) for m in report["plan"]["moving_keys"]}
    assert moving == {k: (number(k) % 12, number(k) % 24) for k in ks if number(k) % 12 != number(k) % 24}
    split = len(report["split_keys"])
    assert f"{split} keys are in more than one partition already" in run(lines, 12, "--plan", "24")[1]


def test_plan_needs_one_partitioner_and_more_partitions():
    lines = place("murmur2", 6, keys(100)) + place("crc32", 6, keys(100, seed=2))
    assert run(lines, 6, "--plan", "12")[0] == 2
    assert run(place("murmur2", 6, keys(100)), 6, "--plan", "6")[0] == 2


# Input


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"hello\n",
        b'{"partition": 1, "key": "a"}\n',
        b"1 2\n",
        b"-1 0 1 a\n",
        b"1 0 -2 \n",
        b"1 0 1 ab\n",
        b"1 0 1 ab",
        b"1 0 3 ab\n",
        b"1 0 -1 NULL\n",
        b"1 0 1 a",
        b"1 0 5000 " + b"a" * 4990,
        b"1 0 999999999 a\n",
        b"9999999999999999999999999 0 1 a\n",
        b"6 0 1 a\n",
        b"1 0 1 a\n\n",
    ],
)
def test_bad_input_is_no_answer(data):
    code, out, err = run(data, 6)
    assert (code, out) == (2, "")
    assert re.fullmatch(r"partitionproof: .+\n", err)


def test_any_bytes_in_a_key():
    ks = [bytes([b]) * n for b in range(256) for n in (1, 3)] + [b"\n1 0 1 a\n", b"x" * 9000]
    report = as_json(place("murmur2", 6, ks), 6)
    assert (report["exit_code"], report["keys"]) == (0, len(ks))


def test_missing_file_and_bad_options():
    base = [sys.executable, "-m", "partitionproof"]
    for options in (["/no/such\x1b[31mfile", "--partitions", "6"], ["-"], ["-", "--partitions", "1"], ["."]):
        done = subprocess.run(base + options, input=b"", capture_output=True)
        assert done.returncode == 2
        assert b"\x1b[31m" not in done.stderr or options[0] == "."


# Hostile keys


def safe(text):
    return all(c == "\n" or unicodedata.category(c) not in ("Cc", "Cf", "Cs", "Co", "Zl", "Zp") for c in text)


HOSTILE = [bytes([b]) for b in range(256)] + [
    b"\x1b]0;title\x07",
    b"\x1b[2J\x1b[H",
    b"\xc2\x9b31m",
    "\u202eabc\u2066".encode(),
    "\u200b\u2028\ufeff\U000e0041".encode(),
    b'"\\x1b"',
    b"\r0 murmur2",
    b"\x7f\x08" * 30,
]


def test_hostile_keys_are_escaped():
    lines = [record(p, k) for k in HOSTILE for p in (0, 1)]
    for options in (["--show", "9999"], ["--show", "9999", "--json"]):
        code, out, err = run(lines, 6, *options)
        assert (code, err) == (3, "")
        assert safe(out)
    assert len({cli.show(k) for k in HOSTILE}) == len(HOSTILE)
    code, out, _ = run(place("murmur2", 6, HOSTILE), 6, "--plan", "7", "--show", "9999")
    assert (code, safe(out)) == (0, True)


def test_readable_keys_stay_readable():
    assert cli.show("काठमाडौँ-7".encode()) == '"काठमाडौँ-7"'
    assert cli.show(b"\x00\x00\x00\x2a") == '"\\x00\\x00\\x00*"'
    assert cli.show(b"a" * 100) == '"' + "a" * 40 + '"... (100 bytes)'


def test_terminal_that_cannot_show_the_key():
    env = {**os.environ, "PYTHONIOENCODING": "ascii"}
    data = b"".join(record(p, "नेपाल".encode()) for p in (0, 1))
    command = [sys.executable, "-m", "partitionproof", "-", "--partitions", "6"]
    done = subprocess.run(command, input=data, capture_output=True, env=env)
    assert (done.returncode, done.stderr) == (3, b"")
    assert b"\\u0928" in done.stdout


# Exit codes


@pytest.mark.parametrize("error", [RuntimeError, RecursionError, MemoryError, UnicodeError, KeyError])
def test_a_crash_is_not_a_finding(monkeypatch, capsys, error):
    def crash(*_):
        raise error("\x1b[31m\u202ekey")

    monkeypatch.setattr(cli.Report, "text", crash)
    code = cli.main([str(EXAMPLES / "orders.txt"), "--partitions", "12"])
    printed = capsys.readouterr()
    assert code == 1
    assert "internal error" in printed.err
    assert safe(printed.err) and not printed.out


def test_a_crash_outside_main_is_not_a_finding(tmp_path):
    (tmp_path / "json.py").write_text("raise RuntimeError\n")
    env = {**os.environ, "PYTHONPATH": f"{tmp_path}{os.pathsep}{os.environ.get('PYTHONPATH', '')}"}
    command = [sys.executable, "-m", "partitionproof", str(EXAMPLES / "orders.txt"), "--partitions", "12"]
    assert subprocess.run(command, capture_output=True, env=env).returncode == 1


def test_output_that_cannot_be_written(tmp_path):
    command = [sys.executable, "-m", "partitionproof", str(EXAMPLES / "payments.txt"), "--partitions", "12"]
    done = subprocess.run(["sh", "-c", 'exec "$@" >&-', "sh", *command], capture_output=True)
    assert done.returncode == 1
    assert done.stderr == b"partitionproof: cannot write the output: standard output is closed\n"

    # A file size limit of 0 stands in for a full disk.
    limited = ["sh", "-c", 'ulimit -f 0; out=$1; shift; exec "$@" > "$out"', "sh", str(tmp_path / "out")]
    done = subprocess.run([*limited, *command], capture_output=True)
    assert (done.returncode, done.stderr) == (1, b"partitionproof: cannot write the output: File too large\n")


def test_closed_pipe_and_interrupt():
    command = [sys.executable, "-m", "partitionproof", "-", "--partitions", "12"]
    reader, writer = os.pipe()
    os.close(reader)
    data = (EXAMPLES / "orders.txt").read_bytes()
    done = subprocess.run(command, input=data, stdout=writer, stderr=subprocess.PIPE)
    os.close(writer)
    assert (done.returncode, done.stderr) == (1, b"")

    waiting = subprocess.Popen(command, stdin=subprocess.PIPE, stderr=subprocess.PIPE)
    waiting.stdin.write(data)
    waiting.stdin.flush()
    try:
        waiting.wait(1.5)
    except subprocess.TimeoutExpired:
        waiting.send_signal(signal.SIGINT)
    assert waiting.wait(10) == 130
    waiting.stdin.close()
    waiting.stderr.close()
