"""Breaks the program on purpose and checks that the other tests notice."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import partitionproof

SOURCE = Path(partitionproof.__file__).parent
TESTS = Path(__file__).parent

FAULTS = [
    ("hashes.py", "h ^ h >> 13) * m & U32\n    return", "h ^ h >> 12) * m & U32\n    return"),
    ("hashes.py", "0x9747B28C ^ n\n    for", "0x9747B28C\n    for"),
    ("hashes.py", "0x01000193", "0x01000195"),
    ("hashes.py", "h & 0x7FFFFFFF", "h"),
    ("hashes.py", "h if h < 1 << 31 else (1 << 32) - h", "h & 0x7FFFFFFF"),
    ("hashes.py", "m, n = float(0x5BD1E995), len(data)", "m, n = 0x5BD1E995, len(data)"),
    ("infer.py", "range(count, 1, -1)", "range(count, count - 1, -1)"),
    ("infer.py", ">= CHANCE", ">= 1"),
    ("infer.py", "1 / size)", "1 / count)"),
    ("infer.py", "left = [p for p in left if not fit.explains(p)]", "break"),
    ("infer.py", "if number_rule(sample, count, best_hits):", "if False:"),
    ("infer.py", " + [(count, 1), (count, -1)]", ""),
    ("infer.py", "[(modulus, 0) for modulus in range(2, min(count, len(keys)) + 1)] + ", ""),
    ("infer.py", "RULE_CHANCE = 1e-3", "RULE_CHANCE = 2"),
    ("export.py", 'or rest[-1:] != b"\\n"', ""),
    ("export.py", "len(rest) != size + 1 or", "False or"),
    ("cli.py", "if different and other.clients:", "if False:"),
    ("cli.py", "self.if_instead[other.name] = different", "pass"),
    ("cli.py", "chosen.number(key) % self.count) for", "self.by_key[key][0]) for"),
    (
        "cli.py",
        "return report.exit_code if write(output) else CRASH",
        "return write(output) and report.exit_code",
    ),
    ("cli.py", "if not text.isprintable() or not text:", "if not text:"),
    ("cli.py", "{str(e)!a}", "{e}"),
    ("cli.py", "OK, CRASH, NO_ANSWER, PROBLEM = 0, 1, 2, 3", "OK, CRASH, NO_ANSWER, PROBLEM = 0, 3, 2, 1"),
    ("cli.py", "if self.split:\n            return PROBLEM", "if False:\n            return PROBLEM"),
    ("cli.py", "elif not key:", "elif False:"),
    ("cli.py", "if len(matching) == 1:", "if matching:"),
]


def run_tests(tmp_path, fault=None):
    package = tmp_path / "partitionproof"
    shutil.copytree(SOURCE, package)
    if fault:
        name, old, new = fault
        text = (package / name).read_text()
        assert text.count(old) == 1, f"{old!r} must occur once in {name}"
        (package / name).write_text(text.replace(old, new))
    command = [
        sys.executable,
        "-m",
        "pytest",
        "-x",
        "-q",
        "-p",
        "no:cacheprovider",
        TESTS / "test_partitionproof.py",
    ]
    env = {**os.environ, "PYTHONPATH": str(tmp_path)}
    return subprocess.run(command, capture_output=True, text=True, env=env, cwd=TESTS.parent)


def test_the_copy_passes_without_a_fault(tmp_path):
    done = run_tests(tmp_path)
    assert done.returncode == 0, done.stdout


@pytest.mark.parametrize("fault", FAULTS, ids=lambda f: f"{f[0]}: {f[1][:30]!r}")
def test_fault_is_caught(tmp_path, fault):
    done = run_tests(tmp_path, fault)
    assert done.returncode == 1 and "1 failed" in done.stdout, done.stdout
