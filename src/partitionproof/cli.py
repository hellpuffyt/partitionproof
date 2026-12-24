from __future__ import annotations

import argparse
import json
import os
import sys
import traceback
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

from partitionproof import __version__
from partitionproof.export import BadInput, read
from partitionproof.hashes import PARTITIONERS
from partitionproof.infer import SAMPLE, Fit, Placement, keys_needed, name_partitioners, number_rule

OK, CRASH, NO_ANSWER, PROBLEM = 0, 1, 2, 3  # Python itself exits 1 on a crash, so 1 never means a finding

EXIT_CODES = """exit codes:
  0  one partitioner, with the current partition count, explains every record with a key
  1  partitionproof itself failed
  2  no answer: bad input, too few keys, or no known partitioner fits
  3  problem found: keys in more than one partition, or placements one partitioner does not explain"""


def show(key: bytes, limit: int = 40) -> str:
    """The key in quotes, with nothing in it that a terminal could act on."""
    try:
        text = key.decode()
    except UnicodeDecodeError:
        text = ""
    if not text.isprintable() or not text:
        text = "".join(chr(b) if 32 <= b < 127 and b != 92 else f"\\x{b:02x}" for b in key)
    else:
        text = text.replace("\\", "\\\\")
    text = text.replace('"', '\\"')
    if len(text) > limit:
        return f'"{text[:limit]}"... ({len(key)} bytes)'
    return f'"{text}"'


def when(ms: int) -> str:
    try:
        return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M")
    except (ValueError, OverflowError, OSError):
        return str(ms)


def plural(n: int, noun: str) -> str:
    return f"{n:,} {noun}" + ("" if n == 1 else "s")


class Seen:
    """How many records, and between which times."""

    def __init__(self) -> None:
        self.records, self.first, self.last = 0, -1, -1

    def add(self, records: int, first: int, last: int) -> None:
        self.records += records
        if first >= 0:
            self.first = first if self.first < 0 else min(self.first, first)
            self.last = max(self.last, last)

    def span(self, width: int = 16) -> str:
        if self.first < 0:
            return "no timestamps"
        first, last = when(self.first)[:width], when(self.last)[:width]
        return first if first == last else f"{first} to {last}"

    def json(self) -> dict[str, Any]:
        known = self.first >= 0
        return {
            "records": self.records,
            "first_ms": self.first if known else None,
            "last_ms": self.last if known else None,
        }


class Report:
    def __init__(self, stream: Any, count: int, plan: int | None) -> None:
        self.count, self.plan = count, plan
        self.records = self.null_keys = self.empty_keys = 0
        self.seen: dict[Placement, Seen] = defaultdict(Seen)
        for partition, timestamp, key in read(stream):
            if partition >= count:
                raise BadInput(
                    f"there is a record in partition {partition}, so --partitions {count} is too small"
                )
            self.records += 1
            if key is None:
                self.null_keys += 1
            elif not key:
                self.empty_keys += 1  # some clients place these at random, so they prove nothing
            else:
                self.seen[key, partition].add(1, timestamp, timestamp)
        if not self.records:
            raise BadInput("the input has no records")

        placements = list(self.seen)
        self.fits = name_partitioners(placements, count)
        self.by_key: dict[bytes, list[int]] = defaultdict(list)
        self.explained: dict[Placement, list[Fit]] = {}
        self.only = [Seen() for _ in self.fits]
        self.only_placements = [0] * len(self.fits)
        self.shared = 0
        for placement in placements:
            self.by_key[placement[0]].append(placement[1])
            matching = [i for i, fit in enumerate(self.fits) if fit.explains(placement)]
            self.explained[placement] = [self.fits[i] for i in matching]
            if len(matching) == 1:
                seen = self.seen[placement]
                self.only[matching[0]].add(seen.records, seen.first, seen.last)
                self.only_placements[matching[0]] += 1
            self.shared += len(matching) > 1
        self.unexplained = [p for p in placements if not self.explained[p]]
        # What the unexplained rest would fit, when it is too small to count as proof.
        self.would_fit = [
            p.name
            for p in PARTITIONERS
            if self.unexplained and p.clients and all(p.number(k) % count == at for k, at in self.unexplained)
        ]
        self.split = {k: sorted(v) for k, v in self.by_key.items() if len(v) > 1}

        self.moving: list[tuple[bytes, int, int]] | None = None
        self.if_instead: dict[str, int] = {}
        if plan is not None:
            self.make_plan(plan)

    def make_plan(self, plan: int) -> None:
        if len({fit.partitioner.name for fit in self.fits}) != 1 or self.unexplained:
            raise BadInput(
                "--plan needs a topic that one partitioner explains completely. Run without it first"
            )
        chosen = self.fits[0].partitioner
        counts = [fit.partitions for fit in self.fits]
        target = {key: chosen.number(key) % plan for key in self.by_key}
        for other in PARTITIONERS:
            if other is chosen:
                continue
            if all(any(other.number(k) % c == at for c in counts) for k, at in self.seen):
                different = sum(other.number(key) % plan != at for key, at in target.items())
                if different and other.clients:
                    raise BadInput(
                        f"no plan: {chosen.name} or {other.name} can have written this topic. With {plan} "
                        f"partitions they differ for {different:,} of {plural(len(target), 'key')}. "
                        "Check which partitioner your producers use"
                    )
                if different:
                    self.if_instead[other.name] = different
        today = ((key, chosen.number(key) % self.count) for key in self.by_key)
        self.moving = [(key, now, target[key]) for key, now in today if now != target[key]]

    @property
    def exit_code(self) -> int:
        if self.split:
            return PROBLEM
        if not self.fits:
            return NO_ANSWER
        clean = len(self.fits) == 1 and self.fits[0].partitions == self.count and not self.unexplained
        return OK if clean else PROBLEM

    def verdict(self) -> str:
        keys = len(self.by_key)
        if not keys:
            return "No answer: no record has a key, and a key is what shows the partitioner."
        split = f"{len(self.split):,} of {plural(keys, 'key')} in more than one partition."
        if not self.fits:
            needed = keys_needed(self.count)
            if keys < needed:
                why = f"{plural(keys, 'key')} cannot prove it. {self.count} partitions need {needed}."
            elif number_rule(list(self.seen)[:SAMPLE], self.count, min(keys, SAMPLE)):
                why = "The partition follows the number in the key. On such keys a hash cannot be proven."
            else:
                why = "No partitioner on the list explains these placements."
            return f"{why} {split}" if self.split else f"No answer: {why}"
        names = list(dict.fromkeys(fit.partitioner.name for fit in self.fits))
        found = names[0] if len(names) == 1 else f"{len(names)} partitioners: {', '.join(names)}"
        if len(names) == 1 and len(self.fits) > 1:
            found += f" with {len(self.fits)} partition counts"
        rest = (
            f", and {plural(len(self.unexplained), 'placement')} it cannot explain"
            if self.unexplained
            else ""
        )
        if len(names) > 1:
            rest = rest.replace("it cannot", "they cannot")
        return f"Found {found}{rest}. {split}"

    def text(self, limit: int) -> str:
        with_key = self.records - self.null_keys - self.empty_keys
        out = [
            self.verdict(),
            "",
            f"{plural(self.records, 'record')} in {self.count} partitions: "
            f"{with_key:,} with a key, {self.null_keys:,} null, {self.empty_keys:,} empty",
        ]
        for fit, seen, placements in zip(self.fits, self.only, self.only_placements, strict=True):
            out += ["", fit.label, f"  {fit.partitioner.clients or 'no client is known to ship this one'}"]
            if fit.same:
                out.append(f"  gives the same partitions here: {', '.join(p.name for p in fit.same)}")
            explains = "explains" if len(self.fits) == 1 else "only this one explains"
            out += [
                f"  {explains} {placements:,} of {plural(len(self.seen), 'key placement')}",
                f"  {seen.span()}",
            ]
            if fit.partitions < self.count:
                out.append(f"  you gave --partitions {self.count}, so one of these is true:")
                out.append("  the topic grew, a producer uses an old count, or --partitions is wrong")
        if self.fits:
            out.append("")
        if self.shared:
            out.append(f"{plural(self.shared, 'key placement')} fit more than one of these: writer unknown")
        if self.unexplained:
            out.append(f"{plural(len(self.unexplained), 'key placement')} left unexplained")
            if self.fits:
                out.append(
                    "  the producer set the partition itself, or used a partitioner that is not on the list"
                )
            if self.would_fit and len(self.unexplained) < keys_needed(self.count):
                out.append(f"  would fit {' or '.join(self.would_fit)}, but so few keys can match by chance")
        if self.split:
            out += ["", "Keys in more than one partition. Kafka keeps no order between these records:"]
            for key, partitions in list(self.split.items())[:limit]:
                out.append(f"  {show(key)}")
                for partition in partitions:
                    seen = self.seen[key, partition]
                    fits = " or ".join(f.label for f in self.explained[key, partition]) or "unexplained"
                    records = plural(seen.records, "record")
                    out.append(f"    partition {partition:<4} {records:<11} {fits}, {seen.span(10)}")
            if len(self.split) > limit:
                out.append(f"  and {len(self.split) - limit:,} more. --json lists them all")
        if self.moving is not None:
            share = 100 * len(self.moving) / len(self.by_key)
            out += ["", f"With {self.plan} partitions, new records of {len(self.moving):,} of "]
            out[-1] += f"{plural(len(self.by_key), 'key')} ({share:.1f} %) go to another partition than now:"
            for key, now, target in self.moving[:limit]:
                out.append(f"  {show(key)}  {now} -> {target}")
            if len(self.moving) > limit:
                out.append(f"  and {len(self.moving) - limit:,} more. --json lists them all")
            if self.split:
                out.append(f"{len(self.split):,} keys are in more than one partition already, and stay so")
            for name, different in self.if_instead.items():
                out.append(
                    f"This plan assumes {self.fits[0].partitioner.name}. With {name}, which no known client"
                )
                out.append(f"  ships, it is wrong for {different:,} of {plural(len(self.by_key), 'key')}")
        return "\n".join(line.rstrip() for line in out).replace("\n\n\n", "\n\n").rstrip()

    def json(self) -> str:
        def name(key: bytes) -> dict[str, str]:
            return {"key": show(key), "key_hex": key.hex()}

        data: dict[str, Any] = {
            "verdict": self.verdict(),
            "exit_code": self.exit_code,
            "partitions": self.count,
            "records": self.records,
            "null_keys": self.null_keys,
            "empty_keys": self.empty_keys,
            "keys": len(self.by_key),
            "key_placements": len(self.seen),
            "partitioners": [
                {
                    "name": fit.partitioner.name,
                    "partitions": fit.partitions,
                    "clients": fit.partitioner.clients or None,
                    "same_answer": [p.name for p in fit.same],
                    "only_this_explains": {"key_placements": placements, **seen.json()},
                }
                for fit, seen, placements in zip(self.fits, self.only, self.only_placements, strict=True)
            ],
            "more_than_one_explains": self.shared,
            "unexplained": [
                {**name(k), "partition": p, **self.seen[k, p].json()} for k, p in self.unexplained
            ],
            "split_keys": [
                {
                    **name(key),
                    "placements": [
                        {
                            "partition": p,
                            "explained_by": [f.label for f in self.explained[key, p]],
                            **self.seen[key, p].json(),
                        }
                        for p in partitions
                    ],
                }
                for key, partitions in self.split.items()
            ],
        }
        if self.moving is not None:
            data["plan"] = {
                "partitions": self.plan,
                "assumes": self.fits[0].partitioner.name,
                "if_instead": [{"name": n, "different_keys": d} for n, d in self.if_instead.items()],
                "moving_keys": [{**name(k), "from": now, "to": to} for k, now, to in self.moving],
            }
        return json.dumps(data, indent=2)


def positive(text: str) -> int:
    value = int(text)
    if not 2 <= value <= 10_000:
        raise ValueError
    return value


positive.__name__ = "partition count from 2 to 10000"


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="partitionproof",
        description="Names the partitioner that wrote a Kafka topic, and lists keys in several partitions.",
        epilog=EXIT_CODES,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("export", help="file with exported keys, or - for standard input")
    p.add_argument(
        "--partitions", type=positive, required=True, metavar="N", help="how many the topic has now"
    )
    p.add_argument(
        "--plan", type=positive, metavar="N", help="also list the keys that would move with N partitions"
    )
    p.add_argument("--show", type=int, default=5, metavar="K", help="keys to print in each list (default 5)")
    p.add_argument("--json", action="store_true", help="print everything as one JSON object")
    p.add_argument("--version", action="version", version=f"partitionproof {__version__}")
    return p


def write(output: str) -> bool:
    if sys.stdout is None:
        print("partitionproof: cannot write the output: standard output is closed", file=sys.stderr)
        return False
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="backslashreplace")
    try:
        print(output)
        sys.stdout.flush()
    except OSError as e:
        os.dup2(os.open(os.devnull, os.O_WRONLY), 1)  # else Python complains again when it exits
        if not isinstance(e, BrokenPipeError):
            print(f"partitionproof: cannot write the output: {e.strerror}", file=sys.stderr)
        return False
    return True


def main(argv: list[str] | None = None) -> int:
    try:
        args = parser().parse_args(argv)
        if args.plan is not None and args.plan <= args.partitions:
            raise BadInput("--plan must be more than --partitions. Kafka cannot remove partitions")
        if args.export == "-":
            report = Report(sys.stdin.buffer, args.partitions, args.plan)
        else:
            with open(args.export, "rb") as stream:
                report = Report(stream, args.partitions, args.plan)
        output = report.json() if args.json else report.text(max(args.show, 0))
        if not args.json and sys.stdout and sys.stdout.isatty() and "NO_COLOR" not in os.environ:
            verdict, newline, rest = output.partition("\n")
            color = {OK: 32, PROBLEM: 31}.get(report.exit_code, 33)
            output = f"\x1b[{color};1m{verdict}\x1b[0m{newline}{rest}"
        return report.exit_code if write(output) else CRASH
    except BadInput as e:
        print(f"partitionproof: {e}", file=sys.stderr)
        return NO_ANSWER
    except OSError as e:
        print(f"partitionproof: cannot read {args.export!a}: {e.strerror}", file=sys.stderr)
        return NO_ANSWER
    except KeyboardInterrupt:
        return 130
    except Exception as e:
        # The message can quote a key, so it is escaped. The rest is this program's own source.
        print("".join(traceback.format_tb(e.__traceback__)), file=sys.stderr, end="")
        print(f"partitionproof: internal error, {type(e).__name__}: {str(e)!a}", file=sys.stderr)
        return CRASH
