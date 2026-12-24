"""Finds which partitioners and partition counts explain a set of (key, partition) placements."""

from __future__ import annotations

import math
import random
from typing import NamedTuple

from partitionproof.hashes import PARTITIONERS, Partitioner

Placement = tuple[bytes, int]

# A name is given only if chance would produce the match less often than this, over all candidates tried.
CHANCE = 1e-6
SAMPLE = 2000
# A plain rule on the number in the key only has to be plausible to put a name in doubt.
RULE_CHANCE = 1e-3


class Fit(NamedTuple):
    partitioner: Partitioner
    partitions: int
    same: list[Partitioner]  # other known partitioners that give the same answer for every placement

    @property
    def label(self) -> str:
        return f"{self.partitioner.name} % {self.partitions}"

    def explains(self, placement: Placement) -> bool:
        key, partition = placement
        return self.partitioner.number(key) % self.partitions == partition


def keys_needed(count: int) -> int:
    """How many different keys make a match with one partitioner more than chance."""
    return math.ceil(math.log(_candidates(count) / CHANCE) / math.log(count))


def _candidates(count: int) -> int:
    return len(PARTITIONERS) * (count - 1)


def name_partitioners(placements: list[Placement], count: int) -> list[Fit]:
    """Greedy cover: take the best fit, set aside what it explains, look again at the rest."""
    fits: list[Fit] = []
    left = placements
    while left:
        fit = _best(left, count)
        if fit is None:
            break
        fits.append(fit)
        left = [p for p in left if not fit.explains(p)]
    return fits


def _best(placements: list[Placement], count: int) -> Fit | None:
    sample = placements
    if len(sample) > SAMPLE:
        sample = random.Random(0).sample(placements, SAMPLE)  # noqa: S311 - not for security
    numbers = [[(p.number(key), partition) for key, partition in sample] for p in PARTITIONERS]

    best_hits, best = 0, (0, count)
    # The current count first, so that it wins a tie. A smaller one means the topic has grown since.
    for size in range(count, 1, -1):
        for i, column in enumerate(numbers):
            hits = sum(number % size == partition for number, partition in column)
            if hits > best_hits:
                best_hits, best = hits, (i, size)
        if best_hits == len(sample):
            break
    i, size = best

    # Keys that have nothing to do with this hash match it once in `size` times, or less.
    if _chance(best_hits, len(sample), 1 / size) * _candidates(count) >= CHANCE:
        return None
    if number_rule(sample, count, best_hits):
        return None

    chosen = PARTITIONERS[i]
    same = [
        p
        for p in PARTITIONERS
        if p is not chosen
        and p.clients
        and all(p.number(k) % size == chosen.number(k) % size for k, _ in sample)
        and all(p.number(k) % size == chosen.number(k) % size for k, _ in placements)
    ]
    return Fit(chosen, size, same)


def number_rule(placements: list[Placement], count: int, hits: int) -> int | None:
    """A modulus m such that a rule on `number in the key % m` explains at least this many placements.

    A client that numbers its keys and spreads them itself can look like a hash, above all like FNV-1a: its
    lowest bits depend only on the lowest bits of each byte. Such placements prove no hash.
    """
    keys = [key for key, _ in placements]
    if all(len(k) <= 20 and k.isdigit() for k in keys):
        readings = [[int(k) for k in keys]]
    elif len(keys[0]) <= 32 and len({len(k) for k in keys}) == 1:
        readings = [[int.from_bytes(k, "big") for k in keys], [int.from_bytes(k, "little") for k in keys]]
    else:
        return None
    places = [partition for _, partition in placements]
    # One partition per remainder, whichever it is; then counting up or down through all partitions.
    rules = [(modulus, 0) for modulus in range(2, min(count, len(keys)) + 1)] + [(count, 1), (count, -1)]
    for numbers in readings:
        for modulus, sign in rules:
            known: dict[int, int] = {}
            misses = 0
            for number, partition in zip(numbers, places, strict=True):
                group = 0 if sign else number % modulus
                value = (partition - sign * number) % modulus if sign else partition
                misses += known.setdefault(group, value) != value
                if misses > len(keys) - hits:
                    break
            else:
                # The first key of each group fits by definition, so only the others are evidence.
                rest = len(keys) - len(known)
                if rest and _chance(rest - misses, rest, 1 / count) < RULE_CHANCE:
                    return modulus
    return None


def _chance(hits: int, total: int, expected: float) -> float:
    """Chernoff bound on seeing this many matches by accident. Exact when everything matches."""
    rate = hits / total
    if rate <= expected:
        return 1.0
    exponent = rate * math.log(rate / expected)
    if rate < 1:
        exponent += (1 - rate) * math.log((1 - rate) / (1 - expected))
    return math.exp(-total * exponent)
