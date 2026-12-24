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


def _chance(hits: int, total: int, expected: float) -> float:
    """Chernoff bound on seeing this many matches by accident. Exact when everything matches."""
    rate = hits / total
    if rate <= expected:
        return 1.0
    exponent = rate * math.log(rate / expected)
    if rate < 1:
        exponent += (1 - rate) * math.log((1 - rate) / (1 - expected))
    return math.exp(-total * exponent)
