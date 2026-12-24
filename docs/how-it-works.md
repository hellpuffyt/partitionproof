# How the partitioner is named

1. Records are reduced to different pairs of key and partition, called key placements. A thousand records of one
   key prove no more than one.
2. Each of ten candidates (a hash, and how the client makes it positive) is tried with every partition count
   from 2 to the current one. The best match is kept if chance would give it less than once in a million, after
   multiplying by the number of combinations tried. The bound is Chernoff's. For keys that all match with N
   partitions it is simply N to the power of minus the number of keys.
3. The placements it explains are set aside, and the search runs again on the rest. So a second producer is
   found even if it wrote only a few dozen keys among thousands.
4. What is left is reported as unexplained.
5. Every placement is then compared with all the names found. A placement that fits exactly one is counted for
   it. A placement that fits several is counted as "writer unknown".

With more than 2,000 placements, the search looks at a sample of 2,000. The names found are then checked against
all placements.

The search is quick when a name fits. The worst case, a topic that nothing explains, took 2 seconds with 1,000
partitions and 26 with 10,000, which is the highest count accepted.

## Keys that are numbers

The bound in step 2 assumes that a wrong hash scatters the keys. That is not so for FNV-1a and binary integers: its
lowest bits depend only on the lowest bits of each byte. With 2 partitions, `(id + 1) % 2` on the ids 0 to 199 as
four bytes fits FNV-1a perfectly.

So every match is also compared with plain rules. If all keys are decimal text, or have one common length of up to
32 bytes, they are read as numbers. The match is dropped if one of these rules explains at least as many placements:

- every remainder of the number has its own partition, for any divisor up to the partition count
- the partition counts up or down with the number, from any start

In a trial, five rules on ids in six encodings gave no name in 1,440 topics. Before this check, 70 of them got an
FNV-1a name. The cost: of 432 topics really written with an FNV-1a variant and binary integer keys, 70 now get no
answer. No topic written with murmur2 or CRC32 lost its name.

The check knows only these rules. Four-byte ids 0 to 199 placed by `(id >> 2) % 2` are still named crc32, with exit
code 0.

## Smaller partition counts

When partitions are added, old records stay where they were. They still fit the old count, so the output shows
the same partitioner twice, for example `murmur2 % 6` and `murmur2 % 12`. About half of the old records fit both
in that case, and are counted as "writer unknown".

Growth is not the only cause. A producer can have the old count fixed in its settings, or use old metadata for some
minutes after a change. The number given with `--partitions` can also be wrong. The dates help to tell them apart.

## Names that cannot be told apart

With some partition counts two candidates always agree. For a power of two, `fnv1a-mask` and `fnv1a-unsigned` do.
The output then says "gives the same partitions here".

Three combinations are tried although no client is known to ship them: `crc32-mask`, `murmur2-unsigned` and
`murmur2-abs`. Without them, a home-made partitioner of that kind would look like murmur2 or crc32 with many
unexplained keys.

This matters for `--plan`, because two such candidates can disagree at the new count. If both ship with a client,
there is no plan. If one does not, the plan follows the known one and says for how many keys the other would differ.

## kafkajs-legacy

kafkajs 1 computed murmur2 with JavaScript numbers. They are 64-bit floats, so large products are rounded, and the
result differs from murmur2 for most keys. partitionproof repeats the same rounding.
