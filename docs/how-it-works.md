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

## Smaller partition counts

When partitions are added, old records stay where they were. They still fit the old count, so the output shows
the same partitioner twice, for example `murmur2 % 6` and `murmur2 % 12`. About half of the old records fit both
in that case, and are counted as "writer unknown".

A producer with old metadata can also use the old count for some minutes after a change. The dates show which it
was.

## Names that cannot be told apart

With some partition counts two candidates always agree. For a power of two, `fnv1a-mask` and `fnv1a-unsigned` do.
The output then says "gives the same partitions here".

Three combinations are tried although no client is known to ship them: `crc32-mask`, `murmur2-unsigned` and
`murmur2-abs`. Without them, a home-made partitioner of that kind would look like murmur2 or crc32 with many
unexplained keys.

## kafkajs-legacy

kafkajs 1 computed murmur2 with JavaScript numbers. They are 64-bit floats, so large products are rounded, and the
result differs from murmur2 for most keys. partitionproof repeats the same rounding.
