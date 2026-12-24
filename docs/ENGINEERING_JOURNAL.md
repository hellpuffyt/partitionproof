# Engineering journal

Decisions, rejected approaches and evidence for version 0.1.0, 24 December 2026.

## 1. Is there room for this tool?

- 18 searches of GitHub repositories, with separate words such as `kafka partitioner mismatch`, `kafka murmur2
  crc32` and `kafka copartition`. The nearest results compute the hash of one key, or study skew on generated
  keys. None infers a partitioner. PyPI has no package named partitionproof.
- The feature lists of AKHQ, Kafbat UI and Redpanda Console were read. None names such a check. Kafbat's
  `TopicAnalysisStats.java` estimates the number of unique keys per partition, which is the nearest thing.
- Two web searches found the fault explained often and no detector. Commercial consoles were not tried.

The fault is real and quiet. People who report it get few reactions, and most teams will need this once.

## 2. Can the partitioner be named at all?

This was the riskiest assumption, so it was tested before anything else, with 351 keys written to one topic by
three real partitioners: all three were named and no key was left over. In simulated topics (100 runs each):

| Case | Result |
|---|---|
| 10 keys, 6 or 12 partitions | right in 100 of 100 |
| 5 keys, 6 or 12 partitions | no answer in 100 of 100 |
| 20 keys, 2 partitions | no answer in 100 of 100 |
| 200 keys at random, or all in one partition | never a name |
| grown from 6 to 12, 5 to 12 or 6 to 9 | both counts named in 30 of 30 |

An earlier estimate of "two keys are usually enough" asked only whether the other candidates were contradicted. It
did not ask whether the match itself could be luck, for example because the producer sets the partition.

The same test showed a limit. Of the three writers, the first one named was given 179 keys although it had written
151: the others fit it by chance. So the output separates "only this one explains" from "writer unknown".

## 3. Where the test data comes from

- `tests/vectors.json`: 121 keys, 6 partition counts and 18 partitioners, answered by the clients' own code.
- `examples/` and `tests/mixed.*`: written by Kafka's Java producer, confluent-kafka and kafkajs to the mock
  cluster inside librdkafka, on 127.0.0.1. The timestamps are made up.
- Java clients 4.1.0, 3.9.1 and 3.8.1 could not write to that mock. Their log shows that they read a throttle time
  of 1,179,648 ms from its answer to their first request, and then found no usable broker. Version 2.3.1 worked, so
  it wrote the Java records. The partitioner code of 4.1.0 is covered by the vectors.
- kcat, built from its master branch, exported the same topics. Its files had the same records as those of
  `examples/export.py`, including null keys and a key with a newline.
- `examples/export.py` stops at the end of each partition, or at the end it saw when it started. The mock has no
  compacted or transactional topics, so those were not tried.

## 4. Decisions

- **The partition count must be given.** The highest partition in an export is only a lower limit. A wrong guess
  would name a count that never existed.
- **The problem code is 3, not 1.** Python exits with 1 when it crashes, even before the program can handle it.
- **One input format, with lengths.** Line-based and JSON exports damage keys that hold newlines or other bytes.
- **No connection to Kafka.** It would bring a dependency, credentials and a risk to a live cluster.

## 5. Test results

On macOS 27 on Apple silicon, `pytest` in a fresh clone of commit d5cf316: 104 passed, which is 85 tests of the program and 19 runs
of the fault suite (18 faults, each caught, and one unbroken copy). Run with Python 3.10 and 3.14.

The first run of the fault suite found three gaps in the tests. A record without its last newline and the counts per
partitioner were not checked, and one condition in the search made no difference, so it was removed.

Not run yet: Linux, and CI on GitHub.

## 6. Independent review, first round

The review of commit d5cf316 confirmed the hashes, the parser and the bound for unrelated keys. It found:

- `--plan` used the first of several partitioners that agree today, even when they differ at the new count. Wrong for
  190 of 400 keys in its example. The plan is now refused, or states its assumption when only a variant without a
  known client differs.
- Sequential binary integers placed by a rule such as `(id + 1) % 2` were named fnv1a. Plain rules on the number are
  now tried too. `docs/how-it-works.md` has the measurements.
- `--plan` counted every key that was already split as moving: 303 of 400 instead of 206. It now compares the
  partition of new records today with the one after the change.
- "These date from before it grew" was a guess. The output now names three possible causes.
- Closed standard output gave a traceback, and a full disk was reported as an unreadable export.

Every new test failed before its fix. A first version of the number rule was too wide: it also took away 92 correct
names, because knowing whether a partition is odd or even does not explain the partition.

After these fixes, commit 2f3f336 was tested in two fresh clones on macOS, one with Python 3.10 and one with 3.14. In
each, all 122 tests of the program and all 27 runs of the fault suite passed (26 faults and one unbroken copy).

The second review found that a wrong name is still possible: ids placed by `(id >> 2) % 2` are named crc32. This is
documented as a limit.

## 7. Left out

Comparing two topics for a join (run it on both and compare the names), key encodings, other clients' own hashes,
and repair.
