# Engineering journal

Decisions, rejected approaches and evidence for version 0.1.0, 24 December 2026.

## 1. Is there room for this tool?

- 17 searches of GitHub repositories, with separate words such as `kafka partitioner mismatch`, `kafka murmur2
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
- That mock answers the first request of Java clients from 2.4 on with a wrong throttle time, so they wait for 19
  minutes. The Java records were therefore written by version 2.3.1. The partitioner code of 4.1.0 is covered by
  the vectors.
- kcat, built from its master branch, exported the same topics. Its files had the same records as those of
  `examples/export.py`, including null keys and a key with a newline.

## 4. Decisions

- **The partition count must be given.** The highest partition in an export is only a lower limit. A wrong guess
  would name a count that never existed.
- **The problem code is 3, not 1.** Python exits with 1 when it crashes, even before the program can handle it.
- **One input format, with lengths.** Line-based and JSON exports damage keys that hold newlines or other bytes.
- **No connection to Kafka.** It would bring a dependency, credentials and a risk to a live cluster.

## 5. Left out

Comparing two topics for a join (run it on both and compare the names), key encodings, other clients' own hashes,
and repair.
