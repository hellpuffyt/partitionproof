# partitionproof

Two services write the same key to one Kafka topic, their clients hash it differently, and it lands in two
partitions without any error.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/mixed-dark.png">
  <img src="docs/images/mixed-light.png" width="700" alt="partitionproof orders.txt --partitions 12 --show 3 prints: Found 2 partitioners: murmur2, crc32. 91 of 298 keys in more than one partition. murmur2 is the default of the Java client and was seen from 1 December. crc32 is the default of librdkafka and was seen from 14 December. Then it lists customer-9088 in partitions 0 and 10, and more keys.">
</picture>

Then Kafka no longer keeps that key's records in order, and joins miss some of them.

partitionproof reads the keys and partitions of records that are already in the topic. It names the
partitioners that explain them, lists every key that is in more than one partition, and shows which keys
would move if you add partitions. It never talks to Kafka: you give it an exported file.

## Install

You need Python 3.10 or later on macOS or Linux. There are no other dependencies. The package is not on PyPI.

```sh
git clone https://github.com/hellpuffyt/partitionproof.git
cd partitionproof
python3 -m venv .venv
. .venv/bin/activate
pip install .
```

## 60-second example

`examples/orders.txt` was written by two real clients, a Java and a Python one:

```sh
partitionproof examples/orders.txt --partitions 12
```

For your own topic, export the keys with [kcat](https://github.com/edenhill/kcat) and give the topic's
current number of partitions, which `kcat -L -b localhost:9092 -t orders` prints:

```sh
kcat -C -e -q -b localhost:9092 -t orders -f '%p %T %K %k\n' > orders.txt
partitionproof orders.txt --partitions 12
```

**The export and the output contain your keys.** Keys can be personal data, such as customer numbers or e-mail
addresses. Look before you share either. The values are not exported.

Without kcat, use [examples/export.py](examples/export.py);
[docs/export.md](docs/export.md) describes the format.

Before you add partitions, ask what will move. New records of these keys go to another partition than today,
while their old records stay where they are:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/plan-dark.png">
  <img src="docs/images/plan-light.png" width="700" alt="partitionproof payments.txt --partitions 12 --plan 24 prints: Found murmur2. 0 of 279 keys in more than one partition. With 24 partitions, new records of 145 of 279 keys (52.0 %) go to another partition than now, followed by the first keys with their partition today and then.">
</picture>

| Option | Meaning |
|---|---|
| `--partitions N` | How many partitions the topic has now. Required: an export cannot show an empty partition. |
| `--plan N` | Also list the keys that would move with N partitions. |
| `--show K` | Keys to print in each list. The default is 5. |
| `--json` | Everything as one JSON object, with all keys. |

| Exit code | Meaning |
|---|---|
| 0 | One partitioner, with the current partition count, explains every record with a key. |
| 1 | partitionproof itself failed. This is never a finding. |
| 2 | No answer: bad input, too few keys, or no known partitioner fits. |
| 3 | Problem found: keys in more than one partition, or placements that one partitioner does not explain. |

## How it works

A client computes `hash(key) % partitions`. partitionproof computes this for each hash it knows and for every
partition count up to today's, and compares the result with where each key really is. `murmur2 % 12` in the
output means murmur2 with 12 partitions.

With 12 partitions, one key fits a wrong partitioner by luck once in 12 times, but ten keys almost never do. A
name is given only if luck would explain the match less than once in a million, counting every combination tried.
That takes 24 different keys with 2 partitions, 10 with 6 and 8 with 12. With fewer keys it gives no name.

This holds when the partitions have nothing to do with the hash. A producer that spreads numbered keys by a rule
of its own, such as `id % 4`, can imitate a hash. So if a plain rule on the number explains the placements as
well, no hash is named.

| Name | Used by |
|---|---|
| `murmur2` | Java client, kafkajs 2 and franz-go by default; `murmur2_random` in librdkafka |
| `crc32` | librdkafka by default, so also confluent-kafka for Python, .NET and Go |
| `fnv1a` | Sarama by default; `Hash` in kafka-go; `fnv1a_random` in librdkafka |
| `kafkajs-legacy` | kafkajs 1 by default; `LegacyPartitioner` in kafkajs 2 |
| `fnv1a-mask`, `fnv1a-unsigned`, `crc32-abs` | Options of Sarama, kafka-go and franz-go |

[docs/how-it-works.md](docs/how-it-works.md) has the details.

## What it does not do

- **It names a hash, not a service.** Java and franz-go give the same answer. The dates help you find the
  service.
- **It cannot name the writer of every record.** With 12 partitions, one key in 12 fits both hashes. Such
  records are counted as "writer unknown".
- **Records without a key prove nothing**, because clients spread them freely. Empty keys are left out too:
  librdkafka places them at random by default. Both are only counted.
- **It cannot name a custom partitioner**, or a producer that sets the partition itself. Those records are
  reported as unexplained. If a custom partitioner uses one of these hashes in its own way, part of its records
  can fit a name.
- **It sees only what is still in the topic.** Records that were deleted or compacted away are gone.
- **It sees bytes.** The number 42 as text and as four bytes are two different keys.
- **Binary keys with a running number are the hard case.** Sarama's FNV-1a and a rule such as `id % 4` can place
  them alike, above all with 2, 4, 8 or 16 partitions. The tool then gives no answer, even if it was Sarama. A
  wrong name is still possible, mostly FNV-1a, or CRC32 with 2 partitions. This happens when the rule uses other bits
  of the number, such as `(id >> 2) % 2`, or when the number is packed in a way the tool does not recognise, such as
  an Avro key.
- **It cannot plan when two clients fit.** If known partitioners agree today but not at the new count, `--plan`
  refuses and names them. If only a variant that no client ships differs, it says for how many keys.
- **It repairs nothing.** To fix a topic, set one partitioner in every producer, then copy the records to a new
  topic.
- **It was not tested against an Apache Kafka broker.** The producers and consumers in the tests are real; the
  broker was the mock cluster that is part of librdkafka. No topic from production was used.

## Comparison with neighbours

Checked on 24 December 2026.

| Tool | What it does | Difference |
|---|---|---|
| [Kafbat UI](https://github.com/kafbat/kafka-ui) | Browses messages; its topic analysis estimates the number of unique keys in each partition | Does not say which keys are in two partitions, or why. |
| [AKHQ](https://akhq.io/), [Redpanda Console](https://github.com/redpanda-data/console) | Browse topics, show partitions and lag | Their feature lists name no check of key placement. |
| [murmur2](https://github.com/thimmwork/murmur2), [murmur2-partitioner](https://github.com/vuza/murmur2-partitioner) | Compute the hash or partition of one key | You must already know which hash was used. |
| [key_distribution_analyzer](https://github.com/j3-signalroom/kafka_cluster-topic-key_distribution_analyzer-tool) | Compares partitioning strategies on generated keys, to find skew | Does not identify who wrote an existing topic. |
| [Confluent's article](https://www.confluent.io/blog/standardized-hashing-across-java-and-non-java-producers/) | Explains the fault and how to set `partitioner` | Not a tool. Read it to fix the producers. |

If you suspect one key and know both clients, reading that key in kcat is faster than installing this.

## Tests

```sh
pip install -e '.[dev]'
pytest
```

- 13,068 placements are compared with the answers of the clients' own code: Apache Kafka, librdkafka, kafkajs,
  Sarama, kafka-go and franz-go. [tools/vectors](tools/vectors/README.md) makes them again.
- Topics written by real clients, where it is known who wrote which key.
- Healthy topics with one record moved, too few keys, random placement, grown topics, damaged files and hostile
  keys.
- `tests/test_faults.py` breaks the program in 26 ways and checks that the other tests notice each one.

## Licence

[MIT](LICENSE)
