# Changelog

## 0.1.0 (24 December 2026)

First version.

- Names the partitioners and partition counts that explain an exported topic: murmur2, CRC32, FNV-1a and the old
  kafkajs hash.
- Lists keys that are in more than one partition, and which partitioner explains each place.
- `--plan` lists the keys that would move with more partitions.
- `--plan` refuses when two known partitioners fit today but differ at the new count.
- Gives no name when a plain rule on numbered keys, such as `id % 4`, explains the topic as well as a hash.
- `--json` for scripts. Exit codes 0, 1, 2 and 3.
