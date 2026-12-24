# Examples

| File | What it is |
|---|---|
| `orders.txt` | 12 partitions. A Java producer, joined on 14 December by a Python one that uses the defaults. |
| `payments.txt` | 12 partitions, the Java producer only. |
| `export.py` | Exports the keys of a topic with confluent-kafka. |

Real clients wrote both topics to a mock broker and chose the partitions. The customers and the timestamps are made
up. See `tools/demo/record.py`.
