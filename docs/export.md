# The export format

One record after another, for one topic:

```
partition timestamp key-length key
```

- `timestamp` is in milliseconds since 1970. `-1` means unknown.
- `key-length` is in bytes. `-1` means a null key, `0` an empty one.
- The key follows as raw bytes, then a newline.

The length comes first, so a key may hold any bytes, newlines too. A file that is cut off, or whose lengths are
wrong, is refused with exit code 2.

This kcat format string writes it:

```sh
kcat -C -e -q -b localhost:9092 -t orders -f '%p %T %K %k\n' > orders.txt
```

- Do not add `-Z`. It writes the word `NULL` for a null key, and the lengths no longer match.
- Do not add `-s key=...`. It turns the key into text, and only the original bytes can be hashed.
- `kcat -J` is not accepted. JSON text cannot hold a key that is not UTF-8.

`examples/export.py` writes the same format with confluent-kafka for Python. Both were run against the same topics
and gave the same records.

## Large topics

You do not need every record to name the partitioner: some hundred different keys are enough. You do need every
record to find all keys that are in more than one partition. `kcat ... -o -10000` exports the last 10,000 records
of each partition. partitionproof keeps every different key in memory: a made-up export of
a million records with 432,106 different keys took 13 seconds and 340 MB on a busy laptop.

The export contains your keys, and so does the output. Look at them before you share either.
