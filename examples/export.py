"""Exports the keys of a topic for partitionproof, without the values.

    pip install confluent-kafka
    python export.py localhost:9092 orders > orders.txt

It joins no consumer group and commits nothing. For a cluster with a login, add its settings to CONFIG.
"""

import sys

from confluent_kafka import Consumer, KafkaException, TopicPartition

CONFIG = {"group.id": "partitionproof-export", "enable.auto.commit": False, "auto.offset.reset": "error"}


def main(servers: str, topic: str) -> None:
    consumer = Consumer({**CONFIG, "bootstrap.servers": servers})
    known = consumer.list_topics(topic, timeout=10).topics[topic]
    if known.error or not known.partitions:
        raise SystemExit(f"cannot read topic: {known.error or 'it has no partitions'}")
    print(f"{topic} has {len(known.partitions)} partitions", file=sys.stderr)
    for number in known.partitions:
        partition = TopicPartition(topic, number)
        start, end = consumer.get_watermark_offsets(partition, timeout=10)
        if start == end:
            continue
        partition.offset = start
        consumer.assign([partition])
        # The position also moves over offsets that hold no record, such as compacted ones.
        while consumer.position([partition])[0].offset < end:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            if message.offset() >= end:
                break
            key = message.key()
            length = -1 if key is None else len(key)
            header = f"{number} {message.timestamp()[1]} {length} ".encode()
            sys.stdout.buffer.write(header + (key or b"") + b"\n")
    consumer.close()


if __name__ == "__main__":
    main(*sys.argv[1:])
