
import json
from collections import defaultdict

from kafka import KafkaConsumer, TopicPartition


BOOTSTRAP_SERVERS = "localhost:9092"

TOPICS = [
    "weather_processed",
    "air_quality_processed",
]


def check_topic(topic):
    consumer = KafkaConsumer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=None,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )

    partitions = [
        TopicPartition(topic, p)
        for p in consumer.partitions_for_topic(topic)
    ]

    consumer.assign(partitions)

    end_offsets = consumer.end_offsets(partitions)
    consumer.seek_to_beginning(*partitions)

    records_count = 0
    invalid_count = 0

    first_record_by_key = {}
    duplicate_count = 0
    conflicting_count = 0

    while any(
        consumer.position(tp) < end_offsets[tp]
        for tp in partitions
    ):
        batches = consumer.poll(timeout_ms=1000)

        for messages in batches.values():
            for message in messages:
                records_count += 1

                try:
                    record = json.loads(message.value.decode("utf-8"))

                    key = (
                        record["city"],
                        record["event_time"],
                    )

                    normalized_record = json.dumps(
                        record,
                        sort_keys=True,
                    )

                    if key in first_record_by_key:
                        duplicate_count += 1

                        if first_record_by_key[key] != normalized_record:
                            conflicting_count += 1
                    else:
                        first_record_by_key[key] = normalized_record

                except (ValueError, KeyError, TypeError):
                    invalid_count += 1

    consumer.close()

    unique_count = len(first_record_by_key)

    print(f"\nTopic: {topic}")
    print(f"Total messages: {records_count}")
    print(f"Unique city + event_time: {unique_count}")
    print(f"Duplicate occurrences: {duplicate_count}")
    print(f"Conflicting duplicate occurrences: {conflicting_count}")
    print(f"Invalid records: {invalid_count}")


if __name__ == "__main__":
    for topic in TOPICS:
        check_topic(topic)
