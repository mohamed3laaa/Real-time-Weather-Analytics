import json
from collections import Counter

from kafka import KafkaConsumer
from kafka import TopicPartition


KAFKA_SERVER = "localhost:9092"

TOPICS = {
    "weather_raw": 7200,
    "air_quality_raw": 7200
}


def validate_topic(topic, expected_count):

    print(f"\n{'=' * 50}")
    print(f"Validating Topic: {topic}")
    print(f"{'=' * 50}")

    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_SERVER,
        enable_auto_commit=False,
        consumer_timeout_ms=30000,
        value_deserializer=lambda data: json.loads(
            data.decode("utf-8")
        )
    )

    # Assign Partition 0 manually
    partition = TopicPartition(topic, 0)
    consumer.assign([partition])

    # Read from the beginning
    consumer.seek_to_beginning(partition)

    records = []

    # Read all messages
    for message in consumer:
        records.append(message.value)

    consumer.close()

    # 1. Total Records
    total_records = len(records)

    print(f"\nTotal Records: {total_records}")
    print(f"Expected Records: {expected_count}")

    print(
        "Count Check:",
        "PASS" if total_records == expected_count else "FAIL"
    )

    if not records:
        print("No records found!")
        return

    # 2. First and Last Event Time
    timestamps = [
        record["event_time"]
        for record in records
    ]

    print(f"\nFirst Event Time: {timestamps[0]}")
    print(f"Last Event Time: {timestamps[-1]}")

    # 3. Chronological Ordering
    chronological = all(
        timestamps[i] <= timestamps[i + 1]
        for i in range(len(timestamps) - 1)
    )

    print(
        "\nChronological Order:",
        "PASS" if chronological else "FAIL"
    )

    # 4. Duplicate Records
    record_keys = [
        (record["city"], record["event_time"])
        for record in records
    ]

    key_counts = Counter(record_keys)

    duplicates = sum(
        count - 1
        for count in key_counts.values()
        if count > 1
    )

    print(f"\nDuplicate Records: {duplicates}")

    print(
        "Duplicate Check:",
        "PASS" if duplicates == 0 else "FAIL"
    )

    # 5. Unique Cities
    cities = set(
        record["city"]
        for record in records
    )

    print(f"\nUnique Cities: {len(cities)}")
    print("Cities:", sorted(cities))

    print(f"\nValidation Finished: {topic}")


def main():

    for topic, expected_count in TOPICS.items():
        validate_topic(topic, expected_count)


if __name__ == "__main__":
    main()