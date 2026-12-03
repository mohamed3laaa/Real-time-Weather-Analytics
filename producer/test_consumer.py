import json

from kafka import KafkaConsumer


# Kafka Configuration

KAFKA_SERVER = "localhost:9092"

TOPICS = [
    "weather_raw",
    "air_quality_raw"
]


# Test Kafka Consumer

for topic in TOPICS:

    print(f"\nReading from: {topic}")

    consumer = KafkaConsumer(
        topic,

        bootstrap_servers=KAFKA_SERVER,

        auto_offset_reset="earliest",

        enable_auto_commit=False,

        consumer_timeout_ms=10000,

        value_deserializer=lambda data: json.loads(data.decode("utf-8"))
    )

    count = 0

    for message in consumer:

        print(message.value)

        count += 1

        if count == 5:
            break

    print(f"Received {count} messages from {topic}")

    consumer.close()