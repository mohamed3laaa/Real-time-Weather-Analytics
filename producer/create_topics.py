
from kafka.admin import KafkaAdminClient, NewTopic


KAFKA_SERVER = "localhost:9092"

TOPIC_NAMES = [
    "weather_raw",
    "air_quality_raw",
    "weather_processed",
    "air_quality_processed",
]

PARTITIONS = 1
REPLICATION_FACTOR = 1


def main():
    admin = KafkaAdminClient(
        bootstrap_servers=KAFKA_SERVER,
        client_id="weather_analytics_admin",
    )

    try:
        existing_topics = set(admin.list_topics())

        topics_to_create = [
            NewTopic(
                name=topic_name,
                num_partitions=PARTITIONS,
                replication_factor=REPLICATION_FACTOR,
            )
            for topic_name in TOPIC_NAMES
            if topic_name not in existing_topics
        ]

        if topics_to_create:
            admin.create_topics(
                new_topics=topics_to_create,
                validate_only=False,
            )

        final_topics = set(admin.list_topics())
        missing_topics = set(TOPIC_NAMES) - final_topics

        if missing_topics:
            raise RuntimeError(
                f"Failed to create topics: {sorted(missing_topics)}"
            )

        for topic_name in TOPIC_NAMES:
            status = (
                "created"
                if topic_name not in existing_topics
                else "already exists"
            )
            print(f"{topic_name}: {status}")

        print("\nAll required Kafka topics are ready.")

    finally:
        admin.close()


if __name__ == "__main__":
    main()
