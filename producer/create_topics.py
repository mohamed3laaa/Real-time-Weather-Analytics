from kafka.admin import KafkaAdminClient, NewTopic


# Connect to Kafka

admin = KafkaAdminClient(
    bootstrap_servers="localhost:9092",
    client_id="weather_analytics_admin"
)


# Define Kafka Topics

topics = [
    NewTopic(
        name="weather_raw",
        num_partitions=1,
        replication_factor=1
    ),

    NewTopic(
        name="air_quality_raw",
        num_partitions=1,
        replication_factor=1
    )
]


# Create Topics

admin.create_topics(
    new_topics=topics,
    validate_only=False
)


print("Kafka Topics Created Successfully!")


admin.close()