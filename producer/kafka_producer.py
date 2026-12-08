import json
import time
from pathlib import Path

from kafka import KafkaProducer


# Project Directory

BASE_DIR = Path(__file__).resolve().parent.parent


# Dataset Paths

WEATHER_FILE = BASE_DIR / "data/dirty/weather/weather_data.json"

AIR_QUALITY_FILE = BASE_DIR / "data/dirty/air_quality/air_quality_data.json"


# Kafka Configuration

KAFKA_SERVER = "localhost:9092"

WEATHER_TOPIC = "weather_raw"

AIR_QUALITY_TOPIC = "air_quality_raw"


# Replay Configuration

REPLAY_DELAY = 0.01


# Create Kafka Producer

producer = KafkaProducer(

    bootstrap_servers=KAFKA_SERVER,

    # Convert dictionary to JSON and encode to bytes
    value_serializer=lambda data: json.dumps(data).encode("utf-8"),

    acks="all",

    retries=5
)


# Load JSON Data

def load_data(file_path):

    with open(file_path, "r", encoding="utf-8") as file:

        data = json.load(file)

    return data


# Sort Records by Event Time

def sort_records(data):

    return sorted(

        data,

        key=lambda record: (
            record["event_time"].replace(" ", "T"),
            record["city"] or ""
        )

    )


# Send Data to Kafka

def send_data(data, topic):

    success_count = 0

    for record in data:

        future = producer.send(topic, value=record)

        # Wait for broker acknowledgment
        future.get(timeout=30)

        success_count += 1

        time.sleep(REPLAY_DELAY)

    producer.flush()

    print(f"Successfully sent {success_count} records to {topic}")


# Main Function

def main():

    print("Loading Weather Data...")

    weather_data = load_data(WEATHER_FILE)


    print("Loading Air Quality Data...")

    air_quality_data = load_data(AIR_QUALITY_FILE)


    # Sort Records Chronologically

    weather_data = sort_records(weather_data)

    air_quality_data = sort_records(air_quality_data)


    print("\nStarting Weather Streaming...")

    send_data(weather_data, WEATHER_TOPIC)


    print("\nStarting Air Quality Streaming...")

    send_data(air_quality_data, AIR_QUALITY_TOPIC)


    print("\nAll Data Sent Successfully!")


if __name__ == "__main__":

    try:

        main()

    finally:

        producer.close()