# 🌦️ Real-Time Weather Analytics

A Big Data project that collects, processes, and analyzes weather and air quality data using Apache Kafka, Apache NiFi, Apache Spark Structured Streaming, and MariaDB.

## 📌 Project Overview

The system processes weather and air quality records for 10 cities. It uses an offline dataset replay approach to simulate streaming data, allowing the pipeline to be demonstrated and tested without depending on a live internet connection during execution.

The project analyzes weather measurements such as temperature, humidity, wind speed, wind direction, atmospheric pressure, and precipitation, in addition to air quality measurements such as PM10, PM2.5, ozone, nitrogen dioxide, and US AQI.

## 🎯 Project Objectives

- Collect and prepare weather and air quality datasets.
- Publish raw records to Apache Kafka.
- Use Apache NiFi to consume, validate, and transform incoming records.
- Publish transformed records to Kafka processed topics.
- Use Apache Spark Structured Streaming to process the transformed data.
- Calculate daily analytical metrics for each city.
- Store analytical results in MariaDB.

## 🏗️ System Architecture

```text
       Weather & Air Quality Dataset
                    |
                    v
             Python Producer
                    |
                    v
               Apache Kafka
                Raw Topics
                    |
                    v
                Apache NiFi
              Validation & ETL
                    |
                    v
               Apache Kafka
             Processed Topics
                    |
                    v
        Apache Spark Structured Streaming
             Daily Analytics
                    |
                    v
                 MariaDB
             Analytics Tables
```

## 🛠️ Technologies Used

| Technology | Purpose |
|---|---|
| Python | Dataset preparation and Kafka producer |
| Apache Kafka 4.3.2 | Data ingestion and message streaming |
| Apache NiFi 2.12.0 | Data validation and ETL |
| Apache Spark 4.2.1 | Streaming analytics and processing |
| MariaDB | Storing analytical results |
| Docker Compose | Running Kafka, NiFi, and Spark |
| XAMPP | Running MariaDB locally |
| Git & GitHub | Version control and collaboration |

## 📊 Dataset

The project uses historical hourly weather and air quality data from the Open-Meteo APIs.

### Cities

The dataset covers 10 cities:

- Cairo, Egypt
- Alexandria, Egypt
- Riyadh, Saudi Arabia
- Dubai, UAE
- Madrid, Spain
- London, UK
- Paris, France
- Berlin, Germany
- Singapore, Singapore
- New York, USA

### Dataset Period

- Start date: 2026-10-20
- End date: 2026-11-18
- Frequency: Hourly
- Weather records: 7,200
- Air quality records: 7,200
- Total records: 14,400

### Weather Variables

- Temperature
- Relative humidity
- Apparent temperature
- Precipitation
- Weather code
- Atmospheric pressure
- Wind speed
- Wind direction
- Wind gusts

### Air Quality Variables

- PM10
- PM2.5
- Nitrogen dioxide (NO2)
- Ozone (O3)
- US Air Quality Index (US AQI)

The dataset files are stored locally and excluded from GitHub through `.gitignore`.

## 📬 Kafka Topics

The pipeline uses four Kafka topics:

| Topic | Description |
|---|---|
| `weather_raw` | Raw weather records |
| `air_quality_raw` | Raw air quality records |
| `weather_processed` | Validated and transformed weather records |
| `air_quality_processed` | Validated and transformed air quality records |

The topic creation script is:

```bash
python producer/create_topics.py
```

It checks for the required topics and creates any missing topics.

## 🔄 Apache NiFi ETL

Apache NiFi consumes messages from the raw Kafka topics and performs validation and transformation.

### Weather Flow

```text
ConsumeKafka
     |
     v
ValidateRecord
     |
     v
UpdateAttribute
     |
     v
JoltTransformRecord
     |
     v
PublishKafka
     |
     v
weather_processed
```

### Air Quality Flow

```text
ConsumeKafka
     |
     v
ValidateRecord
     |
     v
UpdateAttribute
     |
     v
QueryRecord
     |
     v
JoltTransformRecord
     |
     v
PublishKafka
     |
     v
air_quality_processed
```

The air quality flow also handles missing PM10 values and tracks their availability using `pm10_status`.

## ⚡ Apache Spark Streaming

Spark Structured Streaming consumes the processed Kafka topics:

- `weather_processed`
- `air_quality_processed`

The application parses JSON records, validates required fields, converts timestamps, and performs daily aggregations for each city.

### Weather Analytics

- Average, maximum, and minimum temperature
- Average humidity
- Average apparent temperature
- Average and maximum wind speed
- Maximum wind gust
- Average atmospheric pressure
- Total precipitation
- Rainy hours
- Dominant wind direction
- Dominant weather code
- Record count

### Air Quality Analytics

- Average and maximum PM10
- Average and maximum PM2.5
- Average and maximum nitrogen dioxide
- Average and maximum ozone
- Average and maximum US AQI
- Record count
- PM10 available record count

Spark uses checkpoints to maintain streaming progress.

## 🗄️ Database

The project uses MariaDB running locally through XAMPP.

Database name:

```text
weather_db
```

Analytics tables:

| Table | Description |
|---|---|
| `weather_analytics` | Daily weather analytics per city |
| `air_quality_analytics` | Daily air quality analytics per city |

Spark connects to MariaDB through the JDBC URL:

```text
jdbc:mariadb://host.docker.internal:3306/weather_db?useSSL=false
```

## ⚙️ Environment Setup

### Prerequisites

- Docker Desktop
- Python
- Git
- XAMPP with MariaDB
- Java is provided inside the Spark Docker image.

### 1. Clone the Repository

```bash
git clone https://github.com/mohamed3laaa/Real-time-Weather-Analytics.git
```

### 2. Navigate to the Project

```bash
cd Real-time-Weather-Analytics
```

### 3. Install Python Dependencies

```bash
pip install requests kafka-python
```

### 4. Start Docker Services

```bash
docker compose up -d
```

Check running containers:

```bash
docker compose ps
```

### 5. Access the Services

| Service | URL |
|---|---|
| NiFi | https://localhost:8443/nifi/ |
| Spark UI | http://localhost:4040 |
| phpMyAdmin | http://localhost/phpmyadmin/ |

NiFi credentials are configured in `docker-compose.yml`.

### 6. Prepare the Dataset

Run:

```bash
python producer/download_dataset.py
```

This downloads the weather and air quality data and saves the JSON files under:

```text
data/
├── raw/
│   ├── weather/
│   │   └── weather_data.json
│   └── air_quality/
│       └── air_quality_data.json
```

Validate the dataset:

```bash
python producer/validate_dataset.py
```

### 7. Create Kafka Topics

```bash
python producer/create_topics.py
```

### 8. Configure and Start NiFi

Open the NiFi web interface, configure the weather and air quality ETL flows, and start both process groups.

### 9. Start Spark Streaming

Run the following command from the project root in PowerShell:

```powershell
docker exec spark /opt/spark/bin/spark-submit --master "local[*]" --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,org.mariadb.jdbc:mariadb-java-client:3.5.11 /opt/spark/work-dir/weather_streaming.py
```

### 10. Publish Dataset Records to Kafka

```bash
python producer/kafka_producer.py
```

The producer publishes the weather and air quality records to their respective raw Kafka topics.

## 📁 Project Structure

```text
Real-Time-Weather-Analytics/
│
├── producer/
│   ├── create_topics.py
│   ├── download_dataset.py
│   ├── kafka_producer.py
│   ├── validate_dataset.py
│   ├── validate_kafka.py
│   └── check_processed_duplicates.py
│
├── spark/
│   └── weather_streaming.py
│
├── docker-compose.yml
├── README.md
└── .gitignore
```

Dataset files and Spark checkpoints are excluded from version control.

## 🚧 Project Status

- [x] Docker environment setup
- [x] Kafka setup and raw topic creation
- [x] Historical weather and air quality dataset preparation
- [x] Python Kafka producer
- [x] NiFi ETL flows
- [x] Processed Kafka topics
- [x] Spark Structured Streaming implementation
- [x] MariaDB connectivity
- [x] Daily analytics implementation
- [ ] Final end-to-end validation
- [ ] Final documentation and presentation

## 👥 Team

Developed as a university Big Data course project.

---

**Built with Apache Kafka, Apache NiFi, Apache Spark, Python, and MariaDB.**