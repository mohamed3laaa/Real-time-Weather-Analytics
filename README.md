# 🌦️ Real-Time Weather Analytics

A Big Data project designed to collect, process, and analyze real-time weather and air quality data using modern Big Data technologies.

## 📌 Project Overview

Real-Time Weather Analytics aims to build a real-time data processing pipeline that collects weather and air quality information, performs ETL operations, applies streaming analytics, and stores the processed results in a database.

The project focuses on analyzing:
- Temperature
- Humidity
- Wind Speed and Direction
- Atmospheric Pressure
- Precipitation
- Air Quality (PM2.5, PM10, O3, NO2)

## 🎯 Project Objectives

- Collect real-time weather and air quality data.
- Build a streaming data pipeline using Apache Kafka.
- Perform data extraction, transformation, and loading (ETL) using Apache NiFi.
- Process and analyze streaming data using Apache Spark.
- Store processed data and analytical results in PostgreSQL.
- Gain practical experience with Big Data technologies and distributed data processing.

## 🏗️ System Architecture

The project follows this data processing pipeline:

```text
       Weather & Air Quality APIs
                  |
                  v
           Python Producer
                  |
                  v
             Apache Kafka
              (Raw Topics)
                  |
                  v
              Apache NiFi
             (ETL Process)
                  |
                  v
             Apache Kafka
           (Processed Topics)
                  |
                  v
         Apache Spark Streaming
          (Real-Time Analytics)
                  |
                  v
              PostgreSQL
               (Database)
```

## 🛠️ Technologies Used

| Technology | Purpose |
|---|---|
| Apache Kafka | Real-time data ingestion and streaming |
| Apache NiFi | Data integration and ETL processing |
| Apache Spark | Real-time data processing and analytics |
| PostgreSQL | Storing processed data and analytical results |
| Python | Data collection and producer implementation |
| Docker | Containerization and environment management |
| Git & GitHub | Version control and team collaboration |

## ⚙️ Environment Setup

The project uses Docker Compose to manage the required services.

### Prerequisites

- Docker Desktop
- Git
- Windows, Linux, or macOS

### 1. Clone the Repository

```bash
git clone https://github.com/mohamed3laaa/Real-time-Weather-Analytics.git
```

### 2. Navigate to the Project Directory

```bash
cd Real-time-Weather-Analytics
```

### 3. Start the Services

```bash
docker compose up -d
```

### 4. Check Running Containers

```bash
docker compose ps
```

### 5. Stop the Services

```bash
docker compose stop
```

## 🐳 Docker Services

| Service | Version | Port |
|---|---|---|
| Apache Kafka | 4.3.2 | 9092 |
| Apache NiFi | 2.12.0 | 8443 |
| Apache Spark | 4.3.0 | 4040 |
| PostgreSQL | 18 | 5432 |

## 📊 Planned Analytics

The project will perform several analytical operations, including:

- Temperature trends and average temperature over time.
- Humidity monitoring.
- Wind speed, direction, and gust analysis.
- Atmospheric pressure monitoring.
- Precipitation analysis.
- Air quality monitoring and pollutant analysis.

## 📁 Project Structure

The repository structure will evolve as development progresses.

```text
Real-Time-Weather-Analytics/
│
├── docker-compose.yml
├── README.md
├── .gitignore
│
├── producer/
│
├── nifi/
│
├── spark/
│
├── database/
│
└── docs/
```

## 👥 Team

Developed by a team of 6–7 students as part of a Big Data course project.

## 🚧 Project Status

**Currently in Development**

- [x] Initial project setup
- [x] Docker environment configuration
- [x] Kafka setup
- [x] NiFi setup
- [x] Spark setup
- [x] PostgreSQL setup
- [ ] Weather and Air Quality API integration
- [ ] Python Data Producer
- [ ] Kafka Topics configuration
- [ ] NiFi ETL pipeline
- [ ] Spark Streaming implementation
- [ ] Real-time analytics
- [ ] PostgreSQL integration
- [ ] End-to-End testing

---

**Built with Apache Kafka, Apache NiFi, Apache Spark, and PostgreSQL.**