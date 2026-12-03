# Producer Module

## Overview

The Producer module is responsible for collecting, preparing, and validating historical weather and air quality data for the Real-Time Weather Analytics project.

The data is collected from the Open-Meteo APIs and stored locally in JSON format before being sent to Kafka in the next stage.

## Data Sources

We use two Open-Meteo APIs:

- **Weather API:** Collects historical weather measurements.
- **Air Quality API:** Collects historical air pollution measurements.

## Dataset Configuration

- Number of cities: 10
- Start date: 2026-10-20
- End date: 2026-11-18
- Data interval: 1 hour
- Timezone: UTC

### Selected Cities

1. Cairo, Egypt
2. Alexandria, Egypt
3. Riyadh, Saudi Arabia
4. Dubai, UAE
5. Madrid, Spain
6. London, UK
7. Paris, France
8. Berlin, Germany
9. Singapore, Singapore
10. New York, USA

## Collected Data

### Weather Variables

- Temperature
- Relative Humidity
- Apparent Temperature
- Precipitation
- Weather Code
- Atmospheric Pressure
- Wind Speed
- Wind Direction
- Wind Gusts

### Air Quality Variables

- PM10
- PM2.5
- Nitrogen Dioxide (NO2)
- Ozone (O3)
- US Air Quality Index (US AQI)

## Dataset Statistics

| Dataset | Number of Records |
|---|---:|
| Weather | 7,200 |
| Air Quality | 7,200 |
| **Total** | **14,400** |

Each city contains 720 hourly records for each dataset.

## Project Files

### download_dataset.py

Responsible for:

- Sending requests to Open-Meteo APIs.
- Downloading weather and air quality data.
- Converting API responses into structured records.
- Saving the collected records as JSON files.

### validate_dataset.py

Responsible for checking data quality before processing.

It performs the following checks:

- Total number of records.
- Duplicate records based on city and event timestamp.
- Number of unique city-time combinations.
- Missing values.
- Missing values by variable.
- Sample records containing missing values.

## Data Validation Results

| Validation Check | Weather | Air Quality |
|---|---:|---:|
| Total Records | 7,200 | 7,200 |
| Number of Cities | 10 | 10 |
| Records per City | 720 | 720 |
| Duplicate Records | 0 | 0 |
| Missing Values | 0 | 50 |

### Missing Values

The 50 missing values were found in the `pm10` variable for Riyadh.

These missing values are preserved rather than replaced with fabricated data. They will be handled during the data processing stage.

## Output Structure

```text
data/
├── raw/
│   ├── weather/
│   │   └── weather_data.json
│   └── air_quality/
│       └── air_quality_data.json
└── metadata/
    └── dataset_metadata.json
```

## Next Step

The next stage is to develop a Python Kafka Producer that reads the prepared JSON datasets and publishes records to Kafka topics to simulate continuous data streaming.