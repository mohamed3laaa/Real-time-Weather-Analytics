import json
from pathlib import Path
import requests


# 1. Project Settings

BASE_DIR = Path(__file__).resolve().parent.parent

START_DATE = "2026-10-20"
END_DATE = "2026-11-18"

WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
AIR_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"


# 2. Cities

CITIES = [
    {"city": "Cairo", "country": "Egypt", "lat": 30.0444, "lon": 31.2357},
    {"city": "Alexandria", "country": "Egypt", "lat": 31.2001, "lon": 29.9187},
    {"city": "Riyadh", "country": "Saudi Arabia", "lat": 24.7136, "lon": 46.6753},
    {"city": "Dubai", "country": "UAE", "lat": 25.2048, "lon": 55.2708},
    {"city": "Madrid", "country": "Spain", "lat": 40.4168, "lon": -3.7038},
    {"city": "London", "country": "UK", "lat": 51.5072, "lon": -0.1276},
    {"city": "Paris", "country": "France", "lat": 48.8566, "lon": 2.3522},
    {"city": "Berlin", "country": "Germany", "lat": 52.5200, "lon": 13.4050},
    {"city": "Singapore", "country": "Singapore", "lat": 1.3521, "lon": 103.8198},
    {"city": "New York", "country": "USA", "lat": 40.7128, "lon": -74.0060}
]


# 3. Weather and Air Quality Variables

WEATHER_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation",
    "weather_code",
    "pressure_msl",
    "wind_speed_10m",
    "wind_direction_10m",
    "wind_gusts_10m"
]

AIR_VARIABLES = [
    "pm10",
    "pm2_5",
    "nitrogen_dioxide",
    "ozone",
    "us_aqi"
]


# 4. Download Data

def download_data(url, city, variables):

    params = {
        "latitude": city["lat"],
        "longitude": city["lon"],
        "start_date": START_DATE,
        "end_date": END_DATE,
        "hourly": ",".join(variables),
        "timezone": "UTC"
    }

    response = requests.get(url, params=params, timeout=120)
    response.raise_for_status()

    return response.json()


# 5. Create Records

def create_records(city, data, variables, source):

    hourly = data["hourly"]
    records = []

    for i, timestamp in enumerate(hourly["time"]):

        record = {
            "city": city["city"],
            "country": city["country"],
            "latitude": city["lat"],
            "longitude": city["lon"],
            "event_time": timestamp,
            "source": source,
            "variables": {}
        }

        for variable in variables:
            record["variables"][variable] = hourly[variable][i]

        records.append(record)

    return records


# 6. Save Data

def save_data(path, records):

    with open(path, "w", encoding="utf-8") as file:
        json.dump(records, file, indent=4)


# 7. Main Function

def main():

    weather_records = []
    air_records = []

    for city in CITIES:

        print("\nDownloading:", city["city"])

        try:
            weather_data = download_data(
                WEATHER_URL, city, WEATHER_VARIABLES
            )

            weather_records.extend(
                create_records(
                    city, weather_data, WEATHER_VARIABLES, "weather"
                )
            )

            air_data = download_data(
                AIR_URL, city, AIR_VARIABLES
            )

            air_records.extend(
                create_records(
                    city, air_data, AIR_VARIABLES, "air_quality"
                )
            )

            print("Weather and Air Quality downloaded successfully.")

        except Exception as error:
            print("Download failed:", city["city"])
            print(error)

    # Create output folders

# Create output folders

    weather_folder = BASE_DIR / "data/raw/weather"
    air_folder = BASE_DIR / "data/raw/air_quality"

    weather_folder.mkdir(parents=True, exist_ok=True)
    air_folder.mkdir(parents=True, exist_ok=True)

    # Save JSON files

    save_data(
        weather_folder / "weather_data.json",
        weather_records
    )

    save_data(
        air_folder / "air_quality_data.json",
        air_records
    )

    # Final Report

    print("\n================================")
    print("DOWNLOAD COMPLETED")
    print("================================")

    print("Weather Records:", len(weather_records))
    print("Air Quality Records:", len(air_records))
    print("Total Records:", len(weather_records) + len(air_records))

    print("================================")


if __name__ == "__main__":
    main()