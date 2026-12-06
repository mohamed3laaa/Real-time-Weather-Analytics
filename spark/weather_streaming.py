
# ============================================================
# REAL-TIME WEATHER ANALYTICS
# Apache Spark Structured Streaming + Kafka + MariaDB
# ============================================================


# ============================================================
# 1. IMPORTS
# ============================================================

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
)

from pathlib import Path


# ============================================================
# 2. CONFIGURATION
# ============================================================

APP_NAME = "Real-Time-Weather-Analytics"

SPARK_MASTER = "local[*]"

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"

WEATHER_TOPIC = "weather_processed"
AIR_QUALITY_TOPIC = "air_quality_processed"

STARTING_OFFSETS = "earliest"

MAX_OFFSETS_PER_TRIGGER = 1000

TRIGGER_INTERVAL = "10 seconds"

WEATHER_CHECKPOINT = (
    "/opt/spark/work-dir/checkpoints/weather-analytics"
)

AIR_QUALITY_CHECKPOINT = (
    "/opt/spark/work-dir/checkpoints/air-quality-analytics"
)


# ============================================================
# 3. DATABASE CONFIGURATION
# ============================================================

DB_URL = (
    "jdbc:mariadb://host.docker.internal:3306/weather_db"
    "?useSSL=false"
)

DB_DRIVER = "org.mariadb.jdbc.Driver"

DB_USER = "root"
DB_PASSWORD = ""

WEATHER_TABLE = "weather_analytics"
AIR_QUALITY_TABLE = "air_quality_analytics"


# ============================================================
# 4. WEATHER JSON SCHEMA
# ============================================================

WEATHER_SCHEMA = StructType([
    StructField("city", StringType(), True),
    StructField("country", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("event_time", StringType(), True),
    StructField("source", StringType(), True),

    StructField("temperature_2m", DoubleType(), True),
    StructField("relative_humidity_2m", IntegerType(), True),
    StructField("apparent_temperature", DoubleType(), True),
    StructField("precipitation", DoubleType(), True),
    StructField("weather_code", IntegerType(), True),
    StructField("pressure_msl", DoubleType(), True),
    StructField("wind_speed_10m", DoubleType(), True),
    StructField("wind_direction_10m", IntegerType(), True),
    StructField("wind_gusts_10m", DoubleType(), True),
])


# ============================================================
# 5. AIR QUALITY JSON SCHEMA
# ============================================================

AIR_QUALITY_SCHEMA = StructType([
    StructField("city", StringType(), True),
    StructField("country", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("event_time", StringType(), True),
    StructField("source", StringType(), True),

    StructField("pm10", DoubleType(), True),
    StructField("pm10_status", StringType(), True),
    StructField("pm2_5", DoubleType(), True),
    StructField("nitrogen_dioxide", DoubleType(), True),
    StructField("ozone", DoubleType(), True),
    StructField("us_aqi", IntegerType(), True),
])


# ============================================================
# 6. DATABASE COLUMN CONFIGURATION
# ============================================================

WEATHER_COLUMNS = [
    "city",
    "event_time",
    "avg_temperature",
    "max_temperature",
    "min_temperature",
    "avg_humidity",
    "avg_apparent_temperature",
    "avg_wind_speed",
    "max_wind_speed",
    "max_wind_gust",
    "avg_pressure",
    "total_precipitation",
    "rainy_hours",
    "dominant_wind_direction",
    "dominant_weather_code",
    "record_count",
]

AIR_QUALITY_COLUMNS = [
    "city",
    "event_time",
    "avg_pm10",
    "avg_pm2_5",
    "avg_nitrogen_dioxide",
    "avg_ozone",
    "avg_us_aqi",
    "max_pm10",
    "max_pm2_5",
    "max_nitrogen_dioxide",
    "max_ozone",
    "max_us_aqi",
    "record_count",
    "pm10_count",
]


INTEGER_COLUMNS = {
    "rainy_hours",
    "dominant_wind_direction",
    "dominant_weather_code",
    "record_count",
    "pm10_count",
    "max_us_aqi",
}

DOUBLE_COLUMNS = {
    "avg_temperature",
    "max_temperature",
    "min_temperature",
    "avg_humidity",
    "avg_apparent_temperature",
    "avg_wind_speed",
    "max_wind_speed",
    "max_wind_gust",
    "avg_pressure",
    "total_precipitation",
    "avg_pm10",
    "avg_pm2_5",
    "avg_nitrogen_dioxide",
    "avg_ozone",
    "avg_us_aqi",
    "max_pm10",
    "max_pm2_5",
    "max_nitrogen_dioxide",
    "max_ozone",
}


# ============================================================
# 7. CREATE SPARK SESSION
# ============================================================

def create_spark_session():

    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .master(SPARK_MASTER)
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


# ============================================================
# 8. READ AND PARSE KAFKA DATA
# ============================================================

def read_kafka_stream(spark, topic, schema):

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS
        )
        .option("subscribe", topic)
        .option("startingOffsets", STARTING_OFFSETS)
        .option(
            "maxOffsetsPerTrigger",
            MAX_OFFSETS_PER_TRIGGER
        )
        .load()
    )

    parsed_df = (
        kafka_df
        .select(
            F.from_json(
                F.col("value").cast("string"),
                schema
            ).alias("data")
        )
        .select("data.*")
        .filter(
            F.col("city").isNotNull()
            & F.col("event_time").isNotNull()
        )
        .withColumn(
            "event_timestamp",
            F.to_timestamp(
                "event_time",
                "yyyy-MM-dd'T'HH:mm"
            )
        )
        .filter(F.col("event_timestamp").isNotNull())
        .withColumn(
            "event_date",
            F.to_date("event_timestamp")
        )
    )

    return parsed_df


# ============================================================
# 9. WEATHER ANALYTICS
# ============================================================

def build_weather_analytics(weather_df):

    analytics_df = (
        weather_df
        .groupBy("city", "event_date")
        .agg(

            F.avg("temperature_2m")
            .alias("avg_temperature"),

            F.max("temperature_2m")
            .alias("max_temperature"),

            F.min("temperature_2m")
            .alias("min_temperature"),

            F.avg("relative_humidity_2m")
            .alias("avg_humidity"),

            F.avg("apparent_temperature")
            .alias("avg_apparent_temperature"),

            F.avg("wind_speed_10m")
            .alias("avg_wind_speed"),

            F.max("wind_speed_10m")
            .alias("max_wind_speed"),

            F.max("wind_gusts_10m")
            .alias("max_wind_gust"),

            F.avg("pressure_msl")
            .alias("avg_pressure"),

            F.sum("precipitation")
            .alias("total_precipitation"),

            F.sum(
                F.when(
                    F.col("precipitation") > 0,
                    1
                ).otherwise(0)
            ).alias("rainy_hours"),

            F.mode("wind_direction_10m")
            .alias("dominant_wind_direction"),

            F.mode("weather_code")
            .alias("dominant_weather_code"),

            F.count("*").alias("record_count"),
        )
        .withColumnRenamed("event_date", "event_time")
    )

    return analytics_df.select(*WEATHER_COLUMNS)


# ============================================================
# 10. AIR QUALITY ANALYTICS
# ============================================================

def build_air_quality_analytics(air_quality_df):

    analytics_df = (
        air_quality_df
        .groupBy("city", "event_date")
        .agg(

            F.avg("pm10").alias("avg_pm10"),

            F.avg("pm2_5").alias("avg_pm2_5"),

            F.avg("nitrogen_dioxide")
            .alias("avg_nitrogen_dioxide"),

            F.avg("ozone").alias("avg_ozone"),

            F.avg("us_aqi").alias("avg_us_aqi"),

            F.max("pm10").alias("max_pm10"),

            F.max("pm2_5").alias("max_pm2_5"),

            F.max("nitrogen_dioxide")
            .alias("max_nitrogen_dioxide"),

            F.max("ozone").alias("max_ozone"),

            F.max("us_aqi").alias("max_us_aqi"),

            F.count("*").alias("record_count"),

            F.count("pm10").alias("pm10_count"),
        )
        .withColumnRenamed("event_date", "event_time")
    )

    return analytics_df.select(*AIR_QUALITY_COLUMNS)


# ============================================================
# 11. CREATE DATABASE CONNECTION
# ============================================================

def create_database_connection(spark):

    jvm = spark.sparkContext._jvm

    properties = jvm.java.util.Properties()

    properties.setProperty("user", DB_USER)
    properties.setProperty("password", DB_PASSWORD)

    class_loader = (
        jvm.java.lang.Thread.currentThread()
        .getContextClassLoader()
    )

    driver_class = class_loader.loadClass(DB_DRIVER)

    driver = driver_class.newInstance()

    connection = driver.connect(DB_URL, properties)

    if connection is None:
        raise RuntimeError(
            "MariaDB JDBC driver could not create a connection."
        )

    return connection


# ============================================================
# 12. SAVE BATCH TO MARIADB
# ============================================================

def save_batch(batch_df, batch_id, table_name, columns, spark):

    if batch_df.isEmpty():
        print(f"{table_name}: Batch {batch_id} is empty.")
        return

    print(
        f"Saving {batch_df.count()} rows "
        f"to {table_name}, batch {batch_id}..."
    )

    column_names = ", ".join(columns)

    placeholders = ", ".join(["?"] * len(columns))

    update_clause = ", ".join(
        f"{column}=VALUES({column})"
        for column in columns
        if column not in ("city", "event_time")
    )

    sql = f"""
        INSERT INTO {table_name} ({column_names})
        VALUES ({placeholders})
        ON DUPLICATE KEY UPDATE {update_clause}
    """

    connection = None
    statement = None

    try:

        connection = create_database_connection(spark)

        connection.setAutoCommit(False)

        statement = connection.prepareStatement(sql)

        rows = batch_df.collect()

        jvm = spark.sparkContext._jvm

        timestamp_class = jvm.java.sql.Timestamp
        sql_types = jvm.java.sql.Types

        for row in rows:

            values = row.asDict(recursive=True)

            for index, column in enumerate(columns, start=1):

                value = values[column]

                if value is None:

                    if column == "city":
                        statement.setNull(index, sql_types.VARCHAR)

                    elif column == "event_time":
                        statement.setNull(index, sql_types.TIMESTAMP)

                    elif column in INTEGER_COLUMNS:
                        statement.setNull(index, sql_types.INTEGER)

                    else:
                        statement.setNull(index, sql_types.DOUBLE)

                elif column == "city":

                    statement.setString(index, str(value))

                elif column == "event_time":

                    timestamp_value = (
                        f"{value} 00:00:00"
                    )

                    timestamp = timestamp_class.valueOf(
                        timestamp_value
                    )

                    statement.setTimestamp(index, timestamp)

                elif column in INTEGER_COLUMNS:

                    statement.setInt(index, int(value))

                else:

                    statement.setDouble(index, float(value))

            statement.addBatch()

        statement.executeBatch()

        connection.commit()

        print(
            f"{table_name}: Batch {batch_id} saved successfully."
        )

    except Exception:

        if connection is not None:
            connection.rollback()

        raise

    finally:

        if statement is not None:
            statement.close()

        if connection is not None:
            connection.close()


# ============================================================
# 13. WEATHER MICRO-BATCH PROCESSING
# ============================================================

def process_weather_batch(batch_df, batch_id, spark):

    if batch_df.isEmpty():
        print(f"Weather Batch {batch_id}: no records.")
        return

    print(f"Processing Weather Batch {batch_id}...")

    analytics_df = build_weather_analytics(batch_df)

    save_batch(
        analytics_df,
        batch_id,
        WEATHER_TABLE,
        WEATHER_COLUMNS,
        spark
    )


# ============================================================
# 14. AIR QUALITY MICRO-BATCH PROCESSING
# ============================================================

def process_air_quality_batch(batch_df, batch_id, spark):

    if batch_df.isEmpty():
        print(f"Air Quality Batch {batch_id}: no records.")
        return

    print(f"Processing Air Quality Batch {batch_id}...")

    analytics_df = build_air_quality_analytics(batch_df)

    save_batch(
        analytics_df,
        batch_id,
        AIR_QUALITY_TABLE,
        AIR_QUALITY_COLUMNS,
        spark
    )


# ============================================================
# 15. START WEATHER STREAMING
# ============================================================

def start_weather_stream(spark):

    weather_df = read_kafka_stream(
        spark,
        WEATHER_TOPIC,
        WEATHER_SCHEMA
    )

    query = (
        weather_df.writeStream
        .outputMode("update")
        .foreachBatch(
            lambda batch_df, batch_id:
            process_weather_batch(batch_df, batch_id, spark)
        )
        .option(
            "checkpointLocation",
            WEATHER_CHECKPOINT
        )
        .trigger(
            processingTime=TRIGGER_INTERVAL
        )
        .start()
    )

    print("Weather Analytics Streaming Started!")

    return query


# ============================================================
# 16. START AIR QUALITY STREAMING
# ============================================================

def start_air_quality_stream(spark):

    air_quality_df = read_kafka_stream(
        spark,
        AIR_QUALITY_TOPIC,
        AIR_QUALITY_SCHEMA
    )

    query = (
        air_quality_df.writeStream
        .outputMode("update")
        .foreachBatch(
            lambda batch_df, batch_id:
            process_air_quality_batch(batch_df, batch_id, spark)
        )
        .option(
            "checkpointLocation",
            AIR_QUALITY_CHECKPOINT
        )
        .trigger(
            processingTime=TRIGGER_INTERVAL
        )
        .start()
    )

    print("Air Quality Analytics Streaming Started!")

    return query


# ============================================================
# 17. MAIN FUNCTION
# ============================================================

def main():

    spark = create_spark_session()

    try:

        weather_query = start_weather_stream(spark)

        air_quality_query = start_air_quality_stream(spark)

        print("=" * 60)
        print("REAL-TIME WEATHER ANALYTICS IS RUNNING")
        print(f"Weather Topic: {WEATHER_TOPIC}")
        print(f"Air Quality Topic: {AIR_QUALITY_TOPIC}")
        print(f"Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
        print(f"Database: weather_db")
        print("=" * 60)

        spark.streams.awaitAnyTermination()

    finally:

        spark.stop()


# ============================================================
# 18. APPLICATION ENTRY POINT
# ============================================================

if __name__ == "__main__":
    main()
