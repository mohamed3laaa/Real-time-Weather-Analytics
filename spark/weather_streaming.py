"""Daily weather and air-quality analytics from NiFi's clean Kafka topics."""

from pyspark.sql import SparkSession, functions as F


# 1. Configuration
KAFKA_SERVER = "kafka:29092"
WEATHER_TOPIC = "weather_processed"
AIR_QUALITY_TOPIC = "air_quality_processed"
CHECKPOINT_DIR = "/opt/spark/work-dir/checkpoints"
TRIGGER_INTERVAL = "10 seconds"
MAX_OFFSETS = 1000

DB_URL = "jdbc:mariadb://host.docker.internal:3306/weather_db?useSSL=false"
DB_DRIVER = "org.mariadb.jdbc.Driver"
DB_USER = "root"
DB_PASSWORD = ""

# Demonstrate count() and show() on batch 0 of each new query.
# Set to False for normal operation: only collect() is needed.
DEMO_ACTIONS = True


# 2. Schemas of the final flat JSON produced by NiFi )(THIS IS CALLED DDL SCHEMA IN NIFI)
WEATHER_SCHEMA = """
    city STRING, country STRING, latitude DOUBLE, longitude DOUBLE,
    event_time STRING, source STRING,
    temperature_2m DOUBLE, relative_humidity_2m INT,
    apparent_temperature DOUBLE, precipitation DOUBLE, weather_code INT,
    pressure_msl DOUBLE, wind_speed_10m DOUBLE,
    wind_direction_10m INT, wind_gusts_10m DOUBLE
"""

AIR_QUALITY_SCHEMA = """
    city STRING, country STRING, latitude DOUBLE, longitude DOUBLE,
    event_time STRING, source STRING,
    pm10 DOUBLE, pm10_status STRING, pm2_5 DOUBLE,
    nitrogen_dioxide DOUBLE, ozone DOUBLE, us_aqi INT
"""


# 3. Spark session (Driver and SparkContext)
def create_spark():
    spark = (
        SparkSession.builder
        .appName("Real-Time-Weather-Analytics")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# 4. Read Kafka and apply NARROW transformations (no shuffle)
def read_stream(spark, topic, schema):
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVER)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .option("minPartitions", 2)  # Hint: split Kafka offset ranges for parallel reads
        .option("kafka.isolation.level", "read_committed")
        .option("failOnDataLoss", "true")
        .load()
    )

    # NARROW: decode bytes, parse JSON, expand fields, derive UTC date.
    return (
        kafka_df.selectExpr("CAST(value AS STRING) AS json")
        .select(F.from_json("json", schema, {"mode": "FAILFAST"}).alias("data"))
        .select("data.*")
        .withColumn("event_date", F.to_date(
            F.to_timestamp("event_time", "yyyy-MM-dd'T'HH:mm")
        ))
    )


# 5. Weather analytics
def weather_analytics(df):
    # NARROW: derive a 0/1 indicator independently for each record.
    df = df.withColumn("rainy_hour", F.when(F.col("precipitation") > 0, 1).otherwise(0))

    # WIDE: shuffle by city and day, then update cumulative aggregates.
    return (
        df.groupBy("city", "event_date").agg(
            F.avg("temperature_2m").alias("avg_temperature"),
            F.max("temperature_2m").alias("max_temperature"),
            F.min("temperature_2m").alias("min_temperature"),
            F.avg("relative_humidity_2m").alias("avg_humidity"),
            F.avg("apparent_temperature").alias("avg_apparent_temperature"),
            F.avg("wind_speed_10m").alias("avg_wind_speed"),
            F.max("wind_speed_10m").alias("max_wind_speed"),
            F.max("wind_gusts_10m").alias("max_wind_gust"),
            F.avg("pressure_msl").alias("avg_pressure"),
            F.sum("precipitation").alias("total_precipitation"),
            F.sum("rainy_hour").alias("rainy_hours"),
            F.mode("wind_direction_10m", deterministic=True).alias("dominant_wind_direction"),
            F.mode("weather_code", deterministic=True).alias("dominant_weather_code"),
            F.count("*").alias("record_count"),
        )
        # NARROW: retain the existing database column name.
        .withColumnRenamed("event_date", "event_time")
    )


# 6. Air-quality analytics
def air_quality_analytics(df):
    # NARROW: use the status created by NiFi, without replacing NULL values.
    df = df.withColumn("pm10_available", F.when(
        F.col("pm10_status") == "available", 1
    ).otherwise(0))

    # WIDE: shuffle by city and day, then update cumulative aggregates.
    return (
        df.groupBy("city", "event_date").agg(
            F.avg("pm10").alias("avg_pm10"),
            F.avg("pm2_5").alias("avg_pm2_5"),
            F.avg("nitrogen_dioxide").alias("avg_nitrogen_dioxide"),
            F.avg("ozone").alias("avg_ozone"),
            F.avg("us_aqi").alias("avg_us_aqi"),
            F.max("pm10").alias("max_pm10"),
            F.max("pm2_5").alias("max_pm2_5"),
            F.max("nitrogen_dioxide").alias("max_nitrogen_dioxide"),
            F.max("ozone").alias("max_ozone"),
            F.max("us_aqi").alias("max_us_aqi"),
            F.count("*").alias("record_count"),
            F.sum("pm10_available").alias("pm10_count"),
        )
        .withColumnRenamed("event_date", "event_time")
    )
    # Missing PM10 = record_count - pm10_count.
    # avg() and max() ignore NULL; all-NULL groups remain NULL.


# 7. MariaDB sink: replace existing daily results, never add them twice.
def save_to_database(spark, table, columns, rows):
    if not rows:
        return

    names = ", ".join(columns)
    placeholders = ", ".join("?" for _ in columns)
    updates = ", ".join(f"{c}=VALUES({c})" for c in columns if c not in ("city", "event_time"))
    sql = f"INSERT INTO {table} ({names}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {updates}"

    jvm = spark.sparkContext._jvm
    properties = jvm.java.util.Properties()
    properties.setProperty("user", DB_USER)
    properties.setProperty("password", DB_PASSWORD)
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    driver = loader.loadClass(DB_DRIVER).newInstance()
    connection = driver.connect(DB_URL, properties)
    if connection is None:
        raise RuntimeError("MariaDB JDBC connection failed")

    statement = None
    try:
        connection.setAutoCommit(False)
        statement = connection.prepareStatement(sql)
        for row in rows:
            for i, column in enumerate(columns, 1):
                value = row[column]
                if column in ("city", "event_time") and value is None:
                    raise ValueError(f"Missing database key: {column}")
                if value is None:
                    statement.setNull(i, jvm.java.sql.Types.DOUBLE)
                elif column == "event_time":
                    statement.setTimestamp(i, jvm.java.sql.Timestamp.valueOf(f"{value} 00:00:00"))
                elif isinstance(value, str):
                    statement.setString(i, value)
                elif isinstance(value, int):
                    statement.setLong(i, value)
                else:
                    statement.setDouble(i, float(value))
            statement.addBatch()
        statement.executeBatch()
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        try:
            if statement is not None:
                statement.close()
        finally:
            connection.close()


# 8. ACTIONS: foreachBatch receives updated cumulative rows, not raw events.
def process_batch(spark, batch_df, batch_id, table):
    demo = DEMO_ACTIONS and batch_id == 0
    if demo:
        batch_df.persist()  # Reuse the same result for multiple actions.
    try:
        # ACTION 1: consume the whole batch and return small aggregate rows.
        rows = batch_df.collect()
        if demo:
            # ACTION 2: count updated daily groups, NOT input Kafka messages.
            print(f"{table}: count() = {batch_df.count()}", flush=True)
            # ACTION 3: display a small preview, without a global sort/shuffle.
            batch_df.select("city", "event_time", "record_count").show(5, truncate=False)
        save_to_database(spark, table, batch_df.columns, rows)
        print(f"{table}: batch {batch_id}, {len(rows)} daily rows saved", flush=True)
    finally:
        if demo:
            batch_df.unpersist()


# 9. Start stateful streaming queries.
def start_stream(spark, analytics_df, table):
    return (
        analytics_df.writeStream
        .queryName(table)
        .outputMode("update")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/{table}-v3")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .foreachBatch(lambda df, batch_id: process_batch(spark, df, batch_id, table))
        .start()
    )


# 10. Application entry point
def main():
    spark = create_spark()
    queries = []
    try:
        weather = read_stream(spark, WEATHER_TOPIC, WEATHER_SCHEMA)
        air_quality = read_stream(spark, AIR_QUALITY_TOPIC, AIR_QUALITY_SCHEMA)
        queries.append(start_stream(spark, weather_analytics(weather), "weather_analytics"))
        queries.append(start_stream(spark, air_quality_analytics(air_quality), "air_quality_analytics"))
        print("Weather and air-quality streaming started.", flush=True)
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Stopping streaming queries...", flush=True)
    finally:
        try:
            for query in queries:
                if query.isActive:
                    query.stop()
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
