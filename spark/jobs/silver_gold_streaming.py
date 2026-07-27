import os
import sys

import psycopg2
from psycopg2.extras import execute_batch
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, floor, lit, max as spark_max, min as spark_min, struct, to_json
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType

from spark.common.transformations import (
    airborne_ground_counts,
    alert_events,
    current_state_projection,
    parse_aircraft_events,
    regional_metrics,
    split_valid_invalid,
    with_event_latency,
    with_movement_status,
    with_region_id,
)

BRONZE_SCHEMA = StructType(
    [
        StructField("raw_payload", StringType(), True),
        StructField("kafka_topic", StringType(), True),
        StructField("kafka_partition", IntegerType(), True),
        StructField("kafka_offset", LongType(), True),
        StructField("kafka_timestamp", TimestampType(), True),
        StructField("ingestion_timestamp", TimestampType(), True),
    ]
)

CURRENT_STATE_UPSERT_SQL = """
    INSERT INTO current_aircraft_state (
        icao24, callsign, latitude, longitude, altitude_m, velocity_mps,
        movement_status, region_id, last_event_time, last_observed_at, updated_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (icao24) DO UPDATE SET
        callsign = EXCLUDED.callsign,
        latitude = EXCLUDED.latitude,
        longitude = EXCLUDED.longitude,
        altitude_m = EXCLUDED.altitude_m,
        velocity_mps = EXCLUDED.velocity_mps,
        movement_status = EXCLUDED.movement_status,
        region_id = EXCLUDED.region_id,
        last_event_time = EXCLUDED.last_event_time,
        last_observed_at = EXCLUDED.last_observed_at,
        updated_at = EXCLUDED.updated_at
    WHERE current_aircraft_state.last_event_time IS NULL
       OR EXCLUDED.last_event_time >= current_aircraft_state.last_event_time
"""

TRANSITION_INSERT_SQL = """
    INSERT INTO aircraft_transitions (
        transition_id, icao24, transition_type, previous_on_ground,
        current_on_ground, transition_time, observed_at
    )
    VALUES (gen_random_uuid(), %s, %s, %s, %s, %s, %s)
"""

REGIONAL_METRICS_UPSERT_SQL = """
    INSERT INTO regional_airspace_metrics (
        window_start, window_end, region_id, aircraft_count,
        average_velocity_mps, average_altitude_m, maximum_altitude_m
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (window_start, window_end, region_id) DO UPDATE SET
        aircraft_count = EXCLUDED.aircraft_count,
        average_velocity_mps = EXCLUDED.average_velocity_mps,
        average_altitude_m = EXCLUDED.average_altitude_m,
        maximum_altitude_m = EXCLUDED.maximum_altitude_m
"""

REGIONAL_METRICS_INSERT_SQL = """
    INSERT INTO regional_airspace_metrics (
        window_start, window_end, region_id, aircraft_count,
        average_velocity_mps, average_altitude_m, maximum_altitude_m
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s)
"""


def load_dotenv(path=".env"):
    if not os.path.exists(path):
        return
    with open(path, "r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key, value)


def get_setting(name, default):
    return os.getenv(name, default)


def jdbc_url():
    host = get_setting("POSTGRES_HOST", "localhost")
    port = get_setting("POSTGRES_PORT", "5432")
    database = get_setting("POSTGRES_DB", "aircraft_ops")
    return f"jdbc:postgresql://{host}:{port}/{database}"


def postgres_properties():
    return {
        "user": get_setting("POSTGRES_USER", "aircraft"),
        "password": get_setting("POSTGRES_PASSWORD", "aircraft"),
        "driver": "org.postgresql.Driver",
    }


def postgres_dsn():
    return {
        "host": get_setting("POSTGRES_HOST", "localhost"),
        "port": int(get_setting("POSTGRES_PORT", "5432")),
        "dbname": get_setting("POSTGRES_DB", "aircraft_ops"),
        "user": get_setting("POSTGRES_USER", "aircraft"),
        "password": get_setting("POSTGRES_PASSWORD", "aircraft"),
    }


def latest_aircraft_states(batch_df):
    batch_df.createOrReplaceTempView("incoming_current_state")
    return batch_df.sparkSession.sql(
        """
        SELECT *
        FROM (
          SELECT *, row_number() OVER (PARTITION BY icao24 ORDER BY last_event_time DESC, last_observed_at DESC) AS rn
          FROM incoming_current_state
        )
        WHERE rn = 1
        """
    ).drop("rn")


def insert_transition_if_changed(cursor, row):
    cursor.execute("SELECT movement_status FROM current_aircraft_state WHERE icao24 = %s", (row.icao24,))
    previous = cursor.fetchone()
    if previous is None:
        return

    previous_on_ground = previous[0] == "ON_GROUND"
    current_on_ground = row.movement_status == "ON_GROUND"
    if previous_on_ground == current_on_ground:
        return

    transition_type = "POSSIBLE_LANDING" if current_on_ground else "POSSIBLE_TAKEOFF"
    cursor.execute(
        TRANSITION_INSERT_SQL,
        (
            row.icao24,
            transition_type,
            previous_on_ground,
            current_on_ground,
            row.last_event_time,
            row.last_observed_at,
        ),
    )


def upsert_aircraft_state(cursor, row):
    cursor.execute(
        CURRENT_STATE_UPSERT_SQL,
        (
            row.icao24,
            row.callsign,
            row.latitude,
            row.longitude,
            row.altitude_m,
            row.velocity_mps,
            row.movement_status,
            row.region_id,
            row.last_event_time,
            row.last_observed_at,
            row.updated_at,
        ),
    )


def upsert_current_state(batch_df):
    if batch_df.isEmpty():
        return

    latest_df = latest_aircraft_states(batch_df)
    with psycopg2.connect(**postgres_dsn()) as connection:
        with connection.cursor() as cursor:
            for row in latest_df.toLocalIterator():
                insert_transition_if_changed(cursor, row)
                upsert_aircraft_state(cursor, row)


def write_jdbc(batch_df, table):
    if batch_df.isEmpty():
        return
    batch_df.write.jdbc(url=jdbc_url(), table=table, mode="append", properties=postgres_properties())


def metric_rows(metrics_df):
    rows = []
    for row in metrics_df.toLocalIterator():
        rows.append(
            (
                row.window_start,
                row.window_end,
                row.region_id,
                row.aircraft_count,
                row.average_velocity_mps,
                row.average_altitude_m,
                row.maximum_altitude_m,
            )
        )
    return rows


def upsert_regional_metrics(metrics_df):
    rows = metric_rows(metrics_df)
    if not rows:
        return

    with psycopg2.connect(**postgres_dsn()) as connection:
        with connection.cursor() as cursor:
            execute_batch(cursor, REGIONAL_METRICS_UPSERT_SQL, rows)


def affected_regional_metrics(movement_df, silver_path):
    # Recalculate complete affected windows from Silver so retries cannot double-count events.
    bucket_seconds = 5 * 60
    event_seconds = col("event_time").cast("long")
    bucket_start = floor(event_seconds / bucket_seconds) * bucket_seconds

    bounds = (
        movement_df.select(bucket_start.alias("bucket_start"))
        .agg(spark_min("bucket_start").alias("first_bucket"), spark_max("bucket_start").alias("last_bucket"))
        .first()
    )
    if bounds is None or bounds.first_bucket is None:
        return movement_df.sparkSession.createDataFrame([], regional_metrics(movement_df).schema)

    first_bucket = int(bounds.first_bucket)
    end_exclusive = int(bounds.last_bucket) + bucket_seconds
    silver_df = movement_df.sparkSession.read.parquet(silver_path)
    window_events = (
        silver_df
        .where(
            (col("event_time").cast("long") >= lit(first_bucket))
            & (col("event_time").cast("long") < lit(end_exclusive))
        )
        .dropDuplicates(["event_id"])
    )
    return regional_metrics(window_events)


def rebuild_regional_metrics(spark, lakehouse):
    silver_path = f"{lakehouse}/silver/aircraft_observations"
    metrics_df = regional_metrics(spark.read.parquet(silver_path).dropDuplicates(["event_id"]))
    rows = metric_rows(metrics_df)
    with psycopg2.connect(**postgres_dsn()) as connection:
        with connection.cursor() as cursor:
            cursor.execute("TRUNCATE TABLE regional_airspace_metrics")
            execute_batch(cursor, REGIONAL_METRICS_INSERT_SQL, rows)
    print(f"Rebuilt {len(rows)} regional metric rows from deduplicated Silver events.")


def write_kafka(batch_df, topic):
    if batch_df.isEmpty():
        return
    writer = batch_df.write.format("kafka")
    writer = writer.option("kafka.bootstrap.servers", get_setting("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    writer.option("topic", topic).save()


def read_source_stream(spark, lakehouse):
    if get_setting("SILVER_SOURCE", "bronze").lower() == "kafka":
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", get_setting("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
            .option("subscribe", get_setting("KAFKA_STATE_TOPIC", "aircraft-state-events"))
            .option("startingOffsets", "latest")
            .load()
        )

    return (
        spark.readStream.schema(BRONZE_SCHEMA)
        .parquet(f"{lakehouse}/bronze/aircraft_states")
        .select(
            col("raw_payload").cast("binary").alias("value"),
            col("kafka_topic").alias("topic"),
            col("kafka_partition").alias("partition"),
            col("kafka_offset").alias("offset"),
            col("kafka_timestamp").alias("timestamp"),
        )
    )


def write_dead_letters(invalid_df):
    dead_letters = invalid_df.select(
        col("raw_payload"),
        col("error_reason"),
        col("kafka_topic"),
        col("kafka_partition"),
        col("kafka_offset"),
        current_timestamp().alias("processing_timestamp"),
    )
    kafka_rows = dead_letters.selectExpr(
        "CAST(kafka_topic AS STRING) AS key",
        "to_json(struct(*)) AS value",
    )
    write_kafka(kafka_rows, get_setting("KAFKA_DEAD_LETTER_TOPIC", "aircraft-dead-letter-events"))


def prepare_movement_data(valid_df):
    return (
        valid_df.dropDuplicates(["event_id"])
        .transform(with_movement_status)
        .transform(with_event_latency)
        .transform(with_region_id)
    )


def write_alerts(movement_df):
    alerts = alert_events(movement_df)
    kafka_rows = alerts.select(col("icao24").alias("key"), to_json(struct("*")).alias("value"))
    write_kafka(kafka_rows, get_setting("KAFKA_ALERT_TOPIC", "aircraft-operational-alerts"))
    write_jdbc(alerts, "aircraft_alerts")


def create_batch_processor(lakehouse):
    def process_batch(batch_df, _batch_id):
        if batch_df.isEmpty():
            return

        parsed_df = parse_aircraft_events(batch_df)
        valid_df, invalid_df = split_valid_invalid(parsed_df)
        write_dead_letters(invalid_df)

        if valid_df.isEmpty():
            return

        movement_df = prepare_movement_data(valid_df)
        silver_path = f"{lakehouse}/silver/aircraft_observations"
        movement_df.write.mode("append").parquet(silver_path)
        upsert_current_state(current_state_projection(movement_df))
        upsert_regional_metrics(affected_regional_metrics(movement_df, silver_path))
        airborne_ground_counts(movement_df).write.mode("append").parquet(f"{lakehouse}/gold/airborne_ground_count")

        write_alerts(movement_df)

    return process_batch


def main():
    load_dotenv()
    lakehouse = get_setting("LAKEHOUSE_PATH", "./data/lakehouse")
    checkpoints = get_setting("SPARK_CHECKPOINT_PATH", "./data/checkpoints")

    spark = (
        SparkSession.builder.appName("aircraft-silver-gold-streaming")
        .config("spark.sql.shuffle.partitions", get_setting("SPARK_SHUFFLE_PARTITIONS", "4"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    if "--rebuild-regional-metrics" in sys.argv:
        rebuild_regional_metrics(spark, lakehouse)
        spark.stop()
        return

    raw_df = read_source_stream(spark, lakehouse)

    query = (
        raw_df.writeStream.foreachBatch(create_batch_processor(lakehouse))
        .option("checkpointLocation", f"{checkpoints}/silver-gold-batch-pipeline")
        .trigger(processingTime="10 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
