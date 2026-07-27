import json
from pathlib import Path

from pyspark.sql.functions import (
    abs as spark_abs,
    avg,
    col,
    approx_count_distinct,
    current_timestamp,
    expr,
    from_json,
    lit,
    max as spark_max,
    to_json,
    struct,
    when,
    window,
)

from spark.common.aircraft_schema import AIRCRAFT_SCHEMA


def parse_aircraft_events(kafka_df):
    return (
        kafka_df.select(
            col("value").cast("string").alias("raw_payload"),
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("parsed", from_json(col("raw_payload"), AIRCRAFT_SCHEMA))
        .select("*", "parsed.*")
        .drop("parsed")
    )


def validation_error():
    return (
        when(col("event_id").isNull(), lit("event_id is required"))
        .when(col("icao24").isNull(), lit("icao24 is required"))
        .when(col("event_time").isNull(), lit("event_time is required"))
        .when(col("observed_at").isNull(), lit("observed_at is required"))
        .when(col("latitude").isNotNull() & ~col("latitude").between(-90, 90), lit("latitude outside -90..90"))
        .when(col("longitude").isNotNull() & ~col("longitude").between(-180, 180), lit("longitude outside -180..180"))
        .when(col("velocity_mps").isNotNull() & (col("velocity_mps") < 0), lit("velocity cannot be negative"))
        .when(col("baro_altitude_m").isNotNull() & ~col("baro_altitude_m").between(-500, 15000), lit("altitude outside configured range"))
        .when(col("observed_at") < col("event_time") - expr("INTERVAL 10 seconds"), lit("observed_at before event_time"))
    )


def split_valid_invalid(parsed_df):
    checked = parsed_df.withColumn("error_reason", validation_error())
    valid = checked.where(col("error_reason").isNull()).drop("error_reason")
    invalid = checked.where(col("error_reason").isNotNull())
    return valid, invalid


def with_movement_status(df):
    return df.withColumn(
        "movement_status",
        when(col("on_ground") == True, "ON_GROUND")
        .when(col("vertical_rate_mps") > 1.5, "CLIMBING")
        .when(col("vertical_rate_mps") < -1.5, "DESCENDING")
        .otherwise("LEVEL_FLIGHT"),
    )


def with_event_latency(df):
    return df.withColumn("event_latency_seconds", col("observed_at").cast("long") - col("event_time").cast("long"))


def load_regions(config_path="config/regions.json"):
    with Path(config_path).open("r", encoding="utf-8") as handle:
        return json.load(handle)["zones"]


def with_region_id(df, config_path="config/regions.json"):
    region_expr = lit("OUTSIDE_DEFINED_ZONES")
    for zone in reversed(load_regions(config_path)):
        region_expr = when(
            col("latitude").between(float(zone["min_latitude"]), float(zone["max_latitude"]))
            & col("longitude").between(float(zone["min_longitude"]), float(zone["max_longitude"])),
            lit(str(zone["region_id"])),
        ).otherwise(region_expr)
    return df.withColumn("region_id", region_expr)


def current_state_projection(df):
    return df.select(
        "icao24",
        "callsign",
        "latitude",
        "longitude",
        col("baro_altitude_m").alias("altitude_m"),
        "velocity_mps",
        "movement_status",
        "region_id",
        col("event_time").alias("last_event_time"),
        col("observed_at").alias("last_observed_at"),
        current_timestamp().alias("updated_at"),
    )


def regional_metrics(df):
    return (
        df.groupBy(window("event_time", "5 minutes"), "region_id")
        .agg(
            approx_count_distinct("icao24").alias("aircraft_count"),
            avg("velocity_mps").alias("average_velocity_mps"),
            avg("baro_altitude_m").alias("average_altitude_m"),
            spark_max("baro_altitude_m").alias("maximum_altitude_m"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "region_id",
            "aircraft_count",
            "average_velocity_mps",
            "average_altitude_m",
            "maximum_altitude_m",
        )
    )


def airborne_ground_counts(df):
    return (
        df.groupBy(window("event_time", "5 minutes"), "on_ground")
        .agg(approx_count_distinct("icao24").alias("aircraft_count"))
        .select(col("window.start").alias("window_start"), col("window.end").alias("window_end"), "on_ground", "aircraft_count")
    )


def alert_events(df):
    signal_age = col("observed_at").cast("long") - col("last_contact").cast("long")
    stale_condition = col("last_contact").isNotNull() & (signal_age > 60)
    stale = df.where(stale_condition).select(
        expr("uuid()").alias("alert_id"),
        "icao24",
        lit("STALE_SIGNAL").alias("alert_type"),
        col("observed_at").alias("alert_time"),
        lit("WARN").alias("severity"),
        to_json(
            struct(
                signal_age.alias("signal_age_seconds"),
                col("event_time"),
                col("region_id"),
            )
        ).alias("details"),
    )
    vertical_rate = col("vertical_rate_mps")
    unusual_rate_condition = vertical_rate.isNotNull() & (spark_abs(vertical_rate) > 15.0)
    unusual_vertical_rate = df.where(unusual_rate_condition).select(
        expr("uuid()").alias("alert_id"),
        "icao24",
        lit("UNUSUAL_VERTICAL_RATE").alias("alert_type"),
        col("observed_at").alias("alert_time"),
        lit("INFO").alias("severity"),
        to_json(struct(col("vertical_rate_mps"), col("event_time"), col("region_id"))).alias("details"),
    )
    missing_position_condition = col("last_contact").isNotNull() & (
        col("latitude").isNull() | col("longitude").isNull()
    )
    missing_position = df.where(missing_position_condition).select(
        expr("uuid()").alias("alert_id"),
        "icao24",
        lit("MISSING_POSITION").alias("alert_type"),
        col("observed_at").alias("alert_time"),
        lit("INFO").alias("severity"),
        to_json(struct(col("last_contact"), col("event_time"))).alias("details"),
    )
    return stale.unionByName(unusual_vertical_rate).unionByName(missing_position)
