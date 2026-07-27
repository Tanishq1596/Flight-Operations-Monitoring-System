from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


AIRCRAFT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("api_request_id", StringType(), True),
        StructField("icao24", StringType(), False),
        StructField("callsign", StringType(), True),
        StructField("origin_country", StringType(), True),
        StructField("event_time", TimestampType(), False),
        StructField("last_contact", TimestampType(), True),
        StructField("observed_at", TimestampType(), False),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("baro_altitude_m", DoubleType(), True),
        StructField("geo_altitude_m", DoubleType(), True),
        StructField("velocity_mps", DoubleType(), True),
        StructField("true_track", DoubleType(), True),
        StructField("vertical_rate_mps", DoubleType(), True),
        StructField("on_ground", BooleanType(), True),
        StructField("squawk", StringType(), True),
        StructField("position_source", IntegerType(), True),
        StructField("category", IntegerType(), True),
        StructField("source", StringType(), True),
    ]
)
