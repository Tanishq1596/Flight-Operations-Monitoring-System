import argparse
import os
from datetime import date

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, count_distinct, lit, to_date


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


def postgres_dsn():
    return {
        "host": get_setting("POSTGRES_HOST", "localhost"),
        "port": int(get_setting("POSTGRES_PORT", "5432")),
        "dbname": get_setting("POSTGRES_DB", "aircraft_ops"),
        "user": get_setting("POSTGRES_USER", "aircraft"),
        "password": get_setting("POSTGRES_PASSWORD", "aircraft"),
    }


def parse_args():
    parser = argparse.ArgumentParser(description="Build one daily aircraft summary from Silver observations.")
    parser.add_argument("--summary-date", required=True, type=date.fromisoformat, help="Logical date in YYYY-MM-DD format.")
    return parser.parse_args()


def calculate_summary(spark, silver_path, summary_date):
    observations = (
        spark.read.parquet(silver_path)
        .where(to_date(col("event_time")) == lit(summary_date.isoformat()))
        .dropDuplicates(["event_id"])
    )
    return observations.agg(
        count("*").alias("total_observations"),
        count_distinct("icao24").alias("distinct_aircraft"),
        avg("velocity_mps").alias("average_velocity_mps"),
        avg("baro_altitude_m").alias("average_altitude_m"),
    ).first()


def upsert_summary(summary_date, summary):
    sql = """
        INSERT INTO daily_airspace_summary (
            summary_date, total_observations, distinct_aircraft,
            average_velocity_mps, average_altitude_m, generated_at
        )
        VALUES (%s, %s, %s, %s, %s, now())
        ON CONFLICT (summary_date) DO UPDATE SET
            total_observations = EXCLUDED.total_observations,
            distinct_aircraft = EXCLUDED.distinct_aircraft,
            average_velocity_mps = EXCLUDED.average_velocity_mps,
            average_altitude_m = EXCLUDED.average_altitude_m,
            generated_at = now()
    """
    with psycopg2.connect(**postgres_dsn()) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                sql,
                (
                    summary_date,
                    int(summary.total_observations),
                    int(summary.distinct_aircraft),
                    summary.average_velocity_mps,
                    summary.average_altitude_m,
                ),
            )


def main():
    load_dotenv()
    args = parse_args()
    lakehouse = get_setting("LAKEHOUSE_PATH", "./data/lakehouse")
    silver_path = f"{lakehouse}/silver/aircraft_observations"

    spark = (
        SparkSession.builder.appName(f"aircraft-daily-summary-{args.summary_date.isoformat()}")
        .config("spark.sql.session.timeZone", get_setting("SPARK_TIMEZONE", "Asia/Kolkata"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        summary = calculate_summary(spark, silver_path, args.summary_date)
        upsert_summary(args.summary_date, summary)
        print(
            "Daily summary completed: "
            f"date={args.summary_date.isoformat()} "
            f"total_observations={summary.total_observations} "
            f"distinct_aircraft={summary.distinct_aircraft} "
            f"average_velocity_mps={summary.average_velocity_mps} "
            f"average_altitude_m={summary.average_altitude_m}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
