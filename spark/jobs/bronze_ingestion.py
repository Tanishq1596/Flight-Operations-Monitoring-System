import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp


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


def main():
    load_dotenv()
    spark = (
        SparkSession.builder.appName("aircraft-bronze-ingestion")
        .config("spark.sql.shuffle.partitions", get_setting("SPARK_SHUFFLE_PARTITIONS", "4"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", get_setting("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
        .option("subscribe", get_setting("KAFKA_STATE_TOPIC", "aircraft-state-events"))
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze_df = kafka_df.select(
        col("value").cast("string").alias("raw_payload"),
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingestion_timestamp"),
    )

    lakehouse = get_setting("LAKEHOUSE_PATH", "./data/lakehouse")
    checkpoints = get_setting("SPARK_CHECKPOINT_PATH", "./data/checkpoints")

    query = (
        bronze_df.writeStream.format("parquet")
        .option("path", f"{lakehouse}/bronze/aircraft_states")
        .option("checkpointLocation", f"{checkpoints}/bronze-aircraft-states")
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
