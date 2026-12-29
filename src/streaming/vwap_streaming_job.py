"""Compute the VWAP of ADA in five-minute windows with Spark Structured Streaming.

Reads closed candles from one Kafka topic and publishes the result to another.
"""

import os

import pyspark
from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructType

INPUT_SCHEMA = (
    StructType()
    .add("symbol", StringType())
    .add("@timestamp", StringType())
    .add("timestamp_ms", LongType())
    .add("close", DoubleType())
    .add("volume", DoubleType())
)


def parse_quotes(raw: DataFrame) -> DataFrame:
    """Kafka records to typed rows, dropping incomplete candles and candles without volume."""
    return (
        raw.select(F.from_json(F.col("value").cast("string"), INPUT_SCHEMA).alias("data"))
        .select(
            F.col("data.symbol").alias("symbol"),
            F.to_timestamp(F.col("data.@timestamp"), "yyyy-MM-dd'T'HH:mm:ssX").alias("event_time"),
            F.col("data.close").alias("close"),
            F.col("data.volume").alias("volume"),
        )
        .dropna()
        .filter(F.col("volume") > 0)
    )


def compute_vwap(quotes: DataFrame, decimals: int) -> DataFrame:
    """VWAP = sum(close * volume) / sum(volume) per symbol and five-minute window."""
    return (
        quotes.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "5 minutes"), "symbol")
        .agg(
            F.sum(F.col("close") * F.col("volume")).alias("price_volume"),
            F.sum("volume").alias("volume"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "symbol",
            F.round(F.col("price_volume") / F.col("volume"), decimals).alias("vwap"),
        )
    )


def main() -> None:
    load_dotenv()
    username, password = os.environ["KAFKA_USERNAME"], os.environ["KAFKA_PASSWORD"]
    kafka_options = {
        "kafka.bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "kafka.security.protocol": "SASL_PLAINTEXT",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": (
            "org.apache.kafka.common.security.plain.PlainLoginModule required "
            f'username="{username}" password="{password}";'
        ),
    }

    # The connector has to match the Spark version, and Spark 4 is built with Scala 2.13.
    scala = "2.13" if int(pyspark.__version__.split(".")[0]) >= 4 else "2.12"
    spark = (
        SparkSession.builder.appName("ada-vwap")
        .config(
            "spark.jars.packages",
            f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{pyspark.__version__}",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .options(**kafka_options)
        .option("subscribe", os.getenv("KAFKA_QUOTES_TOPIC", "imat3b-ADA"))
        .option("startingOffsets", "latest")
        .load()
    )
    vwap = compute_vwap(parse_quotes(raw), int(os.getenv("VWAP_DECIMALS", "4")))

    query = (
        vwap.select(
            F.col("symbol").alias("key"),
            F.to_json(F.struct("window_start", "window_end", "symbol", "vwap")).alias("value"),
        )
        .writeStream.format("kafka")
        .options(**kafka_options)
        .option("topic", os.getenv("KAFKA_VWAP_TOPIC", "imat3b-ADA-VWAP"))
        .option("checkpointLocation", os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints/ada_vwap"))
        .outputMode("update")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
