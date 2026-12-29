"""Bronze to silver: read the partitioned CSV files, set the types and write Parquet.

Runs as an AWS Glue Spark job or locally with PySpark:
    python bronze_to_silver.py --BRONZE_PATH lake/bronze --SILVER_PATH lake/silver
"""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PRICE_COLUMNS = ["open", "high", "low", "close", "volume"]


def to_silver(bronze: DataFrame) -> DataFrame:
    """Column order and types as in the silver table of the project."""
    typed = bronze.withColumn("datetime", F.to_timestamp("datetime"))
    for column in PRICE_COLUMNS:
        typed = typed.withColumn(column, F.col(column).cast("double"))
    return (
        typed.withColumn("date", F.to_date("datetime"))
        .withColumn("year", F.year("datetime"))
        .withColumn("month", F.month("datetime"))
        .dropna(subset=["datetime", "close"])
        .dropDuplicates(["datetime"])
        .select("datetime", *PRICE_COLUMNS, "date", "year", "month")
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--BRONZE_PATH", required=True)
    parser.add_argument("--SILVER_PATH", required=True)
    args, _ = parser.parse_known_args()  # Glue adds its own arguments

    spark = SparkSession.builder.appName("ada-bronze-to-silver").getOrCreate()
    bronze = spark.read.option("header", True).csv(args.BRONZE_PATH)
    (
        to_silver(bronze)
        .repartition("year", "month")
        .write.mode("overwrite")
        .partitionBy("year", "month")
        .parquet(args.SILVER_PATH)
    )


if __name__ == "__main__":
    main()
