"""Silver to gold: add SMA 200, EMA 50, RSI 14 and MACD (12, 26, 9) to each daily candle.

Runs as an AWS Glue Spark job or locally with PySpark:
    python silver_to_gold.py --SILVER_PATH lake/silver --GOLD_PATH lake/gold
"""

import argparse

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

SMA_PERIOD = 200
EMA_PERIOD = 50
RSI_PERIOD = 14
MACD_FAST, MACD_SLOW, MACD_SIGNAL = 12, 26, 9


def add_window_indicators(df: DataFrame) -> DataFrame:
    """SMA and RSI only need a fixed number of previous rows: plain Spark windows."""
    by_date = Window.partitionBy("asset").orderBy("datetime")

    def last(periods: int):
        return by_date.rowsBetween(-(periods - 1), 0)

    change = F.col("close") - F.lag("close").over(by_date)
    return (
        df.withColumn("sma_200", F.avg("close").over(last(SMA_PERIOD)))
        .withColumn("change", change)
        .withColumn("avg_gain", F.avg(F.greatest("change", F.lit(0.0))).over(last(RSI_PERIOD)))
        .withColumn("avg_loss", F.avg(F.greatest(-F.col("change"), F.lit(0.0))).over(last(RSI_PERIOD)))
        # Same as 100 - 100 / (1 + gain / loss), but defined when there are no losses.
        .withColumn(
            "rsi_14",
            F.when(
                F.col("avg_gain") + F.col("avg_loss") > 0,
                100 * F.col("avg_gain") / (F.col("avg_gain") + F.col("avg_loss")),
            ),
        )
        .drop("change", "avg_gain", "avg_loss")
    )


def exponential_indicators(group: pd.DataFrame) -> pd.DataFrame:
    """An EMA depends on its own previous value, so it is computed in order with pandas."""
    group = group.sort_values("datetime")
    close = group["close"]

    def ema(series: pd.Series, span: int) -> pd.Series:
        return series.ewm(span=span, adjust=False).mean()

    group["ema_50"] = ema(close, EMA_PERIOD)
    group["macd"] = ema(close, MACD_FAST) - ema(close, MACD_SLOW)
    group["macd_signal"] = ema(group["macd"], MACD_SIGNAL)
    group["macd_hist"] = group["macd"] - group["macd_signal"]
    return group


def to_gold(silver: DataFrame, asset: str = "ADA") -> DataFrame:
    df = add_window_indicators(silver.withColumn("asset", F.lit(asset)))
    schema = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in df.schema)
    schema += ", ema_50 double, macd double, macd_signal double, macd_hist double"
    return (
        df.groupBy("asset")
        .applyInPandas(exponential_indicators, schema)
        .select(
            "datetime", "open", "high", "low", "close", "volume", "date",
            "sma_200", "ema_50", "rsi_14", "macd", "macd_signal", "macd_hist",
            "year", "month",
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--SILVER_PATH", required=True)
    parser.add_argument("--GOLD_PATH", required=True)
    args, _ = parser.parse_known_args()  # Glue adds its own arguments

    spark = SparkSession.builder.appName("ada-silver-to-gold").getOrCreate()
    (
        to_gold(spark.read.parquet(args.SILVER_PATH))
        .repartition("year", "month")
        .write.mode("overwrite")
        .partitionBy("year", "month")
        .parquet(args.GOLD_PATH)
    )


if __name__ == "__main__":
    main()
