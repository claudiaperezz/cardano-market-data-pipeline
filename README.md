# Cardano market data pipeline

A data pipeline on AWS that follows the price of Cardano (ADA) in two ways: four years of daily history with technical indicators, and a live feed that updates a dashboard every minute.

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white) ![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white) ![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?logo=apachekafka&logoColor=white) ![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Glue%20%7C%20Athena%20%7C%20Timestream-232F3E) ![Grafana](https://img.shields.io/badge/Grafana-F46800?logo=grafana&logoColor=white)

![Closing price of ADA and VWAP moving in a live Grafana panel](docs/images/grafana_live.gif)

*The live panel in Grafana, sped up: closing price every minute and VWAP every five minutes.*

## Architecture

![Batch path from TradingView to QuickSight and streaming path from Binance to Grafana](docs/images/architecture.svg)

### Batch path

1. **Ingestion.** A Python script downloads daily candles from TradingView, fills gaps, removes duplicates, caps outliers and uploads one CSV file per month to S3.
2. **Bronze to silver.** A Spark job on AWS Glue sets the column types and rewrites the data as Parquet, partitioned by year and month.
3. **Silver to gold.** A second job adds the indicators: SMA 200, EMA 50, RSI 14 and MACD (12, 26, 9).
4. **Catalog and analysis.** Glue crawlers register each layer as a table, which is queried with SQL in Athena and shown in QuickSight.

### Streaming path

1. **Producer.** It listens to the Binance WebSocket and publishes each one-minute candle to Kafka, but only once the candle is closed, so no value changes afterwards.
2. **VWAP.** Spark Structured Streaming groups the candles in five-minute windows and calculates the average price weighted by volume. It waits up to 10 minutes for late events and publishes the result to a second topic.
3. **Storage.** A consumer reads both topics and writes each one to its own Timestream table.
4. **Dashboard.** Grafana draws both series and refreshes every few seconds.

## Results

| Price and volume | Trend: EMA 50 and SMA 200 |
|---|---|
| ![Closing price and volume](docs/images/quicksight_close_volume.png) | ![EMA 50 and SMA 200](docs/images/quicksight_sma_ema.png) |
| **Momentum: RSI 14 with its 30 and 70 limits** | **MACD, signal line and crossings** |
| ![RSI 14](docs/images/quicksight_rsi.png) | ![MACD and signal](docs/images/quicksight_macd.png) |

*QuickSight dashboards built on the gold table: 1,461 days, from January 2022 to December 2025.*

- The EMA 50 falls below the SMA 200 in February 2022 and stays there until April 2023. The rally of November 2024 starts with an upward crossing that lasts until April 2025.
- A crossing is not always the start of a trend. Two of the upward ones, in April 2023 and August 2025, reverse in less than three months.
- The indicators were compared with the ones on TradingView. The averages and the MACD follow the same curves. The RSI has the same shape but reaches higher peaks and lower troughs, because this one uses simple averages and TradingView uses Wilder's smoothing.

## Two decisions worth explaining

**The EMA does not fit in a normal Spark window.** Each value depends on the previous one, so it cannot be calculated from a fixed number of rows. The first version approximated it with a 50-day average. The final one passes the whole ordered series to pandas inside the Spark job, which gives the exact value.

**A VWAP window changes while it is open.** Spark publishes a new value for the same window after every candle. Each record is sent to Timestream with an increasing version, so the latest value replaces the earlier one instead of being rejected as a duplicate.

## Repository

```text
src/batch/ingestion/     download, cleaning and upload to S3
src/batch/glue_jobs/     bronze to silver, silver to gold
src/batch/catalog/       Glue database and crawlers
src/batch/analysis/      charts of the gold table
src/streaming/           Binance producer, VWAP job, Timestream consumer
notebooks/               the Glue notebook where the gold layer was first built
tests/                   indicators, VWAP and message formats
docs/                    setup guide, images and presentation (Spanish)
```

## Run it

The batch transformations and the tests run on a laptop, without AWS:

```bash
pip install -r requirements.txt
pytest
```

The [setup guide](docs/setup.md) covers the full system: S3, Glue, Kafka, Timestream and Grafana.

## About this version

The project was developed in the university's AWS account, partly in cloud notebooks. For this repository the scripts were cleaned up, and credentials and account details were moved to environment variables. Two scripts were not kept at the time and have been rewritten from the project reports: `bronze_to_silver.py` and `timestream_consumer.py`. The VWAP now keeps four decimals instead of two, because ADA trades well below one dollar.

The published code was checked in two ways:

- The batch jobs were run on four years of public Binance data for ADA/USDT. The results are close to the original table: for 1 September 2023, an SMA 200 of 0.3372 against 0.3375 and an RSI of 42.9 against 43.1. The small gap comes from the data source, since the project used ADA/USD.
- The streaming path was run from end to end against a local Kafka broker with authentication, with simulated candles and a stand-in for Timestream. It has not been run again on AWS.

## Limits

- Outlier capping changes real prices: 13 days of January 2022 are cut to about 1.25 dollars.
- The SMA 200 of the first 199 days uses fewer than 200 values, because the history starts in January 2022.
- It is a study project. It describes the market and does not give investment advice.

University team project for Big Data Processing Technologies, Comillas ICAI.
