# Setup

You need Python 3.10 or later, Java 17 or 21 for Spark, and, to run the whole system, an AWS account and a Kafka broker with SASL/PLAIN authentication.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
cp .env.example .env             # then fill in your own values
```

AWS credentials come from the profile in `AWS_PROFILE` or from the default chain. Nothing is stored in the code.

## Batch path

**1. Download the history and upload it to the bronze layer**

The download uses [TradingView-Data](https://github.com/ravalmeet/TradingView-Data), a third-party library that is not copied here. Clone it and put its `TradingviewData` folder on your `PYTHONPATH`.

```bash
python src/batch/ingestion/fetch_historical_data.py
```

**2. Build the silver and gold layers**

Create two AWS Glue Spark jobs (Glue 5.0) with the scripts in `src/batch/glue_jobs/` and these job parameters:

| Job | Parameters |
|---|---|
| `bronze_to_silver.py` | `--BRONZE_PATH s3://your-bucket/bronze/cardano/ --SILVER_PATH s3://your-bucket/silver/cardano/` |
| `silver_to_gold.py` | `--SILVER_PATH s3://your-bucket/silver/cardano/ --GOLD_PATH s3://your-bucket/gold/cardano/` |

The scripts do not import anything from Glue, so they also run on a laptop against local folders:

```bash
python src/batch/glue_jobs/bronze_to_silver.py --BRONZE_PATH data --SILVER_PATH lake/silver
python src/batch/glue_jobs/silver_to_gold.py --SILVER_PATH lake/silver --GOLD_PATH lake/gold
python src/batch/analysis/plot_indicators.py lake/gold indicators.png
```

The last command draws this chart, here with public Binance data for ADA/USDT:

![Price with SMA 200 and EMA 50, RSI 14 and MACD](images/indicators.png)

**3. Register the tables**

```bash
python src/batch/catalog/run_glue_crawler.py
```

After that, the tables can be queried in Athena and used as a QuickSight dataset. The Glue role needs access to the bucket and to the Data Catalog.

## Streaming path

Create the two topics, with one partition and replication factor 1. `client.properties` holds the SASL settings of your broker and is ignored by Git.

```bash
for topic in imat3b-ADA imat3b-ADA-VWAP; do
  kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
    --command-config client.properties \
    --create --topic "$topic" --partitions 1 --replication-factor 1
done
```

Then start each part in its own terminal:

```bash
python src/streaming/vwap_streaming_job.py
python src/streaming/timestream_consumer.py
python src/streaming/binance_kafka_producer.py
```

The Timestream database and its two tables must exist first. In Grafana, add the Amazon Timestream data source and one query per table, with the measures `close` and `vwap`.

> AWS closed Timestream for LiveAnalytics to new customers on 20 June 2025 ([notice](https://docs.aws.amazon.com/timestream/latest/developerguide/AmazonTimestreamForLiveAnalytics-availability-change.html)). With an account that does not have access, the consumer needs a different time-series database.
