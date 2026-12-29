"""Read the quotes and VWAP topics from Kafka and store both series in Amazon Timestream."""

import json
import os
import time
from datetime import datetime

from dotenv import load_dotenv


def iso_to_ms(value: str) -> int:
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)


def dimension(name: str, value: str) -> dict:
    return {"Name": name, "Value": value}


def quote_record(topic: str, message: dict, version: int) -> dict:
    return {
        "Dimensions": [
            dimension("symbol", message["symbol"]),
            dimension("source_topic", topic),
        ],
        "MeasureName": "close",
        "MeasureValue": str(message["close"]),
        "MeasureValueType": "DOUBLE",
        "Time": str(message["timestamp_ms"]),
        "TimeUnit": "MILLISECONDS",
        "Version": version,
    }


def vwap_record(topic: str, message: dict, version: int) -> dict:
    """The point is placed at the end of its window."""
    return {
        "Dimensions": [
            dimension("symbol", message["symbol"]),
            dimension("source_topic", topic),
            dimension("window_start", message["window_start"]),
            dimension("window_end", message["window_end"]),
        ],
        "MeasureName": "vwap",
        "MeasureValue": str(message["vwap"]),
        "MeasureValueType": "DOUBLE",
        "Time": str(iso_to_ms(message["window_end"])),
        "TimeUnit": "MILLISECONDS",
        # Spark sends a new value every time an open window changes. Timestream only
        # replaces a stored point if the new record has a higher version.
        "Version": version,
    }


def main() -> None:
    import boto3
    from kafka import KafkaConsumer

    load_dotenv()
    database = os.environ["TIMESTREAM_DATABASE"]
    quotes_topic = os.getenv("KAFKA_QUOTES_TOPIC", "imat3b-ADA")
    vwap_topic = os.getenv("KAFKA_VWAP_TOPIC", "imat3b-ADA-VWAP")
    routes = {
        quotes_topic: (os.getenv("TIMESTREAM_QUOTES_TABLE", "ADA_BIC_quotes_raw"), quote_record),
        vwap_topic: (os.getenv("TIMESTREAM_VWAP_TABLE", "ADA_BIC_vwap"), vwap_record),
    }

    session = boto3.Session(
        profile_name=os.getenv("AWS_PROFILE") or None,
        region_name=os.getenv("TIMESTREAM_REGION", "eu-west-1"),
    )
    timestream = session.client("timestream-write")
    consumer = KafkaConsumer(
        *routes,
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=os.environ["KAFKA_USERNAME"],
        sasl_plain_password=os.environ["KAFKA_PASSWORD"],
        group_id=os.getenv("KAFKA_GROUP_ID", "ada-timestream-writer"),
        auto_offset_reset="latest",
    )

    print(f"Consuming {', '.join(routes)}")
    try:
        for item in consumer:
            table, build = routes[item.topic]
            try:
                record = build(item.topic, json.loads(item.value), time.time_ns() // 1_000_000)
                timestream.write_records(DatabaseName=database, TableName=table, Records=[record])
                print(f"{table}: {record['MeasureName']}={record['MeasureValue']}")
            except (KeyError, ValueError) as error:
                print(f"Skipped invalid message in {item.topic}: {error}")
            except timestream.exceptions.RejectedRecordsException as error:
                print(f"Timestream rejected a record: {error.response['RejectedRecords']}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
