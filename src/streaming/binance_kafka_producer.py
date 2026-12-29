"""Publish closed one-minute ADAUSDT candles from the Binance WebSocket to Kafka."""

import json
import os
from datetime import datetime, timezone

from dotenv import load_dotenv


def ms_to_utc_z(ms: int) -> str:
    """Unix milliseconds to a UTC string such as 2026-03-09T11:21:00Z."""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def candle_to_message(event: dict) -> dict | None:
    """Message for a closed candle, or None while the candle is still open."""
    candle = event["k"]
    if not candle["x"]:
        return None
    return {
        "symbol": candle["s"],
        "@timestamp": ms_to_utc_z(candle["T"]),
        "timestamp_ms": candle["T"],
        "close": float(candle["c"]),
        "volume": float(candle["v"]),
    }


def create_producer():
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=os.environ["KAFKA_USERNAME"],
        sasl_plain_password=os.environ["KAFKA_PASSWORD"],
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )


def main() -> None:
    from binance import Client, ThreadedWebsocketManager

    load_dotenv()
    topic = os.getenv("KAFKA_QUOTES_TOPIC", "imat3b-ADA")
    symbol = os.getenv("BINANCE_SYMBOL", "ADAUSDT")
    producer = create_producer()

    def handle_kline(event: dict) -> None:
        try:
            message = candle_to_message(event)
            if message is None:
                return
            producer.send(topic, key=message["symbol"], value=message)
            producer.flush()
            print(f"Sent: {message}")
        except Exception as error:  # keep listening if one event fails
            print(f"Could not process event: {error}")

    sockets = ThreadedWebsocketManager()
    sockets.start()
    sockets.start_kline_socket(
        symbol=symbol, interval=Client.KLINE_INTERVAL_1MINUTE, callback=handle_kline
    )
    try:
        input(f"Listening to {symbol} candles. Press ENTER to stop.\n")
    finally:
        sockets.stop()
        producer.close()


if __name__ == "__main__":
    main()
