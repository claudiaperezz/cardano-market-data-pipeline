import json

import pytest
from binance_kafka_producer import candle_to_message
from timestream_consumer import quote_record, vwap_record
from vwap_streaming_job import compute_vwap, parse_quotes


def candle(closed=True):
    return {"k": {"s": "ADAUSDT", "T": 1773422039999, "c": "0.2719", "v": "4362.3", "x": closed}}


def test_only_closed_candles_become_messages():
    assert candle_to_message(candle(closed=False)) is None
    assert candle_to_message(candle()) == {
        "symbol": "ADAUSDT",
        "@timestamp": "2026-03-13T17:13:59Z",
        "timestamp_ms": 1773422039999,
        "close": 0.2719,
        "volume": 4362.3,
    }


def test_vwap_is_weighted_by_volume_in_each_window(spark):
    def message(time, close, volume):
        value = {"symbol": "ADAUSDT", "@timestamp": time, "timestamp_ms": 0, "close": close, "volume": volume}
        return (json.dumps(value),)

    raw = spark.createDataFrame(
        [
            message("2026-03-17T18:40:59Z", 0.20, 100.0),
            message("2026-03-17T18:44:59Z", 0.30, 300.0),
            message("2026-03-17T18:45:59Z", 0.40, 50.0),
            message("2026-03-17T18:46:59Z", 9.99, 0.0),
        ],
        "value string",
    )
    rows = compute_vwap(parse_quotes(raw), 4).orderBy("window_start").collect()
    assert [row.vwap for row in rows] == [pytest.approx(0.275), pytest.approx(0.40)]


def test_timestream_records():
    quote = quote_record("quotes", candle_to_message(candle()), 1)
    assert (quote["MeasureName"], quote["MeasureValue"], quote["Time"]) == ("close", "0.2719", "1773422039999")

    vwap = vwap_record(
        "vwap",
        {
            "symbol": "ADAUSDT",
            "window_start": "2026-03-17T18:40:00.000Z",
            "window_end": "2026-03-17T18:45:00.000Z",
            "vwap": 0.2861,
        },
        2,
    )
    assert vwap["Time"] == "1773773100000"
    assert vwap["Version"] == 2
    assert {d["Name"] for d in vwap["Dimensions"]} == {"symbol", "source_topic", "window_start", "window_end"}
