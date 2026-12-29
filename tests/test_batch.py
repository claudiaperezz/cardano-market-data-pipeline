import numpy as np
import pandas as pd
import pytest
from bronze_to_silver import to_silver
from fetch_historical_data import clean, write_partitions
from silver_to_gold import to_gold


@pytest.fixture
def candles():
    dates = pd.date_range("2022-01-01", periods=300, name="datetime")
    close = 0.5 + 0.1 * np.sin(np.arange(300) / 9) + 0.0005 * np.arange(300)
    return pd.DataFrame(
        {"open": close, "high": close + 0.01, "low": close - 0.01, "close": close, "volume": 1000.0},
        index=dates,
    )


def test_clean_fills_gaps_removes_duplicates_and_caps_outliers(candles):
    raw = candles.assign(symbol="ADAUSD")
    raw.iloc[10, raw.columns.get_loc("close")] = np.nan
    raw.iloc[20, raw.columns.get_loc("close")] = 50.0
    raw = pd.concat([raw, raw.iloc[[30]]])
    result = clean(raw, "2022-01-01", "2022-06-30")
    assert "symbol" not in result
    assert len(result) == 181
    assert result["close"].notna().all()
    assert result["close"].max() < 1.5


def test_batch_path_from_csv_to_gold(candles, spark, tmp_path):
    write_partitions(candles, str(tmp_path / "bronze"))
    silver = to_silver(spark.read.option("header", True).csv(str(tmp_path / "bronze")))
    assert dict(silver.dtypes)["datetime"] == "timestamp"
    assert dict(silver.dtypes)["close"] == "double"

    gold = to_gold(silver).toPandas().sort_values("datetime").set_index("datetime")
    close = candles["close"]
    assert len(gold) == len(candles)

    np.testing.assert_allclose(gold["sma_200"].iloc[-1], close.iloc[-200:].mean())

    ema = close.iloc[0]
    for value in close.iloc[1:]:
        ema = value * 2 / 51 + ema * (1 - 2 / 51)
    np.testing.assert_allclose(gold["ema_50"].iloc[-1], ema)

    change = close.diff().iloc[-14:]
    gain, loss = change[change > 0].sum(), -change[change < 0].sum()
    np.testing.assert_allclose(gold["rsi_14"].iloc[-1], 100 - 100 / (1 + gain / loss))
    np.testing.assert_allclose(gold["macd_hist"], gold["macd"] - gold["macd_signal"])
