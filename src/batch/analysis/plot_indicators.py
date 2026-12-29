"""Plot the gold table: price with SMA 200 and EMA 50, RSI 14 and MACD.

    python plot_indicators.py lake/gold indicators.png
"""

import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd


def main(gold_path: str, output: str) -> None:
    df = pd.read_parquet(gold_path).sort_values("datetime")
    fig, (price, rsi, macd) = plt.subplots(
        3, 1, figsize=(12, 9), sharex=True, height_ratios=[3, 1.3, 1.3]
    )

    price.plot(df["datetime"], df["close"], color="#9bb8d3", lw=1, label="Close")
    price.plot(df["datetime"], df["sma_200"], color="#d9822b", label="SMA 200")
    price.plot(df["datetime"], df["ema_50"], color="#1f4e79", label="EMA 50")
    price.set_ylabel("ADA/USD")
    price.legend(frameon=False)

    rsi.plot(df["datetime"], df["rsi_14"], color="#1f4e79", lw=0.9)
    for level in (30, 70):
        rsi.axhline(level, color="#d9822b", lw=0.9, ls="--")
    rsi.set_ylabel("RSI 14")

    macd.plot(df["datetime"], df["macd"], color="#1f4e79", lw=1, label="MACD")
    macd.plot(df["datetime"], df["macd_signal"], color="#d9822b", lw=1, label="Signal")
    macd.axhline(0, color="#999999", lw=0.7)
    macd.set_ylabel("MACD")
    macd.legend(frameon=False, ncols=2)

    for axis in (price, rsi, macd):
        axis.grid(alpha=0.25)
        axis.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(output, dpi=150)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "indicators.png")
