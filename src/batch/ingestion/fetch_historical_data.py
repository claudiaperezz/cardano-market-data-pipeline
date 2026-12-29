"""Download daily ADA candles from TradingView, clean them and upload them to S3.

Files are partitioned as year=YYYY/month=M/data.csv, both locally and in the bronze layer.
"""

import os

import boto3
import pandas as pd
from dotenv import load_dotenv


def download(symbol: str, exchange: str, n_bars: int) -> pd.DataFrame:
    # Third-party helper, not bundled here. See docs/setup.md.
    from TradingviewData import Interval, TradingViewData

    return TradingViewData().get_hist(
        symbol=symbol, exchange=exchange, interval=Interval.daily, n_bars=n_bars
    )


def clean(df: pd.DataFrame, start: str, end: str) -> pd.DataFrame:
    df = df.copy()
    if "time" in df.columns:
        df = df.set_index("time")
    df.index = pd.to_datetime(df.index).normalize()
    df.index.name = "datetime"
    df = df.sort_index().loc[start:end]

    df = df.drop(columns=["symbol", "exchange"], errors="ignore")
    df = df.interpolate(method="time").dropna()
    df = df[~df.index.duplicated(keep="first")]

    # Cap closing prices outside the interquartile range fences.
    q1, q3 = df["close"].quantile([0.25, 0.75])
    iqr = q3 - q1
    df["close"] = df["close"].clip(q1 - 1.5 * iqr, q3 + 1.5 * iqr)
    return df


def write_partitions(df: pd.DataFrame, base_path: str) -> list[str]:
    paths = []
    for (year, month), part in df.groupby([df.index.year, df.index.month]):
        folder = os.path.join(base_path, f"year={year}", f"month={month}")
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, "data.csv")
        part.to_csv(path)
        paths.append(path)
    return paths


def upload(paths: list[str], base_path: str, bucket: str, prefix: str, s3) -> None:
    for path in paths:
        relative = os.path.relpath(path, base_path).replace("\\", "/")
        key = f"{prefix.strip('/')}/{relative}".lstrip("/")
        s3.upload_file(path, bucket, key)
        print(f"Uploaded s3://{bucket}/{key}")


def main() -> None:
    load_dotenv()
    base_path = os.getenv("LOCAL_OUTPUT_DIR", "data")
    raw = download(
        os.getenv("MARKET_SYMBOL", "ADAUSD"),
        os.getenv("MARKET_EXCHANGE", "BINANCE"),
        int(os.getenv("HISTORICAL_BARS", "2000")),
    )
    df = clean(
        raw, os.getenv("START_DATE", "2022-01-01"), os.getenv("END_DATE", "2025-12-31")
    )
    paths = write_partitions(df, base_path)
    print(f"{len(df)} daily candles written to {len(paths)} files")

    session = boto3.Session(
        profile_name=os.getenv("AWS_PROFILE") or None, region_name=os.getenv("AWS_REGION")
    )
    upload(
        paths,
        base_path,
        os.environ["S3_BUCKET"],
        "bronze/" + os.getenv("ASSET_FOLDER", "cardano"),
        session.client("s3"),
    )


if __name__ == "__main__":
    main()
