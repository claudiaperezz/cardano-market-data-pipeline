"""Create the Glue database and one crawler per data lake layer, run them and wait.

    python run_glue_crawler.py                 # bronze, silver and gold
    python run_glue_crawler.py silver gold     # only some layers
"""

import os
import sys
import time

import boto3
from dotenv import load_dotenv


def ensure_database(glue, name: str) -> None:
    try:
        glue.get_database(Name=name)
        print(f"[OK] Database exists: {name}")
    except glue.exceptions.EntityNotFoundException:
        glue.create_database(DatabaseInput={"Name": name})
        print(f"[CREATE] Database created: {name}")


def ensure_crawler(glue, name: str, role: str, database: str, target: str, prefix: str) -> None:
    try:
        glue.get_crawler(Name=name)
        print(f"[OK] Crawler exists: {name}")
    except glue.exceptions.EntityNotFoundException:
        glue.create_crawler(
            Name=name,
            Role=role,
            DatabaseName=database,
            Targets={"S3Targets": [{"Path": target}]},
            TablePrefix=prefix,
            SchemaChangePolicy={
                "UpdateBehavior": "UPDATE_IN_DATABASE",
                "DeleteBehavior": "DEPRECATE_IN_DATABASE",
            },
            RecrawlPolicy={"RecrawlBehavior": "CRAWL_EVERYTHING"},
        )
        print(f"[CREATE] Crawler created: {name}")


def start_crawler(glue, name: str) -> None:
    try:
        glue.start_crawler(Name=name)
        print(f"[START] Crawler started: {name}")
    except glue.exceptions.CrawlerRunningException:
        print(f"[INFO] Crawler already running: {name}")


def wait_until_finished(glue, name: str, poll_seconds: int = 10) -> None:
    while True:
        crawler = glue.get_crawler(Name=name)["Crawler"]
        last = crawler.get("LastCrawl", {})
        print(f"[POLL] state={crawler['State']} last_status={last.get('Status')}")
        if crawler["State"] == "READY":
            if last.get("Status") == "FAILED":
                raise RuntimeError(f"Crawler failed: {last.get('ErrorMessage', 'unknown error')}")
            print("[DONE] Crawler finished")
            return
        time.sleep(poll_seconds)


def main(layers: list[str]) -> None:
    load_dotenv()
    bucket, asset = os.environ["S3_BUCKET"], os.getenv("ASSET_FOLDER", "cardano")
    database = os.environ["GLUE_DATABASE"]
    crawler_prefix = os.environ["GLUE_CRAWLER_PREFIX"]
    table_prefix = os.getenv("GLUE_TABLE_PREFIX", "ada")

    session = boto3.Session(
        profile_name=os.getenv("AWS_PROFILE") or None, region_name=os.getenv("AWS_REGION")
    )
    glue = session.client("glue")
    ensure_database(glue, database)

    for layer in layers:
        crawler = f"{crawler_prefix}_{layer}"
        ensure_crawler(
            glue,
            name=crawler,
            role=os.environ["GLUE_ROLE"],
            database=database,
            target=f"s3://{bucket}/{layer}/{asset}/",
            prefix=f"{table_prefix}_{layer}_",
        )
        start_crawler(glue, crawler)
        wait_until_finished(glue, crawler)
        print(f"[RESULT] {database}: tables starting with {table_prefix}_{layer}_")


if __name__ == "__main__":
    main(sys.argv[1:] or ["bronze", "silver", "gold"])
