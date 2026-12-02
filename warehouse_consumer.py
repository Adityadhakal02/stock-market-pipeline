"""Kafka -> DuckDB (queryable warehouse) + S3 data lake (batched Parquet).

  python warehouse_consumer.py              # run forever
  python warehouse_consumer.py --no-s3      # DuckDB only

Delivery guarantees
  * Offsets are committed only after a batch is durable in BOTH DuckDB and S3,
    so a crash replays uncommitted records instead of losing them (at-least-once).
  * Replays are harmless: DuckDB upserts on the natural key, and each S3 file is
    named by its batch's FIRST offset. Every replay starts at a batch boundary,
    so a replayed batch overwrites the same S3 key (no duplicate files).

Free-tier friendly: one S3 upload per topic per flush (every --flush-records
records or --flush-seconds seconds), instead of one upload per message.
"""
import argparse
import io
import json
import signal
import time
from collections import defaultdict

import boto3
import pandas as pd
from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata, TopicPartition

import config
import warehouse
from normalizer import normalize_news, normalize_record

parser = argparse.ArgumentParser()
parser.add_argument("--no-s3", action="store_true")
parser.add_argument("--flush-records", type=int, default=50000)
parser.add_argument("--flush-seconds", type=int, default=3600)
parser.add_argument("--group", default="stock-warehouse")
args = parser.parse_args()

s3 = None if args.no_s3 else boto3.Session(
    profile_name=config.AWS_PROFILE, region_name=config.AWS_REGION).client("s3")

consumer = KafkaConsumer(
    config.PRICES_TOPIC, config.NEWS_TOPIC,
    bootstrap_servers=config.KAFKA_BOOTSTRAP,
    group_id=args.group,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    max_poll_records=2000,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

buffers = defaultdict(list)      # TopicPartition -> normalized rows awaiting S3
first_offset = {}                # TopicPartition -> first offset in buffer
next_offset = {}                 # TopicPartition -> offset to commit after flush
last_flush = time.monotonic()
skipped = 0
running = True


def stop(signum, frame):
    global running
    running = False


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)


def flush():
    """Upload buffered batches to S3, then commit offsets for them."""
    global last_flush
    if not next_offset:
        return
    if s3 is not None:
        for tp, rows in buffers.items():
            if not rows:
                continue
            key = (f"lake/{tp.topic}/partition-{tp.partition}/"
                   f"offsets-{first_offset[tp]:012d}.parquet")
            body = io.BytesIO()
            pd.DataFrame(rows).to_parquet(body, index=False)
            s3.put_object(Bucket=config.S3_BUCKET, Key=key, Body=body.getvalue())
            print(f"S3: {key} ({len(rows)} rows)")
    consumer.commit({tp: OffsetAndMetadata(offset, "", -1) for tp, offset in next_offset.items()})
    print("Committed:", {f"{tp.topic}[{tp.partition}]": offset for tp, offset in next_offset.items()})
    buffers.clear()
    first_offset.clear()
    next_offset.clear()
    last_flush = time.monotonic()


try:
    while running:
        batch = consumer.poll(timeout_ms=1000)
        prices, news = [], []
        for tp, messages in batch.items():
            for message in messages:
                try:
                    if tp.topic == config.NEWS_TOPIC:
                        row = normalize_news(message.value)
                        news.append(row)
                    else:
                        row = normalize_record(message.value)
                        prices.append(row)
                except (KeyError, TypeError, ValueError) as error:
                    skipped += 1
                    print(f"Skipping malformed record {tp.topic}@{message.offset}: {error!r}")
                    continue
                finally:
                    first_offset.setdefault(tp, message.offset)
                    next_offset[tp] = message.offset + 1
                buffers[tp].append(row)

        if prices or news:
            con = warehouse.connect()
            try:
                con.begin()
                warehouse.upsert_prices(con, prices)
                warehouse.upsert_news(con, news)
                con.commit()
            finally:
                con.close()
            print(f"DuckDB: +{len(prices)} prices, +{len(news)} news")
            if news:
                try:
                    embedded = warehouse.embed_pending()
                    if embedded:
                        print(f"Embedded {embedded} news articles")
                except Exception as error:          # embeddings are best-effort
                    print(f"Embedding skipped: {error}")

        buffered = sum(len(rows) for rows in buffers.values())
        if s3 is None or buffered >= args.flush_records or (
                next_offset and time.monotonic() - last_flush >= args.flush_seconds):
            flush()
finally:
    try:
        flush()
    finally:
        consumer.close()
        print(f"Consumer stopped. Skipped {skipped} malformed records.")
