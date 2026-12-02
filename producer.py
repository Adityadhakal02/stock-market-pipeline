import argparse
import json
import time

import pandas as pd
from kafka import KafkaProducer

parser = argparse.ArgumentParser(description="Publish indexProcessed.csv rows to Kafka")
parser.add_argument("--limit", type=int, default=10,
                    help="number of rows to send (0 = all rows)")
parser.add_argument("--delay", type=float, default=1.0,
                    help="seconds to sleep between rows (0 = send as fast as possible)")
args = parser.parse_args()

df = pd.read_csv("indexProcessed.csv")
df = df.sort_values("Date", kind="stable")
if args.limit > 0:
    df = df.head(args.limit)

producer = KafkaProducer(
    bootstrap_servers=["127.0.0.1:9092"],
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all",
    linger_ms=20,        # batch messages together for throughput
)

sent = 0
failed = 0


def on_error(exc):
    global failed
    failed += 1
    print(f"Send failed: {exc}")


start = time.monotonic()
total = len(df)

try:
    for record in df.to_dict(orient="records"):
        if args.delay > 0:
            # Slow mode: wait for each ack so partition/offset can be printed.
            metadata = producer.send("stock_market", value=record).get(timeout=10)
            print(f"Published | Partition: {metadata.partition} | Offset: {metadata.offset}")
            time.sleep(args.delay)
        else:
            # Fast mode: send asynchronously; errors are counted via callback.
            producer.send("stock_market", value=record).add_errback(on_error)
        sent += 1
        if args.delay == 0 and sent % 10000 == 0:
            print(f"Queued {sent}/{total} rows ({time.monotonic() - start:.1f}s)")
finally:
    producer.flush()
    producer.close()
    print(f"Done: {sent - failed}/{total} rows published, {failed} failed, "
          f"{time.monotonic() - start:.1f}s")
