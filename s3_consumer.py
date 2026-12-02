import os
from kafka.structs import TopicPartition, OffsetAndMetadata
from normalizer import normalize_record
import json
import boto3
from kafka import KafkaConsumer

BUCKET_NAME = "stock-market-pipeline-aditya-001"

session = boto3.Session(
    profile_name="kafka-stock-pipeline",
    region_name="us-east-2"
)

s3 = session.client("s3")

consumer = KafkaConsumer(
    "stock_market",
    bootstrap_servers=["127.0.0.1:9092"],
    auto_offset_reset="earliest",
    group_id="stock-s3-consumer",
    enable_auto_commit=False,
    # Each record costs an S3 upload + a commit round trip (~0.1s), so keep
    # poll batches small enough to finish well inside max_poll_interval_ms.
    max_poll_records=50,
    max_poll_interval_ms=600000,
    value_deserializer=lambda value: json.loads(
        value.decode("utf-8")
    )
)

try:
    for message in consumer:

        normalized = normalize_record(message.value)

        key = (
            f"normalized/stock_market/"
            f"partition-{message.partition}/"
            f"offset-{message.offset}.json"
        )

        s3.put_object(
            Bucket=BUCKET_NAME,
            Key=key,
            Body=json.dumps(normalized),
            ContentType="application/json"
        )

        print(f"Uploaded: {key}")

        #TEMPORARY CRASH TEST

        # print("Simulating crash...", flush=True)
        # os._exit(1)
        
        tp = TopicPartition(message.topic, message.partition)

        offset_info = OffsetAndMetadata(
            message.offset + 1,
            "",
            -1
        )

        consumer.commit({tp:offset_info})
        
        print(f"Committed offset: {message.offset + 1}")

        

except KeyboardInterrupt:
    print("Stopping consumer...")

finally:
    consumer.close()

