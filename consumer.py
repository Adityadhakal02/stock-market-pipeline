import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "stock_market",
    bootstrap_servers=["127.0.0.1:9092"],
    auto_offset_reset="earliest",
    group_id="stock-consumer",
    enable_auto_commit=False,
    value_deserializer=lambda value: json.loads(
        value.decode("utf-8")
    )
)

try:
    for message in consumer:
        print(f"Partition: {message.partition}")
        print(f"Offset: {message.offset}")
        print(f"Data: {message.value}")
        print("-" * 50)
finally:
    consumer.close()