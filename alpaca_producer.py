import json
import websocket
from dotenv import dotenv_values
from pathlib import Path
from kafka import KafkaProducer

config = dotenv_values(
    Path(__file__).resolve().parent / ".env"
)

API_KEY = config["ALPACA_API_KEY"].strip()
SECRET_KEY = config["ALPACA_SECRET_KEY"].strip()
WS_URL = config["ALPACA_WS_URL"].strip()

producer = KafkaProducer(
    bootstrap_servers=["127.0.0.1:9092"],
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)


def on_open(ws):
    print("Connected to Alpaca")

    ws.send(json.dumps({
        "action": "auth",
        "key": API_KEY,
        "secret": SECRET_KEY
    }))


def on_message(ws, message):
    events = json.loads(message)

    for event in events:

        if event.get("msg") == "authenticated":
            ws.send(json.dumps({
                "action": "subscribe",
                "bars": ["FAKEPACA"]
            }))

        elif event.get("T") == "b":

            metadata = producer.send(
                "stock_market",
                value=event
            ).get(timeout=10)

            print(
                f"Published {event['S']} | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset}"
            )

        else:
            print(event)


def on_error(ws, error):
    print("Error:", error)


def on_close(ws, status_code, message):
    print("Connection closed:", status_code, message)


ws = websocket.WebSocketApp(
    WS_URL,
    on_open=on_open,
    on_message=on_message,
    on_error=on_error,
    on_close=on_close
)

try:
    ws.run_forever()
finally:
    producer.close()