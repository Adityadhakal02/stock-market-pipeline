import json
import time
import signal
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

INITIAL_DELAY = 1
MAX_DELAY = 60

running = True
fatal_error = False
ws = None


def on_open(ws):
    print("Connected to Alpaca")

    ws.send(json.dumps({
        "action": "auth",
        "key": API_KEY,
        "secret": SECRET_KEY
    }))


def on_message(ws, message):
    global fatal_error

    events = json.loads(message)

    for event in events:

        if event.get("msg") == "authenticated":
            print("Authenticated successfully")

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

        elif event.get("T") == "error":
            print("Alpaca error:", event)

            if event.get("code") in (401, 402):
                fatal_error = True
                ws.close()

        else:
            print(event)


def on_error(ws, error):
    print("WebSocket error:", error)


def on_close(ws, status_code, message):
    print("Connection closed:", status_code, message)


def stop_handler(signum, frame):
    global running

    running = False

    if ws is not None:
        ws.close()


signal.signal(signal.SIGINT, stop_handler)
signal.signal(signal.SIGTERM, stop_handler)


retry_delay = INITIAL_DELAY

try:
    while running and not fatal_error:

        print("Connecting to Alpaca...")

        ws = websocket.WebSocketApp(
            WS_URL,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close
        )

        connection_started = time.monotonic()

        ws.run_forever(
            ping_interval=30,
            ping_timeout=10
        )

        if not running or fatal_error:
            break

        connection_duration = (
            time.monotonic() - connection_started
        )

        # Reset backoff after a sustained session
        if connection_duration >= 60:
            retry_delay = INITIAL_DELAY

        print(f"Reconnecting in {retry_delay} seconds...")

        time.sleep(retry_delay)

        retry_delay = min(
            retry_delay * 2,
            MAX_DELAY
        )

finally:
    producer.close()
    print("Producer stopped.")