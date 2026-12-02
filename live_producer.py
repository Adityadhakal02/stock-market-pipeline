"""Stream real-time Alpaca data into Kafka.

  python live_producer.py bars          # 1-minute IEX bars for SYMBOLS (market hours only)
  python live_producer.py bars --test   # Alpaca test stream (FAKEPACA), works 24/7
  python live_producer.py news          # real-time news for SYMBOLS

Reconnects with exponential backoff; stops for good on auth/plan errors.
"""
import argparse
import json
import signal
import time

import websocket
from kafka import KafkaProducer

import config

parser = argparse.ArgumentParser()
parser.add_argument("feed", choices=["bars", "news"])
parser.add_argument("--test", action="store_true", help="use the FAKEPACA test stream (bars only)")
args = parser.parse_args()

if args.feed == "bars":
    url = config.ALPACA_TEST_WS if args.test else config.ALPACA_STOCK_WS
    subscription = {"action": "subscribe", "bars": ["FAKEPACA"] if args.test else config.SYMBOLS}
    topic, message_type = config.PRICES_TOPIC, "b"
else:
    url = config.ALPACA_NEWS_WS
    subscription = {"action": "subscribe", "news": config.SYMBOLS}
    topic, message_type = config.NEWS_TOPIC, "n"

producer = KafkaProducer(
    bootstrap_servers=config.KAFKA_BOOTSTRAP,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all",
    retries=10,                 # ride out a brief tunnel drop
    retry_backoff_ms=1000,
)

INITIAL_DELAY, MAX_DELAY = 1, 60
FATAL_CODES = {401, 402, 403, 405, 406, 409}  # bad keys, plan limits, too many connections
running, fatal_error, ws = True, False, None


def on_open(ws):
    print(f"Connected to {url}")
    ws.send(json.dumps({"action": "auth", "key": config.ALPACA_API_KEY, "secret": config.ALPACA_SECRET_KEY}))


def on_message(ws, message):
    global fatal_error
    for event in json.loads(message):
        kind = event.get("T")
        if kind == "success" and event.get("msg") == "authenticated":
            print("Authenticated; subscribing to", subscription)
            ws.send(json.dumps(subscription))
        elif kind == message_type:
            key = event["S"] if kind == "b" else ",".join(event.get("symbols", [])) or "none"
            try:
                metadata = producer.send(topic, key=key, value=event).get(timeout=30)
            except Exception as error:
                # Kafka unreachable (e.g. tunnel down). Don't pretend it was sent: drop the
                # connection so we reconnect with backoff; backfill.py --since-last
                # (run by run_pipeline.sh) re-fetches anything missed from Alpaca's REST API.
                print(f"Kafka send failed ({error!r}); reconnecting. Gap-fill will recover it.")
                ws.close()
                return
            label = f"{event['S']} close={event['c']} @ {event['t']}" if kind == "b" else event["headline"][:80]
            print(f"Published {label} | offset {metadata.offset}")
        elif kind == "error":
            print("Alpaca error:", event)
            if event.get("code") in FATAL_CODES:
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
        ws = websocket.WebSocketApp(url, on_open=on_open, on_message=on_message,
                                    on_error=on_error, on_close=on_close)
        started = time.monotonic()
        ws.run_forever(ping_interval=30, ping_timeout=10)
        if not running or fatal_error:
            break
        if time.monotonic() - started >= 60:   # healthy session: reset backoff
            retry_delay = INITIAL_DELAY
        print(f"Reconnecting in {retry_delay}s...")
        time.sleep(retry_delay)
        retry_delay = min(retry_delay * 2, MAX_DELAY)
finally:
    producer.flush()
    producer.close()
    print("Producer stopped.")
