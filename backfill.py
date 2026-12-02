"""Backfill history from Alpaca's REST API into Kafka (same path as live data).

  python backfill.py bars --start 2020-01-01              # daily IEX bars for SYMBOLS
  python backfill.py bars --timeframe 1Min --since-last   # fill gaps in today's live 1-minute bars
  python backfill.py news --days 30                       # recent news for SYMBOLS
  python backfill.py news --since-last                    # only news newer than the warehouse has

Gap-filled minute bars use the same key as live bars (source 'alpaca_iex', interval '1m'),
so the warehouse upsert merges them with whatever the live stream already delivered.
"""
import argparse
import json
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

import config
import warehouse

TIMEFRAMES = {  # Alpaca timeframe -> (source, interval, price adjustment)
    "1Day": ("alpaca_historical", "1d", "all"),
    "1Min": ("alpaca_iex", "1m", "raw"),     # raw = same prices the live stream sends
}
MAX_GAP = timedelta(days=3)                  # --since-last never looks back further than this


def fetch_pages(path, params, items_key):
    """Yield items from a paginated Alpaca data endpoint."""
    params = dict(params)
    while True:
        url = f"{config.ALPACA_DATA_URL}{path}?{urllib.parse.urlencode(params)}"
        request = urllib.request.Request(url, headers=config.ALPACA_HEADERS)
        with urllib.request.urlopen(request, timeout=30) as response:
            page = json.loads(response.read())
        yield page.get(items_key) or ({} if items_key == "bars" else [])
        if not page.get("next_page_token"):
            return
        params["page_token"] = page["next_page_token"]


def last_in_warehouse(sql, params=()):
    """Latest timestamp already stored (naive UTC), or None."""
    con = warehouse.connect(read_only=True)
    try:
        return con.execute(sql, list(params)).fetchone()[0]
    except Exception:              # table missing on a fresh install
        return None
    finally:
        con.close()


def iso(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def gap_start(last, default_start):
    """Resume from the newest stored record, but never further back than MAX_GAP."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    if last is None:
        return default_start
    return iso(max(last, now - MAX_GAP))


parser = argparse.ArgumentParser()
parser.add_argument("what", choices=["bars", "news"])
parser.add_argument("--start", default="2020-01-01", help="bars: first date (YYYY-MM-DD)")
parser.add_argument("--timeframe", choices=list(TIMEFRAMES), default="1Day")
parser.add_argument("--days", type=int, default=30, help="news: how many days back")
parser.add_argument("--since-last", action="store_true",
                    help="start from the newest record already in the warehouse (gap fill)")
args = parser.parse_args()

producer = KafkaProducer(
    bootstrap_servers=config.KAFKA_BOOTSTRAP,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all",
    linger_ms=20,
)
sent = 0
try:
    if args.what == "bars":
        source, interval, adjustment = TIMEFRAMES[args.timeframe]
        start = args.start
        if args.since_last:
            today = iso(datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0))
            last = last_in_warehouse("SELECT max(ts) FROM prices WHERE source = ? AND interval = ?",
                                     (source, interval))
            start = gap_start(last, today if interval == "1m" else args.start)
        params = {"symbols": ",".join(config.SYMBOLS), "timeframe": args.timeframe, "start": start,
                  "feed": "iex", "adjustment": adjustment, "limit": 10000}
        for bars_by_symbol in fetch_pages("/v2/stocks/bars", params, "bars"):
            for symbol, bars in bars_by_symbol.items():
                for bar in bars:
                    bar.update({"T": "b", "S": symbol, "_source": source, "_interval": interval})
                    producer.send(config.PRICES_TOPIC, key=symbol, value=bar)
                    sent += 1
        print(f"{args.timeframe} bars from {start}: queued {sent}")
    else:
        start = iso(datetime.now(timezone.utc) - timedelta(days=args.days))
        if args.since_last:
            start = gap_start(last_in_warehouse("SELECT max(created_at) FROM news"), start)
        params = {"symbols": ",".join(config.SYMBOLS), "start": start, "limit": 50,
                  "include_content": "true", "sort": "asc"}
        for articles in fetch_pages("/v1beta1/news", params, "news"):
            for article in articles:
                article["T"] = "n"
                producer.send(config.NEWS_TOPIC, key=",".join(article.get("symbols", [])) or "none",
                              value=article)
                sent += 1
        print(f"News from {start}: queued {sent}")
finally:
    producer.flush()
    producer.close()
    print(f"Done: {sent} {args.what} records sent to Kafka")
