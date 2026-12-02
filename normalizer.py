"""Turn every message shape on Kafka into one common schema.

Price records (topic stock_market):
  - CSV rows from indexProcessed.csv           -> source "historical_csv", interval "1d"
  - Alpaca bars ("T": "b"), live or historical -> source/interval from "_source"/"_interval"
    (live IEX bars carry no tag: 1m bars; FAKEPACA bars are the Alpaca test stream)
News records (topic stock_news):
  - Alpaca news articles ("T": "n")
"""
import html
import re


def normalize_csv(record):
    return {
        "symbol": record["Index"],
        "timestamp": record["Date"],
        "open": float(record["Open"]),
        "high": float(record["High"]),
        "low": float(record["Low"]),
        "close": float(record["Close"]),
        "volume": float(record["Volume"]),
        "adjusted_close": float(record["Adj Close"]),
        "close_usd": float(record["CloseUSD"]),
        "source": "historical_csv",
        "interval": "1d"
    }


def normalize_alpaca(record):
    default_source = "alpaca_test" if record["S"] == "FAKEPACA" else "alpaca_iex"
    return {
        "symbol": record["S"],
        "timestamp": record["t"],
        "open": float(record["o"]),
        "high": float(record["h"]),
        "low": float(record["l"]),
        "close": float(record["c"]),
        "volume": float(record["v"]),
        "adjusted_close": None,
        "close_usd": float(record["c"]),
        "source": record.get("_source", default_source),
        "interval": record.get("_interval", "1m")
    }


def normalize_record(record):
    if record.get("T") == "b":
        return normalize_alpaca(record)

    return normalize_csv(record)


_TAG = re.compile(r"<[^>]+>")


def _clean(text):
    return " ".join(html.unescape(_TAG.sub(" ", text or "")).split())


def normalize_news(record):
    return {
        "id": int(record["id"]),
        "created_at": record["created_at"],
        "headline": _clean(record.get("headline")),
        "summary": _clean(record.get("summary")),
        "content": _clean(record.get("content"))[:4000],
        "symbols": list(record.get("symbols") or []),
        "source": record.get("source") or "",
        "url": record.get("url") or "",
    }
