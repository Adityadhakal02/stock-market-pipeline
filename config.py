"""Shared settings for the pipeline. Secrets come from .env (never commit it)."""
from pathlib import Path

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parent
_env = dotenv_values(ROOT / ".env")


def env(name, default=None):
    value = _env.get(name, default)
    return value.strip() if isinstance(value, str) else value


# --- Kafka (on EC2, reached through the SSH tunnel on localhost) -------------
KAFKA_BOOTSTRAP = [env("KAFKA_BOOTSTRAP", "127.0.0.1:9092")]
PRICES_TOPIC = "stock_market"   # CSV rows, historical bars, live bars
NEWS_TOPIC = "stock_news"       # Alpaca news articles

# --- Alpaca (free plan: IEX feed + news) ------------------------------------
ALPACA_API_KEY = env("ALPACA_API_KEY")
ALPACA_SECRET_KEY = env("ALPACA_SECRET_KEY")
ALPACA_HEADERS = {"APCA-API-KEY-ID": ALPACA_API_KEY, "APCA-API-SECRET-KEY": ALPACA_SECRET_KEY}
ALPACA_DATA_URL = "https://data.alpaca.markets"
ALPACA_STOCK_WS = "wss://stream.data.alpaca.markets/v2/iex"
ALPACA_TEST_WS = "wss://stream.data.alpaca.markets/v2/test"   # FAKEPACA, streams 24/7
ALPACA_NEWS_WS = "wss://stream.data.alpaca.markets/v1beta1/news"

SYMBOLS = env("SYMBOLS", "AAPL,MSFT,NVDA,AMZN,GOOGL,META,TSLA,SPY").split(",")

# --- Storage -----------------------------------------------------------------
DUCKDB_PATH = ROOT / "data" / "warehouse.duckdb"
S3_BUCKET = env("S3_BUCKET", "stock-market-pipeline-aditya-001")
AWS_PROFILE = env("AWS_PROFILE", "kafka-stock-pipeline")
AWS_REGION = env("AWS_REGION", "us-east-2")

# --- Gemini (free tier) ------------------------------------------------------
GEMINI_API_KEY = env("GEMINI_API_KEY")
GEMINI_MODEL = env("GEMINI_MODEL")              # chosen after listing models
GEMINI_EMBED_MODEL = env("GEMINI_EMBED_MODEL")
EMBED_DIM = 768
