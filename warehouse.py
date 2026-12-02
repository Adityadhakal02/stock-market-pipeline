"""Local DuckDB warehouse: schema, idempotent upserts, and news embeddings.

DuckDB allows one writer process at a time, so every caller opens a short-lived
connection (see connect()) and readers retry briefly if the consumer is mid-write.

  python warehouse.py stats     # row counts
  python warehouse.py embed     # embed any news articles that lack an embedding
  python warehouse.py reembed   # clear and redo all embeddings (after changing document_text)
"""
import sys
import time
from datetime import datetime, timezone

import duckdb
import pandas as pd

import config

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS prices (
    symbol VARCHAR NOT NULL,
    ts TIMESTAMP NOT NULL,            -- UTC
    interval VARCHAR NOT NULL,        -- '1d' or '1m'
    source VARCHAR NOT NULL,          -- historical_csv | alpaca_historical | alpaca_iex | alpaca_test
    open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE,
    adjusted_close DOUBLE, close_usd DOUBLE,
    PRIMARY KEY (symbol, ts, interval, source)
);
CREATE TABLE IF NOT EXISTS news (
    id BIGINT PRIMARY KEY,
    created_at TIMESTAMP NOT NULL,    -- UTC
    headline VARCHAR, summary VARCHAR, content VARCHAR,
    symbols VARCHAR[], source VARCHAR, url VARCHAR,
    embedding FLOAT[{config.EMBED_DIM}]
);
"""

PRICE_KEY = ["symbol", "ts", "interval", "source"]
PRICE_COLUMNS = PRICE_KEY + ["open", "high", "low", "close", "volume", "adjusted_close", "close_usd"]


def connect(read_only=False, retries=50):
    """Open DuckDB, retrying while another process holds the write lock."""
    config.DUCKDB_PATH.parent.mkdir(exist_ok=True)
    for attempt in range(retries):
        try:
            con = duckdb.connect(str(config.DUCKDB_PATH), read_only=read_only)
            if not read_only:
                con.execute(SCHEMA)
            return con
        except duckdb.IOException as error:
            if "lock" not in str(error).lower() or attempt == retries - 1:
                raise
            time.sleep(0.2)


def ensure_schema():
    connect().close()


def _utc(value):
    """Parse '1986-12-31' or '2026-11-29T21:35:00Z' into a naive UTC datetime."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def upsert_prices(con, rows):
    """rows: normalized price dicts. Replaying the same rows is a no-op (idempotent)."""
    if not rows:
        return 0
    df = pd.DataFrame(rows).rename(columns={"timestamp": "ts"})
    df["ts"] = df["ts"].map(_utc)
    df = df[PRICE_COLUMNS].drop_duplicates(subset=PRICE_KEY, keep="last")
    con.register("incoming_prices", df)
    con.execute(f"INSERT OR REPLACE INTO prices SELECT {', '.join(PRICE_COLUMNS)} FROM incoming_prices")
    con.unregister("incoming_prices")
    return len(df)


def upsert_news(con, articles):
    """articles: normalized news dicts. Existing articles (and their embeddings) are kept."""
    if not articles:
        return 0
    df = pd.DataFrame(articles).drop_duplicates(subset=["id"], keep="last")
    df["created_at"] = df["created_at"].map(_utc)
    con.register("incoming_news", df)
    con.execute("""
        INSERT INTO news (id, created_at, headline, summary, content, symbols, source, url)
        SELECT id, created_at, headline, summary, content, symbols, source, url FROM incoming_news
        ON CONFLICT (id) DO NOTHING
    """)
    con.unregister("incoming_news")
    return len(df)


# --- embeddings (Gemini free tier) -------------------------------------------

def _genai_client():
    from google import genai
    if not config.GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY is not set in .env")
    return genai.Client(api_key=config.GEMINI_API_KEY)


def _retry_delay(error, default=60.0):
    """Seconds to wait, from the RetryInfo Google attaches to a 429."""
    for detail in (error.details or {}).get("error", {}).get("details", []):
        if detail.get("@type", "").endswith("RetryInfo"):
            return float(detail.get("retryDelay", "60s").rstrip("s")) + 1
    return default


def embed_texts(texts, task_type, max_retries=3):
    """Embed a list of strings. task_type: RETRIEVAL_DOCUMENT or RETRIEVAL_QUERY.

    Free tier: 100 texts per minute (each text counts as one request), so on a
    429 we wait for the delay the API asks for and retry.
    """
    from google.genai import errors, types
    client = _genai_client()
    vectors = []
    for start in range(0, len(texts), 100):            # API batch limit
        for attempt in range(max_retries + 1):
            try:
                response = client.models.embed_content(
                    model=config.GEMINI_EMBED_MODEL,
                    contents=texts[start:start + 100],
                    config=types.EmbedContentConfig(task_type=task_type,
                                                    output_dimensionality=config.EMBED_DIM),
                )
                break
            except errors.APIError as error:
                if error.code != 429 or attempt == max_retries:
                    raise
                delay = _retry_delay(error)
                print(f"Embedding rate limit hit; waiting {delay:.0f}s")
                time.sleep(delay)
        vectors.extend(embedding.values for embedding in response.embeddings)
    return vectors


# gemini-embedding-001 accepts ~2,048 input tokens; 6,000 chars is ~1,500 tokens of English,
# leaving headroom. Articles here are far shorter (longest ~230 tokens). If you ingest long
# documents (filings, transcripts), split them into chunks with one embedding each instead.
EMBED_MAX_CHARS = 6000


def document_text(headline, summary, content, symbols):
    """The text an article is embedded as: everything searchable, capped to the model's limit."""
    body = content if content and content != summary else ""
    text = f"{headline}\n{summary}\n{body}".strip()
    return f"{text[:EMBED_MAX_CHARS]}\nTickers: {symbols}"


def reset_embeddings():
    """Clear all embeddings (needed after changing document_text or the embedding model)."""
    con = connect()
    try:
        con.execute("UPDATE news SET embedding = NULL")
    finally:
        con.close()


def embed_pending(limit=100):
    """Embed news rows that have no embedding yet. Safe to call repeatedly."""
    if not (config.GEMINI_API_KEY and config.GEMINI_EMBED_MODEL):
        return 0
    con = connect()
    try:
        pending = con.execute("""
            SELECT id, headline, summary, content, array_to_string(symbols, ', ') FROM news
            WHERE embedding IS NULL ORDER BY created_at DESC LIMIT ?""", [limit]).fetchall()
        if not pending:
            return 0
        texts = [document_text(headline, summary, content, symbols)
                 for _, headline, summary, content, symbols in pending]
    finally:
        con.close()
    vectors = embed_texts(texts, "RETRIEVAL_DOCUMENT")   # network call outside the DB lock
    con = connect()
    try:
        con.executemany("UPDATE news SET embedding = ? WHERE id = ?",
                        [[vector, row[0]] for vector, row in zip(vectors, pending)])
    finally:
        con.close()
    return len(pending)


def stats():
    con = connect(read_only=True)
    try:
        print(con.execute("""
            SELECT source, interval, count(*) AS rows, count(DISTINCT symbol) AS symbols,
                   min(ts) AS first, max(ts) AS last
            FROM prices GROUP BY ALL ORDER BY source, interval""").df().to_string(index=False))
        print(con.execute("""
            SELECT count(*) AS articles, count(embedding) AS embedded,
                   min(created_at) AS first, max(created_at) AS last FROM news""").df().to_string(index=False))
    finally:
        con.close()


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else "stats"
    if command == "reembed":
        reset_embeddings()
        print("Cleared all embeddings; re-embedding...")
        command = "embed"
    if command == "embed":
        total = 0
        while (count := embed_pending()):
            total += count
            print(f"Embedded {total} articles")
        print(f"Done: {total} articles embedded")
    else:
        ensure_schema()
        stats()
