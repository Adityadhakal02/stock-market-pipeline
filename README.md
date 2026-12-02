# Stock Market Pipeline + RAG Analyst

Streams historical and real-time stock data through Kafka into a queryable
warehouse (DuckDB) and an S3 data lake, and answers questions about it with an
LLM analyst that retrieves from that data. Runs entirely on free tiers.

```
indexProcessed.csv (104K rows) ──► producer.py ────────────┐
Alpaca REST history / gap-fill ──► backfill.py ────────────┤
Alpaca IEX live 1-min bars ──────► live_producer.py bars ──┼─► Kafka on EC2 t3.micro
Alpaca live news ────────────────► live_producer.py news ──┘   topics: stock_market, stock_news
                                                                     │
                                         warehouse_consumer.py (group stock-warehouse)
                                         normalize → upsert DuckDB → embed news → Parquet → S3
                                                                     │
                     analyst.py (terminal chat)  ◄── Gemini + retrieval tools:
                     app.py (optional dashboard)      run_sql · search_news (vectors) · latest_quotes
```

## Design

- **At-least-once delivery, idempotent sinks.** Consumer offsets are committed only after a
  batch is in DuckDB *and* S3. A crash replays uncommitted messages; DuckDB upserts on
  `(symbol, ts, interval, source)` and each S3 file is named by its batch's first offset,
  so a replay overwrites instead of duplicating. Verified with a simulated crash
  (`s3_consumer.py`) and a real one (tunnel dropped mid-flush).
- **One schema for every source.** `normalizer.py` maps CSV rows, historical bars, live
  bars and news into common records.
- **Batch + streaming through one path.** History (`backfill.py`) flows through the same
  Kafka topics as live data, so it is normalized and de-duplicated identically.
- **Self-healing.** `run_pipeline.sh` supervises every component; `backfill.py --since-last`
  re-fetches anything missed while disconnected (e.g. laptop sleep).
- **RAG via tools.** The model retrieves its own context: SQL for numbers, cosine
  similarity over Gemini embeddings stored in DuckDB for news (`array_cosine_similarity`),
  with ticker and date-window filters applied before ranking.
- **Bounded context.** Embedded text is capped below the embedding model's input limit;
  tool results are size-capped so one query can't flood the LLM's context.
- **Free-tier aware.** S3 uploads batched (≤1 per topic per hour / 50K records); Gemini
  rate limits handled with retry-after waits and model fallback (429/503).

## Setup

```bash
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env              # fill in Alpaca, EC2 and Gemini settings
aws login --profile kafka-stock-pipeline   # S3 access (or any profile; set AWS_PROFILE)
```

Kafka runs on EC2 and listens on the instance's localhost; `run_pipeline.sh` opens an
SSH tunnel to it. Create the topics once on the instance:
`kafka-topics.sh --create --topic stock_market` and `--topic stock_news`.

## Run

```bash
./run_pipeline.sh            # everything + dashboard at http://localhost:8501
./run_pipeline.sh --no-app   # everything, terminal only
```

It keeps the Mac awake, keeps the tunnel up, restarts anything that exits, gap-fills every
10 minutes, and shuts down cleanly on Ctrl-C. Logs: `logs/<component>.log`.

One-time history load:

```bash
python producer.py --limit 0 --delay 0         # the 104K-row index CSV
python backfill.py bars --start 2020-01-01     # daily bars for SYMBOLS
python backfill.py news --days 30              # recent news (embedded by the consumer)
```

## Use

```bash
python analyst.py                 # chat; follow-ups keep context. /trace /quotes /new /quit
python analyst.py "Why did NVDA drop on Nov 20?"
python analyst.py quotes          # latest price per symbol vs prior close
python warehouse.py stats         # row counts per source
python warehouse.py embed         # embed news missing vectors
python warehouse.py reembed       # redo all embeddings (after changing what is embedded)
```

`/trace` shows the SQL the analyst ran and the articles it retrieved, so every claim can be
checked against the data.

Change tracked stocks with `SYMBOLS=...` in `.env`, then re-run the backfill commands.

## Files

| File | Role |
|---|---|
| `config.py` | Settings, symbols, endpoints (secrets from `.env`) |
| `normalizer.py` | Common schema for all record types |
| `producer.py` | CSV → Kafka |
| `backfill.py` | Alpaca REST history and gap-fill → Kafka |
| `live_producer.py` | Alpaca WebSockets (bars / news) → Kafka, reconnect with backoff |
| `warehouse_consumer.py` | Kafka → DuckDB + S3 Parquet lake |
| `warehouse.py` | DuckDB schema, upserts, embeddings |
| `analyst.py` | Gemini analyst, retrieval tools, terminal chat |
| `app.py` | Optional Streamlit dashboard |
| `run_pipeline.sh` | Starts and supervises everything |
| `consumer.py`, `s3_consumer.py` | Original debug / per-message S3 consumers (crash-test demo) |
| `alpaca_producer.py`, `batch_consumer.py` | Original test-stream producers (superseded by `live_producer.py`) |

## Data caveats

- Prices come from Alpaca's free **IEX** feed: a single exchange's trades, so volumes are a
  small fraction of consolidated volume and closes can differ slightly from official ones.
- Daily bars start July 2020; news covers what was backfilled plus live news since startup.
- Kafka retains messages for 7 days; DuckDB and S3 are the durable copies.
