# Stock Market Pipeline + RAG Analyst

Streams historical and real-time stock data through Kafka into a queryable
warehouse and an S3 data lake, and answers questions about it with an LLM
analyst that retrieves from that data. Everything runs on free tiers.

```
indexProcessed.csv (104K rows) ─► producer.py ─────────┐
Alpaca REST history (bars, news) ─► backfill.py ───────┤
Alpaca IEX live 1-min bars ──────► live_producer.py bars ┼─► Kafka on EC2 t3.micro
Alpaca live news ────────────────► live_producer.py news ┘   topics: stock_market, stock_news
                                                                  │
                                               warehouse_consumer.py (group stock-warehouse)
                                               normalize → upsert DuckDB → batch Parquet → S3
                                                                  │
                         app.py (Streamlit) ◄── analyst.py: Gemini + tools
                         dashboard + chat        run_sql · search_news (vectors) · latest_quotes
```

## Design points

- **At-least-once + idempotent sinks.** Offsets are committed only after a batch is in
  DuckDB *and* S3. A crash replays uncommitted messages; DuckDB upserts on
  `(symbol, ts, interval, source)` and each S3 file is named by its batch's first
  offset, so replays overwrite rather than duplicate. (The earlier per-message
  `s3_consumer.py` demonstrates the same guarantee with a simulated crash.)
- **One schema for every source.** `normalizer.py` maps CSV rows, historical bars,
  live bars and news into common records.
- **RAG via tools.** The model retrieves its own context: SQL for numbers, cosine
  similarity over Gemini embeddings (stored in DuckDB) for news. Every tool call is
  shown under the answer in the UI.
- **Free-tier aware.** S3 uploads are batched (one per topic per 50K records or hour);
  Kafka runs on a t3.micro; Alpaca IEX + news and Gemini are free tiers.

## Run it

```bash
source venv/bin/activate && pip install -r requirements.txt
source .env   # EC2_KEY_PATH, EC2_USER, EC2_HOST
ssh -i "$EC2_KEY_PATH" -f -N -o ServerAliveInterval=60 -o ExitOnForwardFailure=yes \
    -L 127.0.0.1:9092:127.0.0.1:9092 "$EC2_USER@$EC2_HOST"   # Kafka tunnel
aws login --profile kafka-stock-pipeline                       # for S3

python warehouse_consumer.py          # terminal 1: Kafka → DuckDB + S3
python live_producer.py bars          # terminal 2: live bars (market hours; --test for FAKEPACA)
python live_producer.py news          # terminal 3: live news
streamlit run app.py                  # terminal 4: http://localhost:8501

python backfill.py bars --start 2020-01-01   # one-off history
python backfill.py news --days 30
python warehouse.py stats                    # row counts
python warehouse.py embed                    # embed news missing vectors
```

`.env` needs `ALPACA_API_KEY`, `ALPACA_SECRET_KEY`, `GEMINI_API_KEY`, `GEMINI_MODEL`,
`GEMINI_EMBED_MODEL` (list models with `python analyst.py models`).

## Files

| File | Role |
|---|---|
| `config.py` | Settings, symbols, endpoints |
| `normalizer.py` | Common schema for all record types |
| `producer.py` | CSV → Kafka (`--limit 0 --delay 0` for all rows) |
| `backfill.py` | Alpaca REST history → Kafka |
| `live_producer.py` | Alpaca WebSocket (bars/news) → Kafka, with reconnect backoff |
| `warehouse_consumer.py` | Kafka → DuckDB + S3 Parquet lake |
| `warehouse.py` | DuckDB schema, upserts, embeddings |
| `analyst.py` | Gemini analyst and its retrieval tools |
| `app.py` | Streamlit dashboard + chat |
| `consumer.py`, `s3_consumer.py` | Original debug / per-message S3 consumers (crash-test demo) |
| `alpaca_producer.py`, `batch_consumer.py` | Original test-stream producers (superseded by `live_producer.py`) |
