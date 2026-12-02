"""RAG stock analyst: Gemini (free tier) + tools over the local DuckDB warehouse.

Retrieval happens through tools the model calls itself:
  run_sql        - read-only SQL over prices + news (structured retrieval)
  search_news    - semantic search over embedded news (vector retrieval)
  latest_quotes  - newest price per symbol (live bars when the market is open)

  python analyst.py                 # interactive chat (follow-ups keep context)
  python analyst.py "question"      # ask one question and exit
  python analyst.py quotes          # latest price per tracked symbol
  python analyst.py models          # list Gemini models your key can use
"""
import json
import sys
from datetime import datetime, timezone

import config
import warehouse

MAX_ROWS = 200
MAX_CELL_CHARS = 1000       # long text cells (article bodies) are trimmed in SQL results
MAX_RESULT_CHARS = 40000    # ~10K tokens: keeps one tool result well inside free-tier token limits
BODY_CHARS = 1200           # article body excerpt returned by search_news
TRACE = []          # tool calls made while answering the current question (shown in the UI)


def _records(df):
    return json.loads(df.to_json(orient="records", date_format="iso"))


def run_sql(query: str) -> dict:
    """Run a read-only DuckDB SQL query against the warehouse and return up to 200 rows.

    Tables:
      prices(symbol, ts TIMESTAMP UTC, interval '1d'|'1m', source, open, high, low, close,
             volume, adjusted_close, close_usd)
        source: 'historical_csv' = world stock indices 1965-2021 (symbols like N225, HSI, NYA,
                IXIC, GSPTSE, NSEI, GDAXI, ...; use close_usd to compare across currencies);
                'alpaca_historical' = daily bars since mid-2020 for the tracked symbols listed in
                your instructions; 'alpaca_iex' = live 1-minute bars; 'alpaca_test' = fake test data.
      news(id, created_at TIMESTAMP UTC, headline, summary, content, symbols VARCHAR[], source, url)
        filter by ticker with list_contains(symbols, 'NVDA').
    Aggregate in SQL (returns, averages, max drawdown, etc.) instead of fetching raw rows.

    Args:
      query: a single SELECT (or WITH ... SELECT) statement.
    """
    entry = {"tool": "run_sql", "query": query}
    TRACE.append(entry)
    if not query.lstrip().lower().startswith(("select", "with")):
        entry["error"] = "Only SELECT queries are allowed."
        return {"error": entry["error"]}
    con = warehouse.connect(read_only=True)
    try:
        df = con.execute(query).df()
    except Exception as error:
        entry["error"] = str(error)
        return {"error": str(error)}
    finally:
        con.close()
    entry["rows"] = len(df)
    shown = df.head(MAX_ROWS).copy()
    for column in shown.select_dtypes(include=["object", "string"]).columns:
        shown[column] = shown[column].map(
            lambda v: v[:MAX_CELL_CHARS] + "…" if isinstance(v, str) and len(v) > MAX_CELL_CHARS else v)
    rows = _records(shown)
    while len(rows) > 1 and len(json.dumps(rows)) > MAX_RESULT_CHARS:
        rows = rows[: len(rows) // 2]
    result = {"row_count": len(df), "rows": rows}
    if len(rows) < len(df):
        result["note"] = (f"Showing {len(rows)} of {len(df)} rows (size-limited); "
                          "aggregate or filter in SQL instead.")
    return result


def search_news(query: str, symbols: str = "", start_date: str = "", end_date: str = "",
                days: int = 30, k: int = 8) -> dict:
    """Search news articles about the tracked stocks, ranked by relevance to `query`.

    For "why did X move on date D" questions, pass start_date = the day before D and
    end_date = D, so you see every article from that window, not just the most similar.
    Each article has created_at (UTC); only articles published BEFORE a price move can
    have contributed to it.

    Args:
      query: what to look for, in natural language (e.g. "export restrictions on AI chips").
      symbols: optional comma-separated tickers to restrict to (e.g. "NVDA,AMD"); empty for all.
      start_date: optional first day to include, YYYY-MM-DD (UTC). Overrides `days`.
      end_date: optional last day to include, YYYY-MM-DD (UTC), inclusive.
      days: if no dates are given, only articles from the last N days.
      k: number of articles to return (max 25 with a date range, else 15).
    """
    entry = {"tool": "search_news", "query": query, "symbols": symbols,
             "start_date": start_date, "end_date": end_date, "days": days}
    TRACE.append(entry)
    tickers = [s.strip().upper() for s in symbols.split(",") if s.strip()]
    dated = bool(start_date or end_date)
    k = max(1, min(int(k), 25 if dated else 15))
    if dated:
        filters, params = [], []
        if start_date:
            filters.append("created_at >= ?::DATE")
            params.append(start_date)
        if end_date:
            filters.append("created_at < ?::DATE + INTERVAL 1 DAY")
            params.append(end_date)
        k = max(k, 25)          # a date window should return everything in it, not a top-8
    else:
        filters = ["created_at >= now()::TIMESTAMP - to_days(?)"]
        params = [int(days)]
    if tickers:
        filters.append("list_has_any(symbols, ?)")
        params.append(tickers)
    where = " AND ".join(filters)
    columns = (f"id, created_at, headline, summary, "
               f"CASE WHEN content = summary THEN NULL ELSE left(content, {BODY_CHARS}) END AS body, "
               f"symbols, source, url")

    con = warehouse.connect(read_only=True)
    try:
        has_vectors = con.execute(f"SELECT count(embedding) FROM news WHERE {where}", params).fetchone()[0]
        if has_vectors:
            vector = warehouse.embed_texts([query], "RETRIEVAL_QUERY")[0]
            df = con.execute(f"""
                SELECT {columns}, array_cosine_similarity(embedding, ?::FLOAT[{config.EMBED_DIM}]) AS score
                FROM news WHERE embedding IS NOT NULL AND {where}
                ORDER BY score DESC LIMIT {k}""", [vector] + params).df()
            if dated:   # within a window, present chronologically so cause precedes effect
                df = df.sort_values("created_at")
            entry["method"] = "vector"
        else:   # no embeddings yet: fall back to keyword matching
            words = [w for w in query.split() if len(w) > 3][:6] or [query]
            keyword = " OR ".join(["(headline ILIKE ? OR summary ILIKE ?)"] * len(words))
            df = con.execute(f"""
                SELECT {columns} FROM news WHERE {where} AND ({keyword})
                ORDER BY created_at DESC LIMIT {k}""",
                params + [f"%{w}%" for w in words for _ in (0, 1)]).df()
            entry["method"] = "keyword"
    finally:
        con.close()
    entry["hits"] = _records(df[["headline", "url", "created_at"]]) if len(df) else []
    return {"articles": _records(df)}


def latest_quotes(symbols: str = "") -> dict:
    """Latest available price for each tracked symbol, with the change vs the prior daily close.

    Args:
      symbols: optional comma-separated tickers; empty for all tracked symbols.
    """
    TRACE.append({"tool": "latest_quotes", "symbols": symbols})
    tickers = [s.strip().upper() for s in symbols.split(",") if s.strip()] or config.SYMBOLS
    con = warehouse.connect(read_only=True)
    try:
        df = con.execute("""
            WITH latest AS (
                SELECT symbol, arg_max(close, ts) AS price, max(ts) AS as_of,
                       arg_max(source, ts) AS source
                FROM prices WHERE symbol IN (SELECT unnest(?))
                  AND source IN ('alpaca_historical', 'alpaca_iex') GROUP BY symbol),
            prior AS (   -- last daily close from a day before the latest price's day
                SELECT l.symbol, arg_max(p.close, p.ts) AS prior_close, max(p.ts) AS prior_close_date
                FROM latest l JOIN prices p ON p.symbol = l.symbol AND p.source = 'alpaca_historical'
                  AND p.ts < date_trunc('day', l.as_of)
                GROUP BY l.symbol)
            SELECT l.symbol, l.price, l.as_of, l.source, pr.prior_close, pr.prior_close_date,
                   round(100 * (l.price / pr.prior_close - 1), 2) AS pct_change
            FROM latest l LEFT JOIN prior pr USING (symbol)
            ORDER BY l.symbol""", [tickers]).df()
    finally:
        con.close()
    return {"quotes": _records(df)}


TOOLS = [run_sql, search_news, latest_quotes]


def system_prompt():
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    return f"""You are a stock market analyst answering questions from a data pipeline's warehouse.
Current time: {now}. Tracked live symbols: {", ".join(config.SYMBOLS)}.

How to work:
- Ground every number in tool results. Use run_sql for prices/returns/volatility (aggregate in SQL),
  search_news for events and reasons behind moves, latest_quotes for current prices.
- If the data doesn't cover the question (symbol not tracked, dates outside the data), say so plainly
  rather than guessing. Live 1-minute bars exist only for market hours since streaming started.
- When you cite news, include the headline, date and URL.
- Never compute returns or % changes yourself from raw rows: compute them in SQL, e.g.
  close / lag(close) OVER (PARTITION BY symbol ORDER BY ts) - 1, and report SQL's figures.
  A day's change is vs the PREVIOUS ROW's close (not that day's open or high).
- Explaining a price move: compute the move with run_sql, then call search_news with
  start_date/end_date covering the day before through the day of the move. Only articles published
  before or during the move can be candidate causes; mention later articles only as follow-ups.
  The data shows timing, not causation, so say news "coincided with" or "preceded" a move.
  Note: daily bars are timestamped at midnight US Eastern (05:00 UTC); news times are UTC.
- Be concise: lead with the answer, then the supporting figures. State dates for every price.
- You give information, not personalized investment advice."""


RETRYABLE = {429, 503}   # free tier: rate limited / model overloaded


class Analyst:
    """A chat session that falls back down GEMINI_MODEL's comma-separated list.

    On a 429/503 it moves to the next model, carrying the conversation history,
    and stays there for the rest of the session.
    """

    def __init__(self):
        from google import genai
        if not config.GEMINI_API_KEY:
            raise RuntimeError("Add GEMINI_API_KEY to .env (free key: https://aistudio.google.com)")
        self.models = [m.strip() for m in (config.GEMINI_MODEL or "").split(",") if m.strip()]
        if not self.models:
            raise RuntimeError("Set GEMINI_MODEL in .env (run: python analyst.py models)")
        self.client = genai.Client(api_key=config.GEMINI_API_KEY)
        self.index = 0
        self.chat = self._new_chat()

    @property
    def model(self):
        return self.models[self.index]

    def _new_chat(self, history=None):
        from google.genai import types
        return self.client.chats.create(
            model=self.model,
            history=history,
            config=types.GenerateContentConfig(
                system_instruction=system_prompt(),
                tools=TOOLS,
                automatic_function_calling=types.AutomaticFunctionCallingConfig(maximum_remote_calls=10),
            ),
        )

    def ask(self, question):
        """Return (answer_text, tool_trace). Raises google.genai.errors.APIError if every model fails."""
        from google.genai import errors
        while True:
            TRACE.clear()
            try:
                response = self.chat.send_message(question)
                return (response.text or "(no answer returned)"), list(TRACE)
            except errors.APIError as error:
                if error.code not in RETRYABLE or self.index + 1 >= len(self.models):
                    raise
                print(f"{self.model} returned {error.code}; falling back")
                history = self.chat.get_history()
                self.index += 1
                self.chat = self._new_chat(history)


def new_chat():
    return Analyst()


def ask(chat, question):
    return chat.ask(question)


def list_models():
    from google import genai
    client = genai.Client(api_key=config.GEMINI_API_KEY)
    for model in client.models.list():
        actions = getattr(model, "supported_actions", None) or []
        if "generateContent" in actions or "embedContent" in actions:
            print(f"{model.name:55} {','.join(a for a in actions if a in ('generateContent', 'embedContent'))}")


def print_trace(trace):
    """Show how an answer was produced: the SQL run and the articles retrieved."""
    for call in trace:
        if call["tool"] == "run_sql":
            print(f"  ↳ run_sql ({call.get('error') or str(call.get('rows', 0)) + ' rows'}):")
            print("      " + " ".join(call["query"].split())[:300])
        elif call["tool"] == "search_news":
            window = f"{call['start_date']}→{call['end_date']}" if call.get("start_date") or call.get(
                "end_date") else f"last {call['days']}d"
            print(f"  ↳ search_news ({call.get('method')}, {call['symbols'] or 'all'}, {window}): "
                  f"{call['query']!r}")
            for hit in call.get("hits", []):
                print(f"      {hit['created_at'][:10]}  {hit['headline'][:90]}")
        else:
            print(f"  ↳ {call['tool']} {call.get('symbols') or ''}")


def print_quotes():
    quotes = latest_quotes()["quotes"]
    TRACE.clear()
    for q in quotes:
        change = "" if q["pct_change"] is None else f"{q['pct_change']:+.2f}%"
        print(f"{q['symbol']:6} {q['price']:>10,.2f}  {change:>8}   as of {q['as_of'][:16]} UTC ({q['source']})")


def repl():
    """Interactive chat: follow-up questions keep the conversation's context."""
    from google.genai import errors
    chat = new_chat()
    print("Stock analyst — ask anything. Commands: /quotes  /trace  /new  /quit")
    last_trace = []
    while True:
        try:
            question = input("\nyou> ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            return
        if not question:
            continue
        if question in ("/quit", "/exit"):
            return
        if question == "/quotes":
            print_quotes()
            continue
        if question == "/trace":
            print_trace(last_trace) if last_trace else print("(no tool calls yet)")
            continue
        if question == "/new":
            chat = new_chat()
            print("(new conversation)")
            continue
        try:
            answer, last_trace = ask(chat, question)
        except errors.APIError as error:
            print(f"Gemini API error {error.code}: {error.message}")
            continue
        print(f"\nanalyst [{chat.model}, {len(last_trace)} tool calls — /trace to see them]>\n{answer}")


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else ""
    if command == "models":
        list_models()
    elif command == "quotes":
        print_quotes()
    elif command:
        chat = new_chat()
        answer, trace = ask(chat, " ".join(sys.argv[1:]))
        print_trace(trace)
        print(f"\n[{chat.model}]\n{answer}")
    else:
        repl()
