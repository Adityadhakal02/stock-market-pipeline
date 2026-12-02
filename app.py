"""Streamlit front end: market dashboard + RAG analyst chat.

  streamlit run app.py
"""
import pandas as pd
import streamlit as st

import analyst
import config
import warehouse

st.set_page_config(page_title="Stock Pipeline Analyst", layout="wide")


def query(sql, params=None):
    con = warehouse.connect(read_only=True)
    try:
        return con.execute(sql, params or []).df()
    finally:
        con.close()


# --- sidebar: pipeline health -------------------------------------------------
with st.sidebar:
    st.header("Pipeline")
    try:
        counts = query("""SELECT source, count(*) AS rows, max(ts) AS latest
                          FROM prices GROUP BY source ORDER BY source""")
        news_counts = query("SELECT count(*) AS articles, count(embedding) AS embedded, "
                            "max(created_at) AS latest FROM news")
        st.dataframe(counts, hide_index=True, width="stretch")
        st.dataframe(news_counts, hide_index=True, width="stretch")
    except Exception as error:
        st.error(f"Warehouse unavailable: {error}")
    st.caption("Kafka (EC2) → warehouse_consumer → DuckDB + S3 Parquet")
    ready = bool(config.GEMINI_API_KEY and config.GEMINI_MODEL)
    st.caption(f"Analyst model: {config.GEMINI_MODEL or 'not configured'}")

market_tab, analyst_tab = st.tabs(["Market", "Analyst"])

# --- market dashboard (refreshes every 30s) ------------------------------------
with market_tab:
    symbol = st.selectbox("Symbol", config.SYMBOLS)

    @st.fragment(run_every=30)
    def market_view():
        quotes = pd.DataFrame(analyst.latest_quotes()["quotes"])
        analyst.TRACE.clear()
        if not quotes.empty:
            cols = st.columns(len(quotes))
            for col, row in zip(cols, quotes.itertuples()):
                delta = None if pd.isna(row.pct_change) else f"{row.pct_change:+.2f}%"
                col.metric(row.symbol, f"${row.price:,.2f}", delta)
            st.caption(f"Latest bar: {quotes['as_of'].max()} UTC · sources: "
                       f"{', '.join(sorted(quotes['source'].unique()))}")

        live = query("""SELECT ts, close FROM prices WHERE symbol = ? AND source = 'alpaca_iex'
                        AND ts >= (SELECT max(ts) FROM prices WHERE source = 'alpaca_iex')::DATE
                        ORDER BY ts""", [symbol])
        if not live.empty:
            st.subheader(f"{symbol} today (1-minute IEX bars)")
            st.line_chart(live, x="ts", y="close")

        daily = query("""SELECT ts, close FROM prices WHERE symbol = ? AND source = 'alpaca_historical'
                         ORDER BY ts""", [symbol])
        st.subheader(f"{symbol} daily close (since {daily['ts'].min():%b %Y})" if not daily.empty else symbol)
        st.line_chart(daily, x="ts", y="close")

        news = query("""SELECT created_at, headline, url FROM news WHERE list_contains(symbols, ?)
                        ORDER BY created_at DESC LIMIT 8""", [symbol])
        st.subheader(f"Latest {symbol} news")
        for item in news.itertuples():
            st.markdown(f"- {item.created_at:%b %d %H:%M} UTC · [{item.headline}]({item.url})")

    market_view()

# --- analyst chat ---------------------------------------------------------------
with analyst_tab:
    if not ready:
        st.warning("Add GEMINI_API_KEY and GEMINI_MODEL to .env to enable the analyst "
                   "(free key at aistudio.google.com).")
    if "messages" not in st.session_state:
        st.session_state.messages = []

    def show_trace(trace):
        if not trace:
            return
        with st.expander(f"How I got this ({len(trace)} tool calls)"):
            for call in trace:
                if call["tool"] == "run_sql":
                    st.code(call["query"], language="sql")
                    st.caption(call.get("error") or f"{call.get('rows', 0)} rows")
                elif call["tool"] == "search_news":
                    st.markdown(f"**News search** ({call.get('method')}): {call['query']}"
                                + (f" · {call['symbols']}" if call["symbols"] else ""))
                    for hit in call.get("hits", []):
                        st.markdown(f"- [{hit['headline']}]({hit['url']})")
                else:
                    st.markdown(f"**{call['tool']}** {call.get('symbols') or ''}")

    for message in st.session_state.messages:
        with st.chat_message(message["role"]):
            st.markdown(message["content"], unsafe_allow_html=True)
            show_trace(message.get("trace"))

    if question := st.chat_input("Ask about prices, returns, news…", disabled=not ready):
        st.session_state.messages.append({"role": "user", "content": question})
        with st.chat_message("user"):
            st.markdown(question)
        with st.chat_message("assistant"):
            from google.genai import errors
            if "chat" not in st.session_state:
                st.session_state.chat = analyst.new_chat()
            try:
                with st.spinner("Querying the warehouse…"):
                    answer, trace = analyst.ask(st.session_state.chat, question)
            except errors.APIError as error:
                answer, trace = (f"Gemini API error {error.code}: {error.message}"
                                 + (" — free-tier rate limit; wait a minute and retry."
                                    if error.code in (429, 503) else "")), []
            answer += f"\n\n<sub>Answered by {st.session_state.chat.model}</sub>"
            st.markdown(answer, unsafe_allow_html=True)
            show_trace(trace)
        st.session_state.messages.append({"role": "assistant", "content": answer, "trace": trace})
