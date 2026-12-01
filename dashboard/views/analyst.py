"""AI analyst: plain-language questions answered from Hive, with the SQL always visible."""
import time

import pandas as pd
import plotly.express as px
import streamlit as st

from lib import state
from lib.llm import Busy

st.title("AI analyst")
st.caption("Ask about prices, volumes and anomalies in the recorded data. The assistant writes Hive SQL, a safety "
           "check allows read-only queries on two tables only, and the answer is based only on the rows returned. "
           "It doesn't predict prices or give advice.")

A, L = state.analyst(), state.llm()
if not L.configured:
    st.error("No API key. Put GROQ_API_KEY=... in .env, then run: docker compose up -d streamlit")
    st.stop()

EXAMPLES = ["Which 5 coins traded the most today?", "How much did BTC move today?",
            "What was ETH's highest price yesterday?", "Show the latest anomalies",
            "BTC trading volume per hour today", "Which coin had the biggest 1-minute drop today?"]


@st.cache_data(ttl=300, show_spinner=False, max_entries=200)
def cached_ask(q):
    r = A.ask(q)
    return {k: v for k, v in r.items()}


def chart(df):
    if df is None or df.empty or len(df) < 2 or len(df.columns) < 2:
        return None
    num = [c for c in df.columns if pd.api.types.is_numeric_dtype(pd.to_numeric(df[c], errors="coerce"))
           and pd.to_numeric(df[c], errors="coerce").notna().all()]
    x = df.columns[0]
    ys = [c for c in num if c != x]
    if not ys:
        return None
    d = df.copy()
    d[ys[0]] = pd.to_numeric(d[ys[0]])
    if any(k in x.lower() for k in ("minute", "window", "time", "hr", "hour", "dt", "day")):
        return px.line(d, x=x, y=ys[0], markers=True, height=300)
    if len(d) <= 40:
        return px.bar(d, x=x, y=ys[0], height=300)
    return None


def render(r):
    if r.get("error") and r.get("df") is None and not r.get("refused"):
        st.warning("I couldn't answer that from the data. Try rephrasing, or name a coin and a day.")
    if r.get("answer"):
        st.markdown(r["answer"])
    if r.get("unverified"):
        st.caption(f"⚠ Not found in the result rows: {', '.join(r['unverified'])}. Check against the table.")
    if r.get("shown") is not None:
        if r["shown"].empty:
            st.caption("The query returned no rows.")
        else:
            st.dataframe(r["shown"], hide_index=True, use_container_width=True)
            fig = chart(r["df"])
            if fig is not None:
                st.plotly_chart(fig, use_container_width=True)
    with st.expander("How this was answered"):
        if r.get("sql"):
            st.code(r["sql"], language="sql")
        if r.get("note"):
            st.caption(f"Model's note: {r['note']}")
        if r.get("error"):
            st.caption(f"Last error: {r['error']}")
        tok = sum(u.get("total", 0) for u in r.get("usage", []))
        t = r.get("timings", {})
        st.caption(f"Attempts: {r.get('attempts')} · tokens: {tok:,} · timings (s): "
                   + ", ".join(f"{k} {v}" for k, v in t.items()))


if "chat" not in st.session_state:
    st.session_state.chat = []

cols = st.columns(3)
picked = None
for i, ex in enumerate(EXAMPLES):
    if cols[i % 3].button(ex, use_container_width=True):
        picked = ex

for m in st.session_state.chat:
    with st.chat_message(m["role"]):
        if m["role"] == "user":
            st.markdown(m["content"])
        else:
            render(m["content"])

q = st.chat_input("Ask about the market data…") or picked
if q:
    st.session_state.chat.append({"role": "user", "content": q})
    with st.chat_message("user"):
        st.markdown(q)
    with st.chat_message("assistant"):
        try:
            with st.spinner("Writing SQL, checking it, querying Hive…"):
                r = cached_ask(q.strip())
            render(r)
            st.session_state.chat.append({"role": "assistant", "content": r})
        except Busy as e:
            st.warning(f"The free AI quota is busy. Try again in about {e.retry_after} s.")
        except Exception as e:  # noqa: BLE001
            st.error(f"Something went wrong: {e}")

if st.session_state.chat and st.button("Clear conversation"):
    st.session_state.chat = []
    st.rerun()
