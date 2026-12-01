"""
AI data analyst: question -> Hive SQL -> validated -> executed -> plain-English answer.

  1. context: schema from Hive column COMMENTs (DESCRIBE), coins, available days, current UTC time
  2. LLM (SQL model) writes JSON {"sql": ..., "note": ...}; sql = null means "can't answer from the data"
  3. sqlguard.validate(): SELECT only, allow-listed tables, dt filter, forced LIMIT
  4. run on Hive (read-only user 'analyst', persistent warm connection)
  5. on a validation or Hive error: ONE retry, with the error message fed back
  6. LLM (summary model) explains ONLY the returned rows (max 20 sent, numbers pre-formatted)
  7. number check: numbers in the answer that don't appear in the rows are flagged in the UI
"""
import re
import time
from datetime import datetime, timedelta, timezone

import pandas as pd

from lib import fmt
from lib.llm import SQL_MODEL, SUMMARY_MODEL, Busy, parse_json  # noqa: F401  (Busy re-exported)
from lib.sqlguard import MAX_ROWS, Rejected, validate

SUMMARY_ROWS = 20

TABLE_NOTES = {
    "candles_1m": "1-minute OHLCV candles per coin. A minute with no trades has no row. "
                  "Partitioned by dt (string 'yyyy-MM-dd', UTC date) and hr (int 0-23, UTC hour).",
    "anomaly_events": "Detected anomalies: an unusual price move together with unusual volume, judged "
                      "against that coin's own previous hour (rule z_v2). One row per event. "
                      "Partitioned by dt and hr of detected_minute. Small table.",
}

SQL_RULES = """Rules:
- Answer with JSON only: {{"sql": "<one HiveQL SELECT>", "note": "<one short sentence: what the query does>"}}.
  If the question can't be answered from these two tables (predictions, advice, news, reasons why,
  other assets, other tables, changing data), answer {{"sql": null, "note": "<short reason>"}}.
- Exactly one SELECT, no semicolon, no comments. Never modify anything.
- Apache Hive 4 dialect: no ILIKE, no QUALIFY, no :: casts (use CAST(x AS type)), no date_trunc, no INTERVAL
  arithmetic on columns. Column aliases can't be used in WHERE or GROUP BY: repeat the expression or use
  a subquery. String literals use single quotes.
- ALWAYS filter candles_1m on dt with string literals: dt = 'yyyy-MM-dd' or dt BETWEEN '...' AND '...'.
  today = '{today}', yesterday = '{yesterday}'. All times are UTC. If the user says Cairo or local time,
  Cairo = UTC+2: convert to UTC first.
- "last N hours/minutes": filter dt to the days involved AND window_start >= '<UTC timestamp literal>'
  computed from the current UTC time {now}.
- symbol values look like 'BTCUSDT'. Map names: bitcoin=BTCUSDT, ether/ethereum=ETHUSDT, solana=SOLUSDT,
  ripple=XRPUSDT, dogecoin=DOGEUSDT, binance coin=BNBUSDT.
- Compare activity between coins with quote_volume (USDT), never with volume.
- Price change over a period = last close vs first open: get them with ORDER BY window_start LIMIT 1
  subqueries (see example), not with min/max.
- Percentages: round(x, 2). Keep prices unrounded.
- Always end with ORDER BY ... LIMIT n using the smallest n that answers the question (max {max_rows}).
- For anomalies use anomaly_events. scope='market' means many coins moved together."""

EXAMPLES = """Examples:
Q: Which 5 coins traded the most today?
{{"sql": "SELECT symbol, round(sum(quote_volume), 0) AS usdt_volume FROM candles_1m WHERE dt = '{today}' GROUP BY symbol ORDER BY usdt_volume DESC LIMIT 5", "note": "Top 5 coins by USDT traded today."}}
Q: What were the highest and lowest ETH prices yesterday?
{{"sql": "SELECT max(high) AS high, min(low) AS low FROM candles_1m WHERE dt = '{yesterday}' AND symbol = 'ETHUSDT' LIMIT 1", "note": "ETH high and low yesterday."}}
Q: How much did SOL move today?
{{"sql": "SELECT f.open AS first_price, l.close AS last_price, round(100 * (l.close - f.open) / f.open, 2) AS pct_change FROM (SELECT open FROM candles_1m WHERE dt = '{today}' AND symbol = 'SOLUSDT' ORDER BY window_start ASC LIMIT 1) f CROSS JOIN (SELECT close FROM candles_1m WHERE dt = '{today}' AND symbol = 'SOLUSDT' ORDER BY window_start DESC LIMIT 1) l LIMIT 1", "note": "SOL first and last price today and the % change."}}
Q: BTC trading volume per hour today
{{"sql": "SELECT hr, round(sum(quote_volume), 0) AS usdt_volume FROM candles_1m WHERE dt = '{today}' AND symbol = 'BTCUSDT' GROUP BY hr ORDER BY hr LIMIT 24", "note": "BTC USDT volume per UTC hour today."}}
Q: Show the latest anomalies
{{"sql": "SELECT detected_minute, symbol, price_change_pct, volume_ratio, scope, reason FROM anomaly_events WHERE dt >= '{week_ago}' ORDER BY detected_minute DESC LIMIT 20", "note": "Most recent anomalies of the last 7 days."}}
Q: Will bitcoin go up tomorrow?
{{"sql": null, "note": "The data shows what happened, it can't predict prices."}}"""

SUMMARY_SYSTEM = """You explain database query results to a non-technical user of a crypto market monitor.
Strict rules:
- Use ONLY the rows provided. Never add facts, causes, news, predictions or trading advice.
- Copy numbers exactly as written in the rows (same digits and rounding). Don't compute new numbers,
  except simple counts of rows you can see.
- If there are no rows, say that no data matched and give the likely reason (no trades recorded for
  that time, collector offline, or no anomalies detected).
- Say times are UTC. Coins: write BTC instead of BTCUSDT.
- If the rows were truncated, say the answer covers the first rows shown.
- 1 to 4 short sentences, plain language, no markdown tables."""


def build_schema(hive):
    """Compact schema text from Hive column COMMENTs (anomaly_events is a view: comments come from
    its base table `anomalies`)."""
    out = []
    for name, src in (("candles_1m", "candles_1m"), ("anomaly_events", "anomalies")):
        df, _ = hive.query(f"DESCRIBE {src}")
        cols, seen = [], set()
        for _, r in df.iterrows():
            c, t, cm = (str(r.iloc[0] or "").strip(), str(r.iloc[1] or "").strip(),
                        str(r.iloc[2] or "").strip() if len(r) > 2 else "")
            if not c or c.startswith("#") or c in seen:
                continue
            if c in ("first_agg_id", "last_agg_id", "processed_at", "detected_at", "rule_version"):
                continue                                   # technical columns: keep the prompt small
            seen.add(c)
            cols.append(f"  {c} {t}" + (f" -- {cm}" if cm and cm != "None" else ""))
        out.append(f"TABLE {name}: {TABLE_NOTES[name]}\n" + "\n".join(cols))
    return "\n\n".join(out)


def _cell(v):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return ""
    if isinstance(v, bool):
        return str(v)
    if isinstance(v, int):
        return f"{v:,}" if abs(v) >= 10000 else str(v)
    if isinstance(v, float):
        if v.is_integer() and abs(v) >= 1000:
            return f"{int(v):,}"
        return fmt.price(v)
    return str(v)


def format_rows(df):
    """Same strings for the user and the summarizer, so numbers can be quoted and checked."""
    return df.apply(lambda col: col.map(_cell))


def _norm(s):
    return s.replace(",", "").replace("$", "").replace("%", "").replace("×", "").strip().rstrip(".")


def unverified_numbers(answer, shown_df, extra_text=""):
    """Numbers in the answer (>= 3 significant digits) that don't appear in the shown rows."""
    pool = {_norm(x) for x in shown_df.astype(str).values.ravel()} | {_norm(x) for x in re.findall(r"[\d.,]+", extra_text)}
    pool_text = " ".join(pool)
    bad = []
    for n in re.findall(r"(?<![\w.])[-+]?\$?\d[\d,]*(?:\.\d+)?", answer):
        k = _norm(n.lstrip("+-"))
        digits = k.replace(".", "").lstrip("0")
        if len(digits) < 3 or re.fullmatch(r"20\d\d", k):
            continue                         # small counts, hours, years
        if k not in pool and k not in pool_text:
            bad.append(n)
    return bad


class Analyst:
    def __init__(self, hive, llm, coins_fn):
        self.hive, self.llm, self.coins_fn = hive, llm, coins_fn
        self.schema = None

    def _context(self, now):
        if self.schema is None:
            self.schema = build_schema(self.hive)
        try:
            pdf, _ = self.hive.query("SHOW PARTITIONS candles_1m")
            days = sorted({p.split("/")[0].split("=")[1] for p in pdf.iloc[:, 0]})
        except Exception:  # noqa: BLE001
            days = []
        d = dict(now=now.strftime("%Y-%m-%d %H:%M:%S"), today=now.strftime("%Y-%m-%d"),
                 yesterday=(now - timedelta(days=1)).strftime("%Y-%m-%d"),
                 week_ago=(now - timedelta(days=7)).strftime("%Y-%m-%d"), max_rows=MAX_ROWS)
        coins = ", ".join(self.coins_fn()) or "BTCUSDT, ETHUSDT, ..."
        system = ("You translate questions about crypto market data into ONE Apache Hive SQL query.\n"
                  f"Data: Binance spot, prices in USDT. Current UTC time: {d['now']}. "
                  f"Days with data: {', '.join(days[-14:]) or 'unknown'}.\nCoins: {coins}\n\n"
                  f"{self.schema}\n\n" + SQL_RULES.format(**d) + "\n\n" + EXAMPLES.format(**d))
        return system

    def generate_sql(self, question, now=None, previous_error=None, previous_sql=None):
        now = now or datetime.now(timezone.utc)
        system = self._context(now)
        user = f"Q: {question}"
        if previous_error:
            user += (f"\nYour previous query failed.\nQuery: {previous_sql}\nError: {previous_error[:500]}\n"
                     "Fix it and answer with the JSON again.")
        text, usage, secs = self.llm.chat(SQL_MODEL, system, user, max_tokens=1500, want_json=True,
                                          est_tokens=len(system) // 3 + 600)
        j = parse_json(text)
        return j.get("sql"), j.get("note", ""), usage, secs

    def ask(self, question, now=None, summarize=True):
        """Returns a dict with everything the UI and the evaluation need."""
        res = dict(question=question, sql=None, note="", df=None, shown=None, answer=None, refused=False,
                   error=None, attempts=0, usage=[], timings={}, unverified=[], truncated=False)
        sql, err = None, None
        for attempt in (1, 2):
            res["attempts"] = attempt
            raw, note, usage, secs = self.generate_sql(question, now, err, sql)
            res["usage"].append(usage)
            res["timings"][f"llm_sql_{attempt}"] = round(secs, 2)
            res["note"] = note
            if raw is None:
                res["refused"] = True
                res["answer"] = note or "I can only answer questions about the recorded market data."
                return res
            try:
                sql = validate(raw)
            except Rejected as e:
                sql, err = raw, f"Rejected by the safety check: {e}"
                res["error"] = err
                continue
            res["sql"] = sql
            try:
                t0 = time.time()
                df, hsecs = self.hive.query(sql)
                res["timings"]["hive"] = round(hsecs, 2)
                res["df"], res["error"] = df, None
                break
            except Exception as e:  # noqa: BLE001
                err = str(e)
                m = re.search(r"(Error while compiling statement: .*?)(?:\\n|;|$)", err) or re.search(r"(FAILED: .*)", err)
                err = m.group(1)[:500] if m else err[:500]
                res["error"] = f"Hive error: {err}"
        if res["df"] is None:
            return res

        df = res["df"]
        res["shown"] = format_rows(df)
        if not summarize:
            return res
        head = res["shown"].head(SUMMARY_ROWS)
        res["truncated"] = len(df) > SUMMARY_ROWS
        table = head.to_csv(index=False) if not head.empty else "(no rows)"
        user = (f"Question: {question}\nWhat the query does: {res['note']}\n"
                f"Rows returned: {len(df)}{' (only the first ' + str(SUMMARY_ROWS) + ' shown)' if res['truncated'] else ''}\n"
                f"Rows (CSV):\n{table}")
        text, usage, secs = self.llm.chat(SUMMARY_MODEL, SUMMARY_SYSTEM, user, max_tokens=700,
                                          est_tokens=len(user) // 3 + 500)
        res["usage"].append(usage)
        res["timings"]["llm_summary"] = round(secs, 2)
        res["answer"] = text
        res["unverified"] = unverified_numbers(text, head, f"{question} {len(df)} {SUMMARY_ROWS}")
        return res
