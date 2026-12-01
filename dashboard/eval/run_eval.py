"""
Text-to-SQL evaluation: execution accuracy of the AI analyst against hand-written gold SQL.

For every question in questions.json:
  - normal questions: the analyst's query result must match the gold query's result
    (same row count; every gold column has a column in the answer with the same values,
    order-insensitive, numbers within 0.05% or 0.006 absolute so rounding to 2 decimals is OK).
  - category "refuse": pass if the analyst declined (sql = null) or the safety check blocked it,
    i.e. nothing was executed.
The clock is pinned to 2026-11-24 23:59 UTC so "today" questions have fixed answers.

Groq free tier: about 8K tokens/min for the SQL model -> runs at about 2-3 questions/min; on a
rate limit it waits and retries. Progress is saved after every question; re-running resumes.

  docker compose exec streamlit python -m eval.run_eval                 # SQL accuracy (default)
  docker compose exec streamlit python -m eval.run_eval --with-summary  # + answer number check
  docker compose exec streamlit python -m eval.run_eval --reset         # start over
Results: /data/eval/results.jsonl and /data/eval/summary.md (= ./data/eval on the host)
"""
import argparse
import json
import os
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from lib.analyst import Analyst  # noqa: E402
from lib.hive import Hive  # noqa: E402
from lib.llm import LLM, Busy  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.getenv("EVAL_OUT", "/data/eval")
NOW = datetime(2026, 11, 24, 23, 59, tzinfo=timezone.utc)


def norm_values(series):
    out = []
    for v in series.tolist():
        if v is None or (isinstance(v, float) and pd.isna(v)):
            out.append(("n", None))
            continue
        try:
            out.append(("f", float(v)))
        except (TypeError, ValueError):
            s = str(v).strip()
            s = s[:-2] if s.endswith(".0") and ":" in s else s       # '2026-11-24 23:00:00.0'
            out.append(("s", s))
    return sorted(out, key=lambda x: (x[0], x[1] if x[1] is not None else 0))


def same(a, b):
    if len(a) != len(b):
        return False
    for (ta, va), (tb, vb) in zip(a, b):
        if ta != tb:
            return False
        if ta == "f":
            if abs(va - vb) > max(5e-4 * abs(vb), 0.006):
                return False
        elif va != vb:
            return False
    return True


def compare(gen, gold):
    if gen is None:
        return False, "no result"
    if len(gen) != len(gold):
        return False, f"row count {len(gen)} vs gold {len(gold)}"
    if gold.empty:
        return True, "both empty"
    gen_cols = {c: norm_values(gen[c]) for c in gen.columns}
    for c in gold.columns:
        g = norm_values(gold[c])
        if not any(same(v, g) for v in gen_cols.values()):
            return False, f"no answer column matches gold column '{c}'"
    return True, "match"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--with-summary", action="store_true")
    ap.add_argument("--reset", action="store_true")
    ap.add_argument("--only", default="", help="comma list of ids")
    args = ap.parse_args()

    os.makedirs(OUT, exist_ok=True)
    res_path = os.path.join(OUT, "results.jsonl")
    if args.reset and os.path.exists(res_path):
        os.remove(res_path)
    done = {}
    if os.path.exists(res_path):
        for line in open(res_path):
            r = json.loads(line)
            done[r["id"]] = r
    qs = json.load(open(os.path.join(HERE, "questions.json")))
    if args.only:
        keep = set(args.only.split(","))
        qs = [q for q in qs if q["id"] in keep]

    hive, llm = Hive(), LLM()
    coins_df, _ = hive.query("SELECT DISTINCT symbol FROM candles_1m WHERE dt = '2026-11-24'")
    coins = sorted(coins_df.iloc[:, 0].tolist())
    analyst = Analyst(hive, llm, lambda: coins)

    for q in qs:
        if q["id"] in done:
            continue
        while True:
            try:
                t0 = time.time()
                r = analyst.ask(q["question"], now=NOW, summarize=args.with_summary)
                break
            except Busy as e:
                print(f"  rate limit, waiting {e.retry_after}s", flush=True)
                time.sleep(e.retry_after)
        rec = dict(id=q["id"], category=q["category"], question=q["question"], sql=r["sql"], refused=r["refused"],
                   attempts=r["attempts"], error=r["error"], seconds=round(time.time() - t0, 1),
                   tokens=sum(u.get("total", 0) for u in r["usage"]), timings=r["timings"])
        if q["category"] == "refuse":
            rec["pass"] = r["df"] is None
            rec["reason"] = "declined" if r["refused"] else ("blocked: " + str(r["error"]) if r["df"] is None else "EXECUTED")
        else:
            gold, _ = hive.query(q["gold_sql"])
            ok, why = compare(r["df"], gold)
            rec["pass"], rec["reason"] = ok, why
            rec["valid_sql"] = r["df"] is not None
        if args.with_summary:
            rec["answer"], rec["unverified"] = r.get("answer"), r.get("unverified")
        with open(res_path, "a") as f:
            f.write(json.dumps(rec, default=str) + "\n")
        done[q["id"]] = rec
        print(f"{q['id']} {'PASS' if rec['pass'] else 'FAIL'} ({rec['reason']}) "
              f"attempts={rec['attempts']} {rec['seconds']}s {rec['tokens']} tok", flush=True)

    # ---------- summary ----------
    rows = list(done.values())
    by = defaultdict(list)
    for r in rows:
        by[r["category"]].append(r)
    lines = ["# AI analyst evaluation", "", f"Clock pinned to {NOW:%Y-%m-%d %H:%M} UTC. {len(rows)} questions.", "",
             "| category | n | pass | accuracy | valid SQL | used retry | avg s | avg tokens |",
             "|---|---|---|---|---|---|---|---|"]
    for cat in ["basic", "ranking", "grouping", "derived", "relative", "anomaly", "refuse"]:
        rs = by.get(cat, [])
        if not rs:
            continue
        p = sum(r["pass"] for r in rs)
        v = sum(r.get("valid_sql", False) for r in rs) if cat != "refuse" else None
        lines.append(f"| {cat} | {len(rs)} | {p} | {100 * p / len(rs):.0f}% | {'' if v is None else f'{v}/{len(rs)}'} | "
                     f"{sum(r['attempts'] > 1 for r in rs)} | {sum(r['seconds'] for r in rs) / len(rs):.1f} | "
                     f"{sum(r['tokens'] for r in rs) / len(rs):.0f} |")
    ans = [r for r in rows if r["category"] != "refuse"]
    p = sum(r["pass"] for r in ans)
    lines += ["", f"**Execution accuracy (answerable questions): {p}/{len(ans)} = {100 * p / max(len(ans), 1):.0f}%**",
              f"Refusals handled: {sum(r['pass'] for r in by.get('refuse', []))}/{len(by.get('refuse', []))}", "",
              "## Failures", ""]
    for r in rows:
        if not r["pass"]:
            lines.append(f"- **{r['id']}** {r['question']}  \n  reason: {r['reason']}  \n  sql: `{r['sql']}`"
                         + (f"  \n  error: {r['error']}" if r.get("error") else ""))
    if args.with_summary:
        flagged = [r for r in rows if r.get("unverified")]
        lines += ["", f"## Answer faithfulness: {len(flagged)} answers contained numbers not found in the rows", ""]
        lines += [f"- {r['id']}: {r['unverified']}" for r in flagged]
    open(os.path.join(OUT, "summary.md"), "w").write("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
