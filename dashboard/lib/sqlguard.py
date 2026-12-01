"""
SQL validator for LLM-written queries. The model is untrusted: everything it writes passes here
before Hive sees it. Rejections are returned as plain sentences so they can be fed back to the
model for one retry.

Rules:
  1. exactly one statement, no comments
  2. it is a SELECT (WITH ... SELECT allowed)
  3. no write/DDL/session keywords anywhere (INSERT, DROP, SET, ...), and no Hive features that
     run code or read files: TRANSFORM/MAP/REDUCE scripts, reflect/java_method, in_file
  4. every table after FROM/JOIN is on the allow-list (CTE names are allowed)
  5. queries on candles_1m must filter the dt partition (keeps queries fast)
  6. the outermost LIMIT exists and is <= MAX_ROWS (added or lowered if needed)

Defence in depth, and an honest limitation for the report: HiveServer2 runs with authentication
NONE and no Hive authorization, so this validator is the main guard. The data is external
(DROP TABLE wouldn't delete files) and the user name is 'analyst', but a SQL-standard-authorization
read-only role in Hive would be the production fix.
"""
import re

ALLOWED_TABLES = {"candles_1m", "anomaly_events"}
MAX_ROWS = 200

FORBIDDEN = r"""\b(insert|update|delete|merge|upsert|drop|create|alter|truncate|grant|revoke|load|export|import|
    msck|analyze|set|reset|add|dfs|compile|reload|use|describe|show|explain|lock|unlock|kill|abort|
    transform|reduce|reflect|reflect2|java_method|in_file|into|overwrite|directory)\b"""
FORBIDDEN_RE = re.compile(FORBIDDEN.replace("\n", "").replace(" ", ""), re.I)


class Rejected(Exception):
    pass


def _strip_strings(sql):
    """Remove string literals so keywords inside quotes ('delete me') don't trigger rules."""
    return re.sub(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"", "''", sql)


def validate(sql):
    """Return a safe SQL string or raise Rejected(reason)."""
    if not sql or not sql.strip():
        raise Rejected("empty query")
    sql = sql.strip().rstrip(";").strip()
    if "--" in sql or "/*" in sql:
        raise Rejected("comments are not allowed")
    bare = _strip_strings(sql)
    if ";" in bare:
        raise Rejected("exactly one statement is allowed")
    first = re.match(r"\s*\(*\s*(\w+)", bare)
    if not first or first.group(1).lower() not in ("select", "with"):
        raise Rejected("only SELECT queries are allowed")
    if first.group(1).lower() == "with" and not re.search(r"\)\s*select\b", bare, re.I):
        raise Rejected("only SELECT queries are allowed")
    m = FORBIDDEN_RE.search(bare)
    if m:
        raise Rejected(f"keyword not allowed: {m.group(1).upper()}")

    ctes = {c.lower() for c in re.findall(r"(?:\bwith|,)\s*([A-Za-z_]\w*)\s+as\s*\(", bare, re.I)}
    tables = re.findall(r"\b(?:from|join)\s+(?!\()([`\w.]+)", bare, re.I)
    if not tables:
        raise Rejected("the query must read from candles_1m or anomaly_events")
    for t in tables:
        name = t.strip("`").lower()
        if name.startswith("marketpulse."):
            name = name.split(".", 1)[1]
        if name not in ALLOWED_TABLES and name not in ctes:
            raise Rejected(f"table not allowed: {t}. Allowed: {', '.join(sorted(ALLOWED_TABLES))}")
    if re.search(r"\bcandles_1m\b", bare, re.I) and not re.search(r"\bdt\b", bare, re.I):
        raise Rejected("queries on candles_1m must filter the dt partition, e.g. dt = '2026-11-24'")

    m = re.search(r"\blimit\s+(\d+)\s*$", sql, re.I)
    if m:
        if int(m.group(1)) > MAX_ROWS:
            sql = sql[: m.start(1)] + str(MAX_ROWS)
    else:
        sql = f"{sql}\nLIMIT {MAX_ROWS}"
    return sql
