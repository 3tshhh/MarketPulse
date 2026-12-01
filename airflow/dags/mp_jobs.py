"""
MarketPulse nightly jobs (step 7). Plain Python + Hive SQL, no Airflow imports: the DAG file wires them up.

Every function takes an open HiveSession and a validated UTC day 'yyyy-MM-dd' (see check_day), and is
idempotent: running it twice for the same day gives the same result.

  stream_lag_minutes  how far the live candles are behind now (compaction waits until the stream is current)
  repair_partitions   MSCK REPAIR: register any dt/hr folder the metastore's discovery task has missed
  quality_checks      data-quality checks for the day, stored in dq_results (pass / warn / fail)
  compact             rewrite a day's many small Spark files as one file per partition, removing duplicates,
                      with a before/after checksum
  compute_stats       column statistics for the optimizer
  build_daily_summary gold table: one row per coin per day
"""
import logging
import os
from datetime import datetime, timedelta, timezone

from mp_hive import hdfs_summary

log = logging.getLogger("marketpulse")

EXPECTED_SYMBOLS = int(os.getenv("EXPECTED_SYMBOLS", "40"))
FRESHNESS_MIN = float(os.getenv("STREAM_FRESHNESS_MIN", "15"))


class DataQualityError(RuntimeError):
    """A 'fail' check: data is wrong, retrying will not help."""


class NoDataForDay(RuntimeError):
    """Nothing was collected that day (stack or laptop off): nothing to check, compact or summarize."""


class CompactionError(RuntimeError):
    """Rewritten data does not match the original: stop and investigate."""


# ---------------------------------------------------------------- day handling
def utc_today():
    return datetime.now(timezone.utc).date()


def check_day(day):
    """'yyyy-MM-dd' of a CLOSED UTC day. Raises ValueError otherwise.
    The result is safe to put into SQL: strptime accepts only digits and dashes in that shape."""
    d = datetime.strptime(day.strip(), "%Y-%m-%d").date()
    if d >= utc_today():
        raise ValueError(f"{d} is today or later: its partitions are still being written. "
                         "Only closed UTC days can be processed.")
    return d.isoformat()


def stream_lag_minutes(h):
    """Minutes between now and the end of the newest candle. None = no candles today or yesterday."""
    today = utc_today()
    days = f"'{today - timedelta(days=1)}', '{today}'"
    r = h.one(f"SELECT max(unix_timestamp(window_end)) FROM candles_1m WHERE dt IN ({days})")
    if not r or r[0] is None:
        return None
    return (datetime.now(timezone.utc).timestamp() - int(r[0])) / 60.0


# ---------------------------------------------------------------- partitions
def repair_partitions(h):
    for t in ("candles_1m", "raw_trades", "anomalies"):
        h.run(f"MSCK REPAIR TABLE {t}")


def _partitions(h, table, day):
    """hr values that exist for the day, from the metastore (no data scan)."""
    hrs = []
    for (p,) in h.rows(f"SHOW PARTITIONS {table} PARTITION (dt = '{day}')"):
        # 'dt=2026-11-29/hr=13'
        hrs.append(int(p.split("hr=")[1]))
    return sorted(hrs)


# ---------------------------------------------------------------- data quality
def _q(text):
    """Make free text safe inside a single-quoted Hive string literal."""
    return str(text).replace("\\", " ").replace("'", " ")


def quality_checks(h, day):
    c = h.one(f"""
        SELECT count(*),
               count(DISTINCT symbol),
               count(DISTINCT window_start),
               count(DISTINCT hr),
               count(*) - count(DISTINCT symbol, window_start),
               sum(CASE WHEN low <= 0 OR low > high OR low > least(open, close)
                          OR high < greatest(open, close) THEN 1 ELSE 0 END),
               sum(CASE WHEN last_agg_id - first_agg_id + 1 <> agg_trade_count THEN 1 ELSE 0 END),
               sum(agg_trade_count)
        FROM candles_1m WHERE dt = '{day}'""")
    rows, symbols, minutes, hours, dups, ohlc_bad, gap_min, candle_trades = [x or 0 for x in c]

    raw_rows, raw_invalid = [x or 0 for x in h.one(f"""
        SELECT count(*), sum(CASE WHEN is_valid THEN 0 ELSE 1 END)
        FROM raw_trades WHERE dt = '{day}'""")]
    # distinct valid trades in raw = what the candles should contain (duplicates are counted once)
    raw_distinct = h.one(f"""
        SELECT count(*) FROM (
          SELECT symbol, agg_id FROM raw_trades WHERE dt = '{day}' AND is_valid GROUP BY symbol, agg_id
        ) t""")[0] or 0
    anomalies = h.one(f"SELECT count(*) FROM anomaly_events WHERE dt = '{day}'")[0] or 0

    def pct(a, b):
        return round(100.0 * a / b, 3) if b else 0.0

    coverage = pct(minutes, 1440)
    incomplete = pct(gap_min, rows)
    invalid = pct(raw_invalid, raw_rows)
    recon = pct(candle_trades, raw_distinct)

    # (name, layer, value, threshold, passed, severity if not passed, details)
    spec = [
        # no raw AND no candles = nothing collected (laptop/stack off): warn and skip the day.
        # raw data but no candles = the streaming job is broken: fail.
        ("candles_present", "candles", rows, "> 0", rows > 0, "fail" if raw_rows > 0 else "warn",
         f"{rows} candles for {symbols} coins" if raw_rows > 0 or rows > 0
         else "no data collected this day (stack or laptop was off)"),
        ("candles_ohlc_consistent", "candles", ohlc_bad, "= 0", ohlc_bad == 0, "fail",
         "candles where high/low do not bound open/close, or a price <= 0"),
        ("candles_minute_coverage_pct", "candles", coverage, ">= 95", coverage >= 95, "warn",
         f"{minutes} of 1440 minutes have candles; gaps mean the pipeline or the laptop was down"),
        ("candles_hours_present", "candles", hours, "= 24", hours == 24, "warn",
         f"{hours} hourly partitions"),
        ("candles_symbols", "candles", symbols, f">= {EXPECTED_SYMBOLS}", symbols >= EXPECTED_SYMBOLS, "warn",
         "coins with at least one candle"),
        ("candles_duplicate_rows", "candles", dups, "= 0", dups == 0, "warn",
         "same coin and minute written twice; compaction removes them"),
        ("candles_incomplete_minutes_pct", "candles", incomplete, "<= 1", incomplete <= 1, "warn",
         f"{gap_min} minutes with an agg_id gap (trades the producer never received)"),
        ("raw_invalid_pct", "raw", invalid, "<= 0.1", invalid <= 0.1, "warn",
         f"{raw_invalid} of {raw_rows} raw rows failed validation (kept in raw_trades with raw_json)"),
        ("raw_to_candles_trades_pct", "candles", recon, ">= 99.9", recon >= 99.9, "warn",
         f"{candle_trades} of {raw_distinct} distinct valid raw trades are in a candle; "
         "the rest arrived after the 2-minute watermark"),
        ("anomalies_per_day", "anomalies", anomalies, "<= 50", anomalies <= 50, "warn",
         "more than 50 alerts in a day would be an alert storm; check the rule"),
    ]
    results = [dict(check_name=n, layer=l, value=float(v), threshold=t,
                    status="pass" if ok else sev, details=d)
               for n, l, v, t, ok, sev, d in spec]

    values = ",\n  ".join(
        f"'{r['check_name']}', '{r['layer']}', CAST({r['value']:.6f} AS DOUBLE), "
        f"'{r['threshold']}', '{r['status']}', '{_q(r['details'])}'"
        for r in results)
    h.run(f"""
        INSERT OVERWRITE TABLE dq_results PARTITION (dt = '{day}')
        SELECT check_name, layer, value, threshold, status, details, current_timestamp()
        FROM (SELECT stack({len(results)},
          {values}) AS (check_name, layer, value, threshold, status, details)) s""")

    for r in results:
        log.info("DQ %-5s %-32s %14.3f  (%s)  %s", r["status"].upper(), r["check_name"],
                 r["value"], r["threshold"], r["details"])
    failed = [r["check_name"] for r in results if r["status"] == "fail"]
    if failed:
        raise DataQualityError(f"data-quality gate failed for {day}: {', '.join(failed)} (see dq_results)")
    if rows == 0 and raw_rows == 0:
        raise NoDataForDay(f"no data collected on {day}; checks stored in dq_results, rest of the run skipped")
    return results


# ---------------------------------------------------------------- compaction
CANDLE_COLS = ("window_start, window_end, symbol, open, high, low, close, volume, quote_volume, vwap, "
               "taker_buy_volume, agg_trade_count, trade_count, first_agg_id, last_agg_id, processed_at")
ANOMALY_COLS = ("detected_minute, symbol, direction, price_change_pct, z_score, volume_ratio, quote_volume_5m, "
                "price, price_before, volatility_1m_pct, reason, scope, market_breadth, rule_version, detected_at")
RAW_COLS = ("symbol, agg_id, price, qty, first_trade_id, last_trade_id, trade_ts, event_ts, is_buyer_maker, "
            "ingest_ts, kafka_partition, kafka_offset, kafka_ts, event_time, is_valid, raw_json")

# key   = what makes a row unique (duplicates keep the first row in `order`)
# check = checksum compared before and after the rewrite
SPECS = {
    "candles_1m": dict(folder="candles", cols=CANDLE_COLS, by_hour=False,
                       key="symbol, window_start", order="processed_at DESC",
                       check="count(*), sum(quote_volume), min(unix_timestamp(window_start)), "
                             "max(unix_timestamp(window_start))"),
    "anomalies": dict(folder="anomalies", cols=ANOMALY_COLS, by_hour=False,
                      key="symbol, detected_minute", order="detected_at ASC",   # same row the view keeps
                      check="count(*), sum(price_change_pct), min(unix_timestamp(detected_minute)), "
                            "max(unix_timestamp(detected_minute))"),
    # raw is the biggest layer: one statement per hour keeps each Tez job small inside HiveServer2
    "raw_trades": dict(folder="raw", cols=RAW_COLS, by_hour=True,
                       key="kafka_partition, kafka_offset", order="kafka_ts ASC",  # exact Kafka record id
                       check="count(*), sum(kafka_offset), sum(CASE WHEN is_valid THEN 0 ELSE 1 END), sum(qty)"),
}


def _same(a, b):
    for x, y in zip(a, b):
        if x is None or y is None:
            if x is not y:
                return False
        elif isinstance(x, float) or isinstance(y, float):
            # sums of doubles depend on the order they are added in
            if abs(float(x) - float(y)) > 1e-9 * max(1.0, abs(float(x)), abs(float(y))):
                return False
        elif x != y:
            return False
    return True


def compact(h, table, day):
    """Rewrite one UTC day of `table` with Hive: one Parquet file per hour partition, duplicates removed.

    The streaming job writes up to 3 small files per minute per layer (about 4,300 a day). HDFS keeps
    every file in NameNode memory and every reader pays per-file overhead, so closed days are rewritten.
    Safety: the checksum of the deduplicated input must equal the checksum of the result.
    """
    s = SPECS[table]
    files_before = hdfs_summary(f"{s['folder']}/dt={day}")
    hrs = _partitions(h, table, day)
    if not hrs:
        log.info("%s: no partitions for %s, nothing to compact", table, day)
        return dict(table=table, day=day, files_before=files_before["files"], files_after=files_before["files"],
                    mb_before=0.0, mb_after=0.0, duplicates_removed=0, rows=0)

    scopes = hrs if s["by_hour"] else [None]
    removed = total = 0
    for hr in scopes:
        where = f"dt = '{day}'" + (f" AND hr = {hr}" if hr is not None else "")
        dedup = (f"SELECT {s['cols']}, hr FROM ("
                 f"SELECT t.*, row_number() OVER (PARTITION BY {s['key']} ORDER BY {s['order']}) AS rn "
                 f"FROM {table} t WHERE {where}) x WHERE rn = 1")
        n_in = h.one(f"SELECT count(*) FROM {table} WHERE {where}")[0] or 0
        if n_in == 0:
            continue
        before = h.one(f"SELECT {s['check']} FROM ({dedup}) d")
        # DISTRIBUTE BY hr: all rows of one hour go to one writer -> one file per hour partition
        h.run(f"INSERT OVERWRITE TABLE {table} PARTITION (dt = '{day}', hr) {dedup} DISTRIBUTE BY hr")
        after = h.one(f"SELECT {s['check']} FROM {table} WHERE {where}")
        if not _same(before, after):
            raise CompactionError(f"{table} {where}: checksum before {before} != after {after}")
        removed += n_in - int(before[0])
        total += int(after[0])

    files_after = hdfs_summary(f"{s['folder']}/dt={day}")
    res = dict(table=table, day=day, files_before=files_before["files"], files_after=files_after["files"],
               mb_before=round(files_before["bytes"] / 1e6, 2), mb_after=round(files_after["bytes"] / 1e6, 2),
               duplicates_removed=removed, rows=total)
    log.info("compacted %s", res)
    return res


# ---------------------------------------------------------------- statistics
def compute_stats(h, day):
    """Row counts and column statistics for the optimizer (Hive also gathers basic stats on INSERT;
    this makes sure column stats exist for the day). Stats are only valid while nobody else writes the
    partition, which holds for closed days."""
    done = []
    for table, cols in (("candles_1m", True), ("anomalies", True), ("raw_trades", False)):
        if not _partitions(h, table, day):
            continue
        h.run(f"ANALYZE TABLE {table} PARTITION (dt = '{day}', hr) COMPUTE STATISTICS"
              + (" FOR COLUMNS" if cols else ""))
        done.append(table)
    return done


# ---------------------------------------------------------------- gold
def build_daily_summary(h, day):
    h.run(f"""
        INSERT OVERWRITE TABLE daily_summary PARTITION (dt = '{day}')
        SELECT c.symbol, c.open, c.close, c.high, c.low,
               round(100 * (c.close - c.open) / c.open, 4),
               c.volume, c.quote_volume, c.trade_count, c.minutes_traded,
               round(100 * c.complete_minutes / c.minutes_traded, 2),
               c.max_1m_move_pct,
               CAST(coalesce(a.n, 0) AS INT), CAST(coalesce(a.n_coin, 0) AS INT),
               current_timestamp()
        FROM (
          SELECT symbol,
                 max(CASE WHEN rn_first = 1 THEN open END)  AS open,
                 max(CASE WHEN rn_last = 1 THEN close END)  AS close,
                 max(high) AS high, min(low) AS low,
                 sum(volume) AS volume, sum(quote_volume) AS quote_volume,
                 sum(trade_count) AS trade_count,
                 CAST(count(*) AS INT) AS minutes_traded,
                 sum(CASE WHEN last_agg_id - first_agg_id + 1 = agg_trade_count THEN 1 ELSE 0 END) AS complete_minutes,
                 round(max(100 * abs(close - open) / open), 4) AS max_1m_move_pct
          FROM (
            SELECT symbol, open, high, low, close, volume, quote_volume, trade_count,
                   agg_trade_count, first_agg_id, last_agg_id,
                   row_number() OVER (PARTITION BY symbol ORDER BY window_start ASC)  AS rn_first,
                   row_number() OVER (PARTITION BY symbol ORDER BY window_start DESC) AS rn_last
            FROM candles_1m WHERE dt = '{day}'
          ) m
          GROUP BY symbol
        ) c
        LEFT JOIN (
          SELECT symbol, count(*) AS n, sum(CASE WHEN scope = 'coin' THEN 1 ELSE 0 END) AS n_coin
          FROM anomaly_events WHERE dt = '{day}' GROUP BY symbol
        ) a ON a.symbol = c.symbol""")
    n = h.one(f"SELECT count(*) FROM daily_summary WHERE dt = '{day}'")[0]
    symbols = h.one(f"SELECT count(DISTINCT symbol) FROM candles_1m WHERE dt = '{day}'")[0]
    if n != symbols:
        raise DataQualityError(f"daily_summary {day}: {n} rows but candles have {symbols} coins")
    log.info("daily_summary %s: %s coins", day, n)
    return n
