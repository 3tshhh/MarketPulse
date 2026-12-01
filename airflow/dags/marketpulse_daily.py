"""
### MarketPulse nightly maintenance (step 7)

Runs every night at **02:30 UTC** for the previous UTC day. Trigger it by hand with the `day`
parameter (yyyy-MM-dd) to process or re-process any closed day; every task is idempotent.

| task | what it does |
|---|---|
| resolve_day | which UTC day to process (param `day`, else yesterday); refuses today |
| stream_caught_up | waits until the live candles are less than 15 min old, so compaction never rewrites files the stream may still read; param `force` skips it |
| repair_partitions | MSCK REPAIR on raw_trades, candles_1m, anomalies (fallback for the metastore's discovery task) |
| quality_checks | 10 checks stored in `dq_results`; a *fail* check stops the run, a *warn* is recorded; a day with no data at all is skipped |
| compact_* | Hive INSERT OVERWRITE: thousands of small files become one file per hour, duplicates removed, checksum before = after |
| compute_stats | ANALYZE ... COMPUTE STATISTICS (FOR COLUMNS) for the optimizer |
| build_daily_summary | gold table `daily_summary`: one row per coin per day |
| report | one summary of the run in the log |

All data work runs as SQL inside Hive; Airflow only orchestrates (see airflow/dags/mp_jobs.py).
"""
import logging
from datetime import datetime, timedelta, timezone

from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import Param, chain, dag, get_current_context, task

import mp_jobs as J
from mp_hive import HiveSession

log = logging.getLogger("marketpulse")


@dag(
    dag_id="marketpulse_daily",
    schedule="30 2 * * *",                      # 02:30 UTC: the day is closed and quiet
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,                              # a laptop that was off runs only the latest missed night
    max_active_runs=1,                          # one HiveServer2: never two runs at once
    dagrun_timeout=timedelta(hours=3),
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    params={
        "day": Param("", type="string",
                     description="UTC day yyyy-MM-dd to process. Empty = yesterday."),
        "force": Param(False, type="boolean",
                       description="Skip the stream freshness check (e.g. stream stopped on purpose)."),
    },
    tags=["marketpulse", "maintenance"],
    doc_md=__doc__,
)
def marketpulse_daily():

    @task
    def resolve_day():
        ctx = get_current_context()
        day = (ctx["params"].get("day") or "").strip()
        if not day:
            run_after = getattr(ctx["dag_run"], "run_after", None) or datetime.now(timezone.utc)
            day = (run_after - timedelta(days=1)).strftime("%Y-%m-%d")
        try:
            return J.check_day(day)
        except ValueError as e:
            raise AirflowFailException(str(e)) from e

    @task(retries=3, retry_delay=timedelta(minutes=15))
    def stream_caught_up(day):
        if get_current_context()["params"].get("force"):
            log.warning("force=true: stream freshness check skipped")
            return "skipped (force)"
        with HiveSession() as h:
            lag = J.stream_lag_minutes(h)
        if lag is None or lag > J.FRESHNESS_MIN:
            # after a laptop sleep the stream first catches up on Kafka; compaction must wait for that
            raise RuntimeError(f"live candles are {'missing' if lag is None else f'{lag:.0f} min old'}; "
                               f"waiting until the stream is current (< {J.FRESHNESS_MIN:.0f} min) "
                               f"before rewriting {day}")
        return f"stream lag {lag:.1f} min"

    @task
    def repair_partitions():
        with HiveSession() as h:
            J.repair_partitions(h)

    @task
    def quality_checks(day):
        try:
            with HiveSession() as h:
                res = J.quality_checks(h, day)
        except J.DataQualityError as e:
            raise AirflowFailException(str(e)) from e      # bad data: retrying will not fix it
        except J.NoDataForDay as e:
            raise AirflowSkipException(str(e)) from e      # empty day: downstream tasks are skipped too
        return {r["check_name"]: r["status"] for r in res}

    def _compact(table, day):
        try:
            with HiveSession() as h:
                return J.compact(h, table, day)
        except J.CompactionError as e:
            raise AirflowFailException(str(e)) from e

    @task
    def compact_candles(day):
        return _compact("candles_1m", day)

    @task
    def compact_anomalies(day):
        return _compact("anomalies", day)

    @task(execution_timeout=timedelta(hours=1))
    def compact_raw(day):
        return _compact("raw_trades", day)

    @task
    def compute_stats(day):
        with HiveSession() as h:
            return J.compute_stats(h, day)

    @task
    def build_daily_summary(day):
        try:
            with HiveSession() as h:
                return J.build_daily_summary(h, day)
        except J.DataQualityError as e:
            raise AirflowFailException(str(e)) from e

    @task
    def report(day, dq, compactions, coins):
        warns = [k for k, v in dq.items() if v != "pass"]
        lines = [f"MarketPulse nightly run for {day}",
                 f"  data quality: {len(dq) - len(warns)}/{len(dq)} pass"
                 + (f", warnings: {', '.join(warns)}" if warns else "")]
        for c in compactions:
            lines.append(f"  {c['table']:<11} files {c['files_before']:>5} -> {c['files_after']:<3} "
                         f"MB {c['mb_before']:>7} -> {c['mb_after']:<7} rows {c['rows']:>9} "
                         f"duplicates removed {c['duplicates_removed']}")
        lines.append(f"  daily_summary: {coins} coins")
        text = "\n".join(lines)
        log.info("\n%s", text)
        return text

    day = resolve_day()
    guard = stream_caught_up(day)
    repair = repair_partitions()
    dq = quality_checks(day)
    c1, c2, c3 = compact_candles(day), compact_anomalies(day), compact_raw(day)
    stats = compute_stats(day)
    gold = build_daily_summary(day)
    done = report(day, dq, [c1, c2, c3], gold)
    # one HiveServer2 with a shared heap: run the heavy steps one after another
    chain(guard, repair, dq, c1, c2, c3, stats, gold, done)


marketpulse_daily()
