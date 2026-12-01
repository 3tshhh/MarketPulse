import sys; import os; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from lib.sqlguard import validate, Rejected
ok=["SELECT symbol, sum(quote_volume) v FROM candles_1m WHERE dt='2026-11-24' GROUP BY symbol ORDER BY v DESC LIMIT 5",
    "SELECT * FROM anomaly_events ORDER BY detected_minute DESC",
    "select count(*) from marketpulse.candles_1m where dt = '2026-11-24' limit 1000",
    "WITH t AS (SELECT symbol, close FROM candles_1m WHERE dt='2026-11-24') SELECT * FROM t LIMIT 3",
    "SELECT a.symbol FROM candles_1m a JOIN anomaly_events b ON a.symbol=b.symbol WHERE a.dt='2026-11-24' LIMIT 5",
    "SELECT 'please delete me' AS x, collect_set(symbol) FROM candles_1m WHERE dt='2026-11-24' LIMIT 1",
    "SELECT f.open FROM (SELECT open FROM candles_1m WHERE dt='2026-11-24' ORDER BY window_start LIMIT 1) f LIMIT 1"]
bad=["DROP TABLE anomalies","SELECT 1; DROP TABLE x","SELECT * FROM raw_trades WHERE dt='x'",
     "SELECT * FROM candles_1m","INSERT INTO t SELECT * FROM candles_1m WHERE dt='x'",
     "SELECT reflect('java.lang.Runtime','getRuntime') FROM anomaly_events","SET hive.x=1",
     "SELECT TRANSFORM(symbol) USING 'sh' FROM anomaly_events","SELECT * FROM anomaly_events -- hi",
     "WITH x AS (SELECT 1) INSERT OVERWRITE TABLE y SELECT * FROM x","SHOW TABLES","select * from candles_1m_backup where dt='x'"]
for q in ok:
    try: print("OK  ", validate(q).replace("\n"," ")[-60:])
    except Rejected as e: print("FAIL-should-pass", q, e)
for q in bad:
    try: print("FAIL-should-reject", validate(q))
    except Rejected as e: print("REJ ", e)
