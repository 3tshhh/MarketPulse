# MarketPulse

Real-time crypto market anomaly monitor. Kafka → Spark Structured Streaming → HDFS/Hive → Streamlit + AI analyst.

## Before anything: preflight

```powershell
powershell -ExecutionPolicy Bypass -File scripts\preflight.ps1
```
Checks the Windows clock, `.wslconfig`, Docker memory and the container clock against Binance. Run it as Administrator with `-Fix` to resync the Windows clock, and with `-Fix -RestartWsl` if the container clock is off (common after sleep). Run it before every demo or benchmark.

## Machine profiles
| Machine | `.wslconfig` | Compose |
|---|---|---|
| 24 GB (baseline, must always work) | `docs\wslconfig.example` (14 GB) | `docker-compose.yml` only |
| 32 GB | `docs\wslconfig.32gb.example` (22 GB) | `copy compose.large.yml docker-compose.override.yml` |

Moving machines: clone the repo, set `.wslconfig`, `wsl --shutdown`, run preflight, `docker compose up -d --build`. Start with empty volumes; don't copy HDFS without Kafka (Spark checkpoints hold Kafka offsets).

## Run the whole project (all 7 steps)

```powershell
powershell -ExecutionPolicy Bypass -File scripts\preflight.ps1     # clock + memory checks
if (!(Test-Path .env)) { copy env.example .env }                  # only if missing; put your GROQ_API_KEY in .env (never commit it)
docker compose up -d --build                                       # first build takes a while
docker compose ps                                                  # one-shot *-init containers show "Exited (0)", the rest "Up"
```
| What | Where |
|---|---|
| Dashboard (live, feed, history, AI analyst) | http://localhost:8501 |
| Airflow (nightly maintenance DAG) | http://localhost:8088 |
| Spark master / streaming job | http://localhost:8080 · http://localhost:4040 |
| HDFS NameNode | http://localhost:9870 |
| HiveServer2 UI | http://localhost:10002 |

Wait at least 70 minutes after the first start before expecting anomalies (the rule needs a 60-minute baseline).
After the first full day, run the Airflow DAG once by hand (see Step 7), then unpause it.
Upgrading an existing install to step 7 (volumes kept): run the three commands at the top of the Step 7 section.

## Step 1 — Producer → Kafka

```bash
docker compose up -d --build
docker compose logs -f producer          # expect "connected: 40 streams" and a stats line every 30s
docker compose run --rm producer python verify_consumer.py 60
```

Peek at raw messages:
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic trades --property print.key=true --max-messages 5
```

Done when the verifier prints `PASS`, it sees about 40 symbols, there are no agg_id gaps, and p95 latency is under 1 s.

Survival tests:
- `docker compose restart kafka`: the producer must recover by itself. Check the logs for `failed=0` after it reconnects.
- Turn Wi-Fi off for 30 s: the WebSocket must reconnect with backoff. Expect gaps during the outage. That's real data loss, so write it down for later.

## Step 2 — Spark candles → HDFS

```bash
docker compose up -d --build          # first build downloads Spark image + Kafka jars
docker compose ps                     # hdfs-init and kafka-init should be "Exited (0)"
docker compose logs -f spark-candles  # one [raw] and one [candles] line per minute
```

UIs: HDFS http://localhost:9870 · Spark master http://localhost:8080 · candles job http://localhost:4040

Look at the files:
```bash
docker exec namenode hdfs dfs -ls -R /marketpulse/candles | head
docker exec namenode hdfs dfs -du -h /marketpulse
```

Acceptance check (after the job has run 20+ minutes):
```bash
docker compose exec spark-master /opt/spark/bin/spark-submit --master local[2] --driver-memory 1g /opt/jobs/verify_candles.py --minutes 15
```
Done when it prints `PASS`: 0 duplicate candles, 0 stream/batch mismatches, OHLC and volume match Binance klines on at least 99% of minutes.

Reset step 2 completely (deletes all HDFS data and checkpoints):
```bash
docker compose stop spark-candles
docker exec namenode hdfs dfs -rm -r -skipTrash /marketpulse/candles /marketpulse/raw /marketpulse/_checkpoints
docker compose up -d hdfs-init spark-candles
```

## Step 3 — Hive tables

```bash
docker compose up -d --build                  # adds postgres, hive-metastore, hiveserver2, hive-init
docker compose ps                             # hive-init "Exited (0)"; metastore + hiveserver2 healthy
docker compose logs hive-init                 # DDL output, ends with SHOW PARTITIONS
docker stats --no-stream                      # real memory per container
```

Interactive SQL:
```bash
docker exec -it hiveserver2 beeline -u jdbc:hive2://localhost:10000/marketpulse -n analyst
```

Acceptance + latency benchmark:
```bash
docker exec hiveserver2 beeline -u jdbc:hive2://localhost:10000/marketpulse -n analyst -f /opt/sql/test_queries.sql
```
Done when every query runs, Q2 `minutes_behind` is about 3–5 (no time-zone shift), and a new `hr=` partition shows up within about 2 min of a new UTC hour without running MSCK.

Manual partition fallback:
```bash
docker exec hiveserver2 beeline -u jdbc:hive2://localhost:10000/marketpulse -n admin -e "MSCK REPAIR TABLE candles_1m; MSCK REPAIR TABLE raw_trades;"
```

## Step 4 — Anomaly detection

Live: the streaming app runs a third query that scores every new candle with `spark/jobs/anomaly_rules.py` and writes events to HDFS `anomalies/` (Hive view `anomaly_events`) and Kafka `anomalies`.
```bash
docker compose restart spark-candles               # job code is mounted; restart picks up the anomaly query
docker compose run --rm hive-init                 # creates table anomalies + view anomaly_events
docker compose logs -f spark-candles | Select-String "anomalies|ANOMALY"
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic anomalies --from-beginning --max-messages 5
```

Backtest + evaluation: see `docs/ANOMALY_EVALUATION.md`.

### Smoke test: live anomaly write path (HDFS + Kafka + Hive)
Real anomalies are rare, so force events with very low thresholds into a **separate** path/topic/checkpoint.
The real `anomalies` table, topic and checkpoint aren't touched; when you switch back, the real query catches up on the minutes it missed.

1. Create the smoke topic (auto-create is off):
   `docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic anomalies_smoke --partitions 1 --replication-factor 1`
2. Add to `.env` (and remove any existing `ANOMALIES_TOPIC=` line):
   ```
   AD_VOL_RATIO=1.5
   AD_Z_RET=1.5
   AD_MIN_ABS_RET=0.0005
   AD_MIN_QV5_USDT=0
   ANOMALIES_PATH=hdfs://namenode:8020/marketpulse/_smoke/anomalies
   ANOMALIES_CKPT=hdfs://namenode:8020/marketpulse/_smoke/ckpt
   ANOMALIES_TOPIC=anomalies_smoke
   ```
3. `docker compose up -d spark-candles`, wait 3 min, then check that `[ANOMALY]` lines appear in `docker compose logs spark-candles`.
4. Check all three sinks:
   ```
   docker exec namenode hdfs dfs -ls -R /marketpulse/_smoke/anomalies | head
   docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic anomalies_smoke --from-beginning --max-messages 3
   docker exec hiveserver2 beeline -u jdbc:hive2://localhost:10000/marketpulse -n admin -e "CREATE EXTERNAL TABLE anomalies_smoke LIKE anomalies LOCATION 'hdfs://namenode:8020/marketpulse/_smoke/anomalies'; MSCK REPAIR TABLE anomalies_smoke; SELECT detected_minute, symbol, scope, reason FROM anomalies_smoke LIMIT 5;"
   ```
5. Clean up: delete the 7 lines from `.env` (put `ANOMALIES_TOPIC=anomalies` back if you had it), then:
   ```
   docker compose up -d spark-candles
   docker exec hiveserver2 beeline -u jdbc:hive2://localhost:10000/marketpulse -n admin -e "DROP TABLE anomalies_smoke;"
   docker exec namenode hdfs dfs -rm -r -skipTrash /marketpulse/_smoke
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic anomalies_smoke
   ```
   Check the logs show `'rule': 'z_v2', 'vol_ratio': 8.0 ... output: hdfs://namenode:8020/marketpulse/anomalies`.

## Step 5 — Dashboard
```bash
docker compose up -d --build streamlit
docker compose logs -f streamlit
```
Open http://localhost:8501
- **Live market**: all coins' 5- and 60-minute moves plus one coin's live chart, built straight from Kafka `trades` (the current minute is still forming). Anomaly markers come from Kafka `anomalies`.
- **Anomaly feed**: single-coin events one by one, market-wide bursts grouped; each has a chart toggle.
- **History**: Hive queries over candles_1m / anomaly_events for any stored day, with the SQL and run time shown.
- **AI analyst**: placeholder for step 6.

## Step 6 — AI analyst (text-to-SQL)
Put your key in `.env` (never commit it; `.env` is git-ignored): `GROQ_API_KEY=gsk_...`
```bash
docker compose up -d --build streamlit
docker compose exec streamlit python tests/check_sqlguard.py      # safety-check unit cases
```
Open http://localhost:8501 → **AI analyst**. Every answer shows its SQL, attempts, tokens and timings.

Evaluation (42 questions with gold SQL, clock pinned to 2026-11-24 23:59 UTC; resumes if interrupted):
```bash
docker compose exec streamlit python -m eval.run_eval
docker compose exec streamlit python -m eval.run_eval --with-summary --reset   # also checks answer numbers
```
Results: `data/eval/summary.md`, `data/eval/results.jsonl`. Groq free tier is about 8K tokens/min, so a full run takes about 15–25 min.
Switching provider is config only: `LLM_BASE_URL`, `LLM_API_KEY`, `LLM_SQL_MODEL`, `LLM_SUMMARY_MODEL`.

## Step 7 — Airflow (nightly maintenance)
One DAG, `marketpulse_daily`, runs at 02:30 UTC for the previous UTC day: partition repair → data-quality checks → compaction (candles, anomalies, raw) → statistics → `daily_summary` gold table. All data work is Hive SQL; Airflow orchestrates.
```bash
docker compose run --rm hive-init                 # creates the new tables daily_summary + dq_results (idempotent)
docker compose restart spark-candles              # picks up spark.sql.files.ignoreMissingFiles (needed once compaction runs)
docker compose up -d --build airflow              # airflow-db-init creates the `airflow` database first
docker compose logs -f airflow                    # wait for the API server / scheduler to start
```
Open http://localhost:8088 (dev mode: no login). The DAG starts **paused**.
First run by hand for a closed day (replace the date), then unpause so it runs every night:
```bash
docker compose exec airflow airflow dags unpause marketpulse_daily
docker compose exec airflow airflow dags trigger marketpulse_daily --conf '{"day": "2026-11-29"}'
```
Add `"force": true` to the conf if the live stream is stopped on purpose (otherwise the run waits until the live candles are < 15 min old).
Check the results:
```bash
docker compose exec hiveserver2 beeline -u jdbc:hive2://localhost:10000/marketpulse -n admin --silent=true -e "
SELECT check_name, value, threshold, status FROM dq_results WHERE dt = '2026-11-29';
SELECT symbol, close, change_pct, round(quote_volume) AS usdt, anomaly_count FROM daily_summary WHERE dt = '2026-11-29' ORDER BY quote_volume DESC LIMIT 10;"
```
The `report` task log shows the file counts before/after compaction. A whole day takes roughly 10–25 min, most of it raw_trades (one Hive job per hour).
