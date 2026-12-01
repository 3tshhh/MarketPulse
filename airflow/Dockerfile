# MarketPulse step 7: Airflow 3.1 (scheduler, DAG processor, API server/UI, triggerer in one container
# via `airflow standalone`) + the HiveServer2 client the DAG tasks use.
FROM apache/airflow:3.1.7-python3.12
ENV TZ=UTC
# Pin apache-airflow in the same install so pip never up- or downgrades Airflow itself.
# Same Hive client as the dashboard (pure-Python SASL, no system libraries needed).
RUN pip install --no-cache-dir "apache-airflow==3.1.7" "pyhive[hive_pure_sasl]==0.7.0"
