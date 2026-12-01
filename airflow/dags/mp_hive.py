"""
HiveServer2 + WebHDFS helpers for the MarketPulse nightly DAG (step 7).

All transformations run as SQL inside Hive (ELT on data already in the lake). Airflow only orchestrates:
it sends statements, reads back small results and decides pass / fail.

One HiveSession = one HiveServer2 connection = one Tez session. Tez start-up costs several seconds,
so each task opens one session and runs all its statements on it.
"""
import json
import logging
import os
import time
import urllib.error
import urllib.request

from pyhive import hive

HOST = os.getenv("HIVE_HOST", "hiveserver2")
PORT = int(os.getenv("HIVE_PORT", "10000"))
USER = os.getenv("HIVE_USER", "airflow")
DB = os.getenv("HIVE_DB", "marketpulse")
WEBHDFS = os.getenv("WEBHDFS_URL", "http://namenode:9870/webhdfs/v1")
LAKE_ROOT = os.getenv("LAKE_ROOT", "/marketpulse")

log = logging.getLogger("marketpulse")

# Applied to every session.
SESSION_SETTINGS = (
    # INSERT OVERWRITE ... PARTITION (dt = '...', hr): hr is filled from the data (dynamic partitions)
    "SET hive.exec.dynamic.partition=true",
    "SET hive.exec.dynamic.partition.mode=nonstrict",
    # same codec Spark uses
    "SET parquet.compression=SNAPPY",
    # if a write still produces several small files, merge them at the end of the job
    "SET hive.merge.tezfiles=true",
    "SET hive.merge.smallfiles.avgsize=134217728",
    "SET hive.merge.size.per.task=268435456",
    # Spark keeps a _spark_metadata folder in the table root; MSCK must not choke on it
    "SET hive.msck.path.validation=ignore",
)


class HiveSession:
    def __enter__(self):
        self.conn = hive.Connection(host=HOST, port=PORT, username=USER, database=DB, auth="NONE")
        self.cur = self.conn.cursor()
        for stmt in SESSION_SETTINGS:
            self.cur.execute(stmt)
        return self

    def __exit__(self, *exc):
        try:
            self.conn.close()
        except Exception:  # noqa: BLE001
            pass

    def run(self, sql):
        t0 = time.time()
        log.info("HIVE> %s", " ".join(sql.split())[:500])
        self.cur.execute(sql)
        log.info("      %.1f s", time.time() - t0)

    def rows(self, sql):
        self.run(sql)
        return self.cur.fetchall()

    def one(self, sql):
        r = self.rows(sql)
        return r[0] if r else None


def hdfs_summary(rel_path):
    """File count and bytes under LAKE_ROOT/rel_path, via the NameNode's WebHDFS REST API."""
    url = f"{WEBHDFS}{LAKE_ROOT}/{rel_path}?op=GETCONTENTSUMMARY&user.name={USER}"
    try:
        with urllib.request.urlopen(url, timeout=30) as r:
            cs = json.load(r)["ContentSummary"]
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return {"files": 0, "bytes": 0}
        raise
    return {"files": int(cs["fileCount"]), "bytes": int(cs["length"])}
