"""
Surveillance du chemin streaming (service continu) : Airflow contrôle son état sans l'exécuter.

- Connecteur Debezium : état RUNNING, redémarrage automatique des tâches en échec ;
- Application Spark Streaming active sur le master ;
- Service GX : aucun micro-lot CDC en attente de validation depuis plus de N minutes.
Toute anomalie fait échouer la tâche (notification + métrique Prometheus).
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import pendulum
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

from iticket_common import DEFAULT_ARGS

CONNECT = os.environ.get("CONNECT_URL", "http://connect:8083")
CONNECTOR = "iticket-postgres-cdc"
SPARK_UI = os.environ.get("SPARK_MASTER_UI", "http://spark-master:8080")
MAX_GX_LAG_MIN = int(os.environ.get("ITICKET_MAX_GX_LAG_MIN", "10"))


def check_connector(**_):
    st = requests.get(f"{CONNECT}/connectors/{CONNECTOR}/status", timeout=10).json()
    failed = [t["id"] for t in st.get("tasks", []) if t["state"] == "FAILED"]
    for tid in failed:
        requests.post(f"{CONNECT}/connectors/{CONNECTOR}/tasks/{tid}/restart", timeout=10)
    if st["connector"]["state"] != "RUNNING" or failed:
        raise RuntimeError(f"Debezium non opérationnel : {st}")
    print("Debezium RUNNING", st)


def check_spark_stream(**_):
    master = os.environ.get("SPARK_MASTER", "")

    if master.startswith("local"):
        url = os.environ.get(
            "SPARK_STREAMING_UI",
            "http://spark-streaming:4040",
        )

        response = requests.get(
            url.rstrip("/") + "/metrics/prometheus",
            timeout=15,
        )
        response.raise_for_status()

        expected = [
            "q1_kafka_to_bronze",
            "q2_bronze_to_candidates",
            "q3_admitted_to_silver_gold",
        ]

        missing = [
            name for name in expected
            if f"_spark_streaming_{name}_latency_Value"
            not in response.text
        ]

        if missing:
            raise RuntimeError(
                f"Metriques Streaming absentes : {missing}"
            )

        print("Spark Streaming local : trois requetes detectees")
        return

    response = requests.get(f"{SPARK_UI}/json/", timeout=10)
    response.raise_for_status()

    apps = response.json().get("activeapps", [])
    names = [a["name"] for a in apps]

    if "iticket-cdc-stream" not in names:
        raise RuntimeError(
            f"Spark Streaming inactif : {names}"
        )

    print("Spark Streaming standalone actif")


def check_gx_lag(**_):
    import sys
    sys.path.insert(0, "/opt/iticket")
    from quality import lake_io
    from quality.gx_validate import pending_batches
    pending = [b for b in pending_batches() if b.startswith("cdc-")]
    if not pending:
        print("Aucun micro-lot en attente"); return
    # Âge du plus ancien micro-lot en attente (horodatage d'ingestion)
    import pyarrow.compute as pc
    t = lake_io.read(lake_io.CANDIDATES, batch_id=pending[0], columns=["ingestion_ts"])
    oldest = pc.min(t.column("ingestion_ts")).as_py()
    lag = datetime.now(timezone.utc) - oldest.replace(tzinfo=oldest.tzinfo or timezone.utc)
    if lag > timedelta(minutes=MAX_GX_LAG_MIN):
        raise RuntimeError(f"{len(pending)} micro-lots en attente GX ; le plus ancien depuis {lag}")
    print(f"{len(pending)} micro-lots en attente, retard {lag}")


with DAG(
    dag_id="iticket_streaming_watchdog",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule="*/10 * * * *", catchup=False, max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 0}, tags=["iticket", "streaming", "monitoring"],
) as dag:
    PythonOperator(task_id="debezium", python_callable=check_connector)
    PythonOperator(task_id="spark_streaming", python_callable=check_spark_stream)
    PythonOperator(task_id="gx_micro_lots", python_callable=check_gx_lag)
