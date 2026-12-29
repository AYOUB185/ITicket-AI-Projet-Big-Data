"""
Exporter Prometheus ITicket AI (port 9108) — métriques que les exporters standards ne fournissent pas :
  iticket_connector_running             état du connecteur Debezium (1 = RUNNING)
  iticket_connector_tasks_failed        tâches Debezium en échec
  iticket_service_up{service}           disponibilité HTTP des services de la plateforme
  iticket_tickets_waiting_prediction    tickets ouverts sans prédiction depuis > 2 min
  iticket_predictions_last_5m           prédictions publiées sur les 5 dernières minutes
  iticket_gold_refresh_age_seconds      âge du dernier recalcul Gold publié
"""
from __future__ import annotations

import logging
import os
import time

import psycopg2
import requests
from prometheus_client import Gauge, start_http_server

CONNECT = os.environ.get("CONNECT_URL", "http://connect:8083")
CONNECTOR = os.environ.get("CONNECTOR_NAME", "iticket-postgres-cdc")
PG_DSN = os.environ.get("PG_DSN")
SERVICES = {
    "kafka_connect": f"{CONNECT}/",
    "spark_master": "http://spark-master:8080/",
    "spark_streaming": "http://spark-streaming:4040/",
    "airflow": "http://airflow:8080/health",
    "mlflow": "http://mlflow:5000/health",
    "streamlit": "http://app:8501/_stcore/health",
    "grafana": "http://grafana:3000/api/health",
}

g_conn = Gauge("iticket_connector_running", "Connecteur Debezium RUNNING (1) ou non (0)")
g_failed = Gauge("iticket_connector_tasks_failed", "Tâches Debezium en échec")
g_up = Gauge("iticket_service_up", "Service joignable", ["service"])
g_wait = Gauge("iticket_tickets_waiting_prediction", "Tickets ouverts sans prédiction depuis plus de 2 minutes")
g_pred = Gauge("iticket_predictions_last_5m", "Prédictions publiées sur 5 minutes")
g_gold = Gauge("iticket_gold_refresh_age_seconds", "Âge du dernier recalcul Gold publié")


def collect() -> None:
    try:
        st = requests.get(f"{CONNECT}/connectors/{CONNECTOR}/status", timeout=5).json()
        g_conn.set(1 if st["connector"]["state"] == "RUNNING" else 0)
        g_failed.set(sum(t["state"] == "FAILED" for t in st.get("tasks", [])))
    except Exception:  # noqa: BLE001
        g_conn.set(0)
    for name, url in SERVICES.items():
        try:
            g_up.labels(name).set(1 if requests.get(url, timeout=3).status_code < 500 else 0)
        except Exception:  # noqa: BLE001
            g_up.labels(name).set(0)
    if PG_DSN:
        try:
            with psycopg2.connect(PG_DSN) as c, c.cursor() as cur:
                cur.execute("""SELECT count(*) FROM tickets t WHERE NOT EXISTS (SELECT 1 FROM ticket_predictions p
                               WHERE p.ticket_id = t.id) AND t.status NOT IN ('RESOLU','FERME')
                               AND t.created_at < now() - interval '2 minutes'""")
                g_wait.set(cur.fetchone()[0])
                cur.execute("SELECT count(*) FROM ticket_predictions WHERE predicted_at > now() - interval '5 minutes'")
                g_pred.set(cur.fetchone()[0])
                cur.execute("SELECT to_regclass('gold.refresh_status') IS NOT NULL")
                if cur.fetchone()[0]:
                    cur.execute("SELECT EXTRACT(EPOCH FROM now() - max(gold_refreshed_at)) FROM gold.refresh_status")
                    v = cur.fetchone()[0]
                    if v is not None:
                        g_gold.set(float(v))
        except Exception as e:  # noqa: BLE001
            logging.warning("PostgreSQL : %s", e)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    start_http_server(9108)
    while True:
        collect()
        time.sleep(15)
