"""Actualise régulièrement les tables et KPI Gold depuis les tables courantes."""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

from iticket_common import DEFAULT_ARGS, spark_submit


with DAG(
    dag_id="iticket_gold_refresh",
    description="Recalcule et publie les KPI Gold sans réentraîner les modèles",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["iticket", "gold", "freshness"],
) as dag:
    BashOperator(
        task_id="reconciliation_gold_kpi",
        bash_command=spark_submit("gold.GoldBuild", "--publish true"),
    )
