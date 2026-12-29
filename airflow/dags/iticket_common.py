"""Paramètres et utilitaires communs aux DAG ITicket AI."""
from __future__ import annotations

import logging
import os
from datetime import timedelta

JARS_DIR = "/opt/iticket/jars"
APP_JAR = f"{JARS_DIR}/iticket-spark.jar"
DEPS = ",".join(f"{JARS_DIR}/{j}" for j in [
    "delta-spark_2.12-3.2.1.jar", "delta-storage-3.2.1.jar", "postgresql-42.7.4.jar",
    "spark-sql-kafka-0-10_2.12-3.5.3.jar", "spark-token-provider-kafka-0-10_2.12-3.5.3.jar",
    "kafka-clients-3.4.1.jar", "commons-pool2-2.11.1.jar"])


def spark_submit(cls: str, args: str = "", cores: int = 2, memory: str = "2g", capture_run_dir: bool = False) -> str:
    """Commande spark-submit (mode client) vers le cluster Spark standalone."""
    cmd = (
        "spark-submit --master ${SPARK_MASTER:-spark://spark-master:7077} --deploy-mode client "
        "--properties-file /opt/iticket/spark-defaults.conf "
        "--conf spark.driver.host=airflow --conf spark.driver.bindAddress=0.0.0.0 "
        "--conf spark.hadoop.fs.permissions.umask-mode=002 "
        f"--conf spark.cores.max={cores} --conf spark.executor.memory={memory} --driver-memory 1g "
        f"--jars {DEPS} --class ma.emsi.iticket.{cls} {APP_JAR} {args}"
    )
    if capture_run_dir:
        # La dernière ligne de stdout (XCom) = chemin du run à tracer dans MLflow
        return f"set -o pipefail; {cmd} | tee /tmp/{cls.replace('.', '_')}.log && " \
               f"grep '^RUN_DIR=' /tmp/{cls.replace('.', '_')}.log | tail -1 | cut -d= -f2"
    return cmd


def publish_task_status(context, failed: int) -> None:
    ti = context["task_instance"]
    url = os.environ.get("PUSHGATEWAY_URL")

    if not url:
        return

    try:
        from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

        reg = CollectorRegistry()

        Gauge(
            "iticket_airflow_task_failed",
            "Etat du dernier resultat de la tache Airflow",
            registry=reg,
        ).set(failed)

        push_to_gateway(
            url,
            job="iticket_airflow_tasks",
            grouping_key={"dag": ti.dag_id, "task": ti.task_id},
            registry=reg,
        )
    except Exception as e:
        logging.warning("Pushgateway indisponible : %s", e)


def on_failure(context) -> None:
    ti = context["task_instance"]
    logging.error("ECHEC %s.%s", ti.dag_id, ti.task_id)
    publish_task_status(context, 1)


def on_success(context) -> None:
    publish_task_status(context, 0)


DEFAULT_ARGS = {
    "owner": "iticket",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure,
    "on_success_callback": on_success,
}
