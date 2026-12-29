"""
Réentraînement déclenché SELON LA DISPONIBILITÉ DE LABELS VALIDÉS (cahier des charges §09) :
le DAG ne va plus loin que si assez de nouvelles validations techniciens existent depuis le dernier
entraînement. Aucun modèle n'est promu sans comparaison au baseline (track_and_promote.py).
"""
from __future__ import annotations

import os

import pendulum
from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, ShortCircuitOperator

from iticket_common import DEFAULT_ARGS, spark_submit

MIN_NEW_LABELS = int(os.environ.get("ITICKET_MIN_NEW_LABELS", "200"))


def _enough_labels(**_) -> bool:
    import psycopg2
    since = Variable.get("iticket_last_retrain", default_var="1970-01-01T00:00:00+00:00")
    url = os.environ["ITICKET_PG_URL"].replace("jdbc:postgresql://", "")
    host_port, db = url.split("/", 1)
    host, port = host_port.split(":")
    with psycopg2.connect(host=host, port=port, dbname=db, user=os.environ["ITICKET_PG_USER"],
                          password=os.environ["ITICKET_PG_PASSWORD"]) as c, c.cursor() as cur:
        cur.execute("SELECT count(*) FROM tickets WHERE validated_at > %s AND NOT is_simulated", (since,))
        n = cur.fetchone()[0]
    print(f"{n} nouvelles validations depuis {since} (seuil {MIN_NEW_LABELS})")
    return n >= MIN_NEW_LABELS


def _mark(**_):
    Variable.set("iticket_last_retrain", pendulum.now("UTC").isoformat())


with DAG(
    dag_id="iticket_retrain",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule="0 3 * * 1",          # vérification hebdomadaire (lundi 3h UTC)
    catchup=False, max_active_runs=1, default_args=DEFAULT_ARGS, tags=["iticket", "mlops"],
) as dag:
    check = ShortCircuitOperator(task_id="labels_valides_suffisants", python_callable=_enough_labels)
    features = BashOperator(task_id="features", bash_command=spark_submit("ml.Features"))
    train = BashOperator(task_id="entrainement_priority", do_xcom_push=True,
                         bash_command=spark_submit("ml.TrainModels", "--target priority", capture_run_dir=True))
    track = BashOperator(task_id="mlflow_promotion", bash_command="python /opt/iticket/mlops/track_and_promote.py "
                         "--run-dir {{ ti.xcom_pull(task_ids='entrainement_priority') }}")
    infer = BashOperator(task_id="inference_batch", bash_command=spark_submit("ml.BatchInference"))
    mark = PythonOperator(task_id="memoriser_date", python_callable=_mark)
    check >> features >> train >> track >> infer >> mark
