"""
DAG principal (chemin batch de la Lambda) — cahier des charges §09 :

Acquisition UCI → Bronze → EDA/nettoyage → validation GX → Silver → features →
entraînement/évaluation MLlib → suivi MLflow et promotion conditionnelle → inférence →
réconciliation Gold → publication des KPI.
"""
from __future__ import annotations

import json

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from iticket_common import DEFAULT_ARGS, spark_submit

BATCH = "{{ ti.xcom_pull(task_ids='acquisition_kaggle')['batch_id'] }}"


def _acquire(**_):
    import subprocess
    out = subprocess.run(["python", "/opt/iticket/scripts/acquire_kaggle.py"], check=True,
                         capture_output=True, text=True)
    print(out.stderr)
    return json.loads(out.stdout.strip().splitlines()[-1])


with DAG(
    dag_id="iticket_batch_pipeline",
    description="UCI #498 -> Bronze -> Silver (GX) -> ML (MLflow) -> Gold (cube, KPI)",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule="0 2 * * *",           # recalcul quotidien de l'état consolidé (2h UTC)
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["iticket", "batch", "lambda"],
) as dag:
    acquire = PythonOperator(task_id="acquisition_kaggle", python_callable=_acquire)

    with TaskGroup("bronze_silver") as bronze_silver:
        bronze = BashOperator(task_id="ingestion_bronze", bash_command=spark_submit(
            "batch.BronzeKaggleIngestion",
            "--file {{ ti.xcom_pull(task_ids='acquisition_kaggle')['file'] }} "
            f"--batch-id {BATCH} --sha256 {{{{ ti.xcom_pull(task_ids='acquisition_kaggle')['sha256'] }}}}"))
        eda = BashOperator(task_id="profiling_avant", bash_command=spark_submit(
            "batch.Profiling", f"--batch-id {BATCH} --stage before"))
        clean = BashOperator(task_id="nettoyage_candidats", bash_command=spark_submit(
            "batch.SilverCandidatesBatch", f"--batch-id {BATCH}"))
        gx = BashOperator(task_id="validation_great_expectations",
                          bash_command=f"cd /opt/iticket && python -m quality.gx_validate --mode batch "
                                       f"--batch-id {BATCH} --fail-on-reject-rate 0.05",
                          retries=0)
        admit = BashOperator(task_id="admission_silver", bash_command=spark_submit(
            "batch.SilverAdmissionBatch", f"--batch-id {BATCH}"))
        after = BashOperator(task_id="profiling_apres", bash_command=spark_submit(
            "batch.Profiling", f"--batch-id {BATCH} --stage after"))
        report = BashOperator(task_id="rapport_qualite", bash_command=spark_submit(
            "batch.QualityReport", f"--batch-id {BATCH}"))
        bronze >> eda >> clean >> gx >> admit >> after >> report

    with TaskGroup("machine_learning") as ml:
        features = BashOperator(task_id="features", bash_command=spark_submit("ml.Features"))
        # « common » = variables présentes aussi dans les tickets de l'application (modèle SERVI) ;
        # « sla_risk_full » = analyse sur toutes les variables historiques (comparaison, non servi)
        runs = {"sla_risk": "--target sla_risk --features common",
                "priority": "--target priority --features common",
                "sla_risk_full": "--target sla_risk --features full"}
        for target, args in runs.items():
            train = BashOperator(task_id=f"entrainement_{target}", do_xcom_push=True,
                                 bash_command=spark_submit("ml.TrainModels", args, capture_run_dir=True))
            track = BashOperator(
                task_id=f"mlflow_promotion_{target}",
                bash_command="python /opt/iticket/mlops/track_and_promote.py --run-dir "
                             f"{{{{ ti.xcom_pull(task_ids='machine_learning.entrainement_{target}') }}}}")
            features >> train >> track
        nlp = BashOperator(task_id="entrainement_nlp_conditionnel", do_xcom_push=True,
                           bash_command=spark_submit("ml.TrainCategoryNlp", capture_run_dir=True) + " || true")
        features >> nlp

    inference = BashOperator(task_id="inference_batch", bash_command=spark_submit("ml.BatchInference"))
    gold = BashOperator(task_id="reconciliation_gold_kpi", bash_command=spark_submit("gold.GoldBuild", "--publish true"))

    acquire >> bronze_silver >> ml >> inference >> gold
