import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator
from iticket_common import on_failure, on_success

with DAG(
    dag_id="iticket_monitoring_smoke",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={
        "retries": 0,
        "on_failure_callback": on_failure,
        "on_success_callback": on_success,
    },
    tags=["iticket", "monitoring", "test"],
) as dag:

    BashOperator(
        task_id="verification_statsd",
        bash_command="{% if run_id.startswith('monitoring-fail-') %}exit 1{% else %}echo MONITORING_AIRFLOW_OK{% endif %}",
    )
