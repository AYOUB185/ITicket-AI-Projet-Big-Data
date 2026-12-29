"""Les DAG Airflow sont syntaxiquement valides et couvrent la chaîne exigée."""
import ast

from conftest import ROOT


def test_dags_parse_et_etapes():
    src = {p.name: p.read_text(encoding="utf-8") for p in (ROOT / "airflow/dags").glob("*.py")}
    for name, code in src.items():
        ast.parse(code, filename=name)
    main = src["iticket_batch_pipeline.py"]
    for step in ("acquisition_kaggle", "ingestion_bronze", "validation_great_expectations", "admission_silver",
                 "features", "entrainement_", "mlflow_promotion_", "reconciliation_gold_kpi"):
        assert step in main
