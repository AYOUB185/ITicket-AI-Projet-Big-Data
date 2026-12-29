#!/usr/bin/env python3
"""
MLflow : traçabilité + registre + promotion conditionnelle (cahier des charges §09).

Après chaque entraînement Spark MLlib (ma.emsi.iticket.ml.TrainModels), ce script :
  1. trace le run : jeu de données et version, paramètres, métriques (test, validation, baseline),
     matrice de confusion, rapport JSON, et le PipelineModel Spark comme artefact ;
  2. enregistre une nouvelle version dans le registre de modèles ;
  3. PROMEUT la version (alias « champion ») uniquement si :
       - F1 macro test > F1 macro du baseline (règle impact × urgence ou classe majoritaire),
       - et pas de régression vs le champion actuel (F1 macro, rappel de la classe critique) ;
  4. publie le champion pour l'inférence batch/streaming : <lake>/models/<nom>/champion/.

Retour arrière : --rollback --model iticket-sla-risk --version 3

Usage : python mlops/track_and_promote.py --run-dir /lakehouse/models/iticket-sla-risk/runs/<run_id>
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from pathlib import Path

import mlflow
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

LAKE = os.environ.get("ITICKET_LAKE", "/lakehouse")
MAX_F1_REGRESSION = float(os.environ.get("ITICKET_MAX_F1_REGRESSION", "0.005"))
MAX_RECALL_REGRESSION = float(os.environ.get("ITICKET_MAX_RECALL_REGRESSION", "0.02"))
CRITICAL = {"priority": "P1", "sla_risk": "1.0", "category": None}


def per_class(ev: dict, label: str | None, key: str) -> float:
    if not label:
        return 0.0
    for c in ev.get("per_class", []):
        if c["label"] == label:
            return float(c[key])
    return 0.0


def log_run(m: dict, run_dir: Path) -> str:
    mlflow.set_experiment(m["model_name"])
    with mlflow.start_run(run_name=m["run_id"]) as run:
        mlflow.set_tags({"target": m["target"], "algorithm": m["algorithm"], "run_dir": str(run_dir),
                         "rule_determined": str(m.get("rule_determined", False)).lower(),
                         "features_table": m.get("data", {}).get("features_table", "")})
        params = {k: v for k, v in m.get("params", {}).items()}
        params.update({f"data_{k}": v for k, v in m.get("data", {}).items()})
        params["algorithm"] = m["algorithm"]
        mlflow.log_params({k: str(v)[:500] for k, v in params.items()})

        test, base = m["test"], m["baseline"]["test"]
        metrics = {
            "test_f1_macro": test["f1_macro"], "test_accuracy": test.get("accuracy", 0),
            "baseline_f1_macro": base.get("f1_macro", 0), "baseline_accuracy": base.get("accuracy", 0),
            "confidence_threshold": m.get("confidence_threshold", 0.5),
            "test_coverage_at_threshold": m.get("test_coverage_at_threshold", 1.0),
        }
        if m.get("rule_agreement", -1) >= 0:
            metrics["rule_agreement"] = m["rule_agreement"]
        for c in test.get("per_class", []):
            lab = str(c["label"]).replace(".", "_")
            metrics[f"test_precision_{lab}"] = c["precision"]
            metrics[f"test_recall_{lab}"] = c["recall"]
            metrics[f"test_f1_{lab}"] = c["f1"]
        for algo, ev in m.get("validation", {}).items():
            metrics[f"valid_f1_macro_{algo}"] = ev["f1_macro"]
            metrics[f"valid_accuracy_{algo}"] = ev.get("accuracy", 0)

            for c in ev.get("per_class", []):
                lab = str(c["label"]).replace(".", "_")
                metrics[f"valid_precision_{algo}_{lab}"] = c["precision"]
                metrics[f"valid_recall_{algo}_{lab}"] = c["recall"]
                metrics[f"valid_f1_{algo}_{lab}"] = c["f1"]

        extra_file = run_dir / "training_metrics.json"

        if extra_file.is_file():
            extra = json.loads(extra_file.read_text(encoding="utf-8"))
            for algo, values in extra.items():
                for key, value in values.items():
                    metrics[f"{key}_{algo}"] = float(value)
            mlflow.log_dict(extra, "training_metrics.json")
        mlflow.log_metrics(metrics)
        mlflow.log_dict(m, "metrics.json")
        mlflow.log_dict({"confusion": test.get("confusion", [])}, "confusion_matrix.json")
        mlflow.log_artifacts(str(run_dir / "model"), artifact_path="spark_model")
        return run.info.run_id


def register(client: MlflowClient, name: str, run_id: str) -> str:
    try:
        client.create_registered_model(name, description="ITicket AI — modèle Spark MLlib")
    except MlflowException:
        pass  # existe déjà
    mv = client.create_model_version(name=name, source=f"runs:/{run_id}/spark_model", run_id=run_id)
    return str(mv.version)


def current_champion(client: MlflowClient, name: str):
    try:
        mv = client.get_model_version_by_alias(name, "champion")
    except MlflowException:
        return None, None
    run = client.get_run(mv.run_id)
    return mv, run.data.metrics


def publish_champion(m: dict, run_dir: Path, version: str) -> Path:
    """Copie atomique du modèle promu vers <lake>/models/<nom>/champion (lu par Spark)."""
    target = Path(LAKE) / "models" / m["model_name"] / "champion"
    tmp = target.with_name("champion.tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    shutil.copytree(run_dir / "model", tmp / "model")
    labels = m.get("labels", [])
    pos = labels.index(m["positive_label"]) if m.get("positive_label") in labels else -1
    props = {
        "version": version, "run_id": m["run_id"], "algorithm": m["algorithm"],
        "confidence_threshold": m.get("confidence_threshold", 0.5),
        "rule_determined": str(m.get("rule_determined", False)).lower(),
        "positive_index": pos, "labels": ",".join(labels),
    }
    old = target.with_name("champion.old")
    shutil.rmtree(old, ignore_errors=True)
    if target.exists():
        target.rename(old)
    tmp.rename(target)
    # Écrit EN DERNIER : le streaming recharge le modèle quand ce fichier change
    (target / "champion.properties").write_text("\n".join(f"{k}={v}" for k, v in props.items()) + "\n")
    shutil.rmtree(old, ignore_errors=True)
    return target


def decide(m: dict, champ_metrics: dict | None) -> tuple[bool, str]:
    f1, base = m["test"]["f1_macro"], m["baseline"]["test"].get("f1_macro", 0)
    crit = CRITICAL.get(m["target"])
    threshold = float(m.get("confidence_threshold", 0.5))
    coverage = float(m.get("test_coverage_at_threshold", 1.0))

    if not 0.0 <= threshold <= 1.0:
        return False, "Aucun seuil de confiance acceptable : validation humaine requise"

    if not 0.50 <= coverage <= 1.0:
        return False, f"Couverture insuffisante : {coverage:.2%}"

    if f1 <= base:
        return False, f"F1 macro {f1:.4f} <= baseline {base:.4f} : la règle/baseline reste appliquée"
    if champ_metrics:
        cf1 = champ_metrics.get("test_f1_macro", 0)
        if f1 < cf1 - MAX_F1_REGRESSION:
            return False, f"régression F1 macro vs champion ({f1:.4f} < {cf1:.4f})"
        if crit:
            key = f"test_recall_{crit.replace('.', '_')}"
            cr, nr = champ_metrics.get(key, 0), per_class(m["test"], crit, "recall")
            if nr < cr - MAX_RECALL_REGRESSION:
                return False, f"régression du rappel {crit} ({nr:.3f} < {cr:.3f})"
    return True, f"F1 macro {f1:.4f} > baseline {base:.4f}" + (" et pas de régression vs champion" if champ_metrics else "")


def rollback(client: MlflowClient, name: str, version: str) -> None:
    mv = client.get_model_version(name, version)
    run = client.get_run(mv.run_id)
    run_dir = Path(run.data.tags["run_dir"])
    m = json.loads((run_dir / "metrics.json").read_text(encoding="utf-8"))
    allowed, reason = decide(m, None)

    if not allowed:
        raise ValueError(f"Rollback refuse : {reason}")

    client.set_registered_model_alias(name, "champion", version)
    publish_champion(m, run_dir, version)
    print(json.dumps({"model": name, "champion": version, "action": "rollback"}))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-dir")
    ap.add_argument("--rollback", action="store_true")
    ap.add_argument("--model")
    ap.add_argument("--version")
    a = ap.parse_args()
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", f"file:{LAKE}/mlruns"))
    client = MlflowClient()

    if a.rollback:
        rollback(client, a.model, a.version)
        return
    run_dir = Path(a.run_dir)
    m = json.loads((run_dir / "metrics.json").read_text(encoding="utf-8"))
    run_id = log_run(m, run_dir)
    version = register(client, m["model_name"], run_id)
    _, champ = current_champion(client, m["model_name"])
    promote, reason = decide(m, champ)
    client.set_model_version_tag(m["model_name"], version, "decision", reason[:250])
    if promote:
        client.set_registered_model_alias(m["model_name"], "champion", version)
        publish_champion(m, run_dir, version)
    out = {"model": m["model_name"], "version": version, "mlflow_run_id": run_id,
           "promoted": promote, "reason": reason}
    print(json.dumps(out, ensure_ascii=False))
    sys.stdout.flush()


if __name__ == "__main__":
    main()
