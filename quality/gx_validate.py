"""
Great Expectations — contrôle des candidats Silver AVANT admission (cahier des charges §04).

Flux :  silver/_candidates (Scala)  --GX-->  silver/_admitted_stage  (lignes conformes)
                                      \-->  quarantine/rejected      (rejets : motif, source, lot)
        + quality/gx_runs (un résumé par lot) + Data Docs + métriques Prometheus (Pushgateway).

Usage :
    python -m quality.gx_validate --mode batch  --batch-id kaggle-1a2b3c4d5e6f
    python -m quality.gx_validate --mode stream --poll-seconds 10      # service continu (micro-lots CDC)
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

os.environ.setdefault("GX_ANALYTICS_ENABLED", "False")

import great_expectations as gx  # noqa: E402
import great_expectations.expectations as gxe  # noqa: E402
import pandas as pd  # noqa: E402
import pyarrow as pa  # noqa: E402

from quality import lake_io  # noqa: E402

log = logging.getLogger("gx")
ROW_ID = "_gx_row"
THRESHOLDS = json.loads((Path(__file__).parent / "expectations" / "thresholds.json").read_text(encoding="utf-8"))

ALLOWED_PRIORITY = ["P1", "P2", "P3", "P4"]
ALLOWED_STATUS = ["CREE", "EN_ATTENTE_CLASSIFICATION", "CLASSIFIE", "AFFECTE", "EN_COURS",
                  "RESOLU", "FERME", "REOUVERT"]
ALLOWED_SOURCE = ["KAGGLE", "STREAMLIT"]


def build_expectations(columns: list[str]) -> tuple[list, list]:
    """Retourne (attentes BLOQUANTES ligne à ligne, attentes de NIVEAU LOT non bloquantes)."""
    blocking = [
        # Identifiants obligatoires et unicité de la clé événement
        gxe.ExpectColumnValuesToNotBeNull(column="incident_id", meta={"motif": "ID_INCIDENT_MANQUANT"}),
        gxe.ExpectColumnValuesToNotBeNull(column="event_key", meta={"motif": "CLE_EVENEMENT_MANQUANTE"}),
        gxe.ExpectColumnValuesToBeUnique(column="event_key", meta={"motif": "CLE_EVENEMENT_DUPLIQUEE"}),
        gxe.ExpectColumnValuesToNotBeNull(column="event_ts", meta={"motif": "HORODATAGE_INVALIDE"}),
        # Domaines autorisés
        gxe.ExpectColumnValuesToBeInSet(column="source", value_set=ALLOWED_SOURCE, meta={"motif": "SOURCE_INCONNUE"}),
        gxe.ExpectColumnValuesToBeInSet(column="priority", value_set=ALLOWED_PRIORITY, meta={"motif": "PRIORITE_HORS_DOMAINE"}),
        gxe.ExpectColumnValuesToNotBeNull(column="priority", meta={"motif": "PRIORITE_MANQUANTE"}),
        gxe.ExpectColumnValuesToBeInSet(column="status", value_set=ALLOWED_STATUS, meta={"motif": "STATUT_HORS_DOMAINE"}),
        gxe.ExpectColumnValuesToNotBeNull(column="status", meta={"motif": "STATUT_INCONNU"}),
        gxe.ExpectColumnValuesToBeBetween(column="impact", min_value=1, max_value=3, meta={"motif": "IMPACT_HORS_DOMAINE"}),
        gxe.ExpectColumnValuesToBeBetween(column="urgency", min_value=1, max_value=3, meta={"motif": "URGENCE_HORS_DOMAINE"}),
        # Cohérence temporelle
        gxe.ExpectColumnPairValuesAToBeGreaterThanB(column_A="resolved_at", column_B="opened_at", or_equal=True,
                                                    ignore_row_if="either_value_is_missing",
                                                    meta={"motif": "RESOLUTION_AVANT_OUVERTURE"}),
        gxe.ExpectColumnPairValuesAToBeGreaterThanB(column_A="closed_at", column_B="opened_at", or_equal=True,
                                                    ignore_row_if="either_value_is_missing",
                                                    meta={"motif": "CLOTURE_AVANT_OUVERTURE"}),
    ]
    batch_level = [
        # Contrôle de schéma (contrat Scala -> Python)
        gxe.ExpectTableColumnsToMatchSet(column_set=columns + [ROW_ID], exact_match=True, meta={"motif": "SCHEMA"}),
    ]
    for c, mostly in THRESHOLDS["completeness_mostly"].items():
        batch_level.append(gxe.ExpectColumnValuesToNotBeNull(column=c, mostly=mostly,
                                                              meta={"motif": f"COMPLETUDE_{c.upper()}"}))
    return blocking, batch_level


class Validator:
    def __init__(self) -> None:
        Path(lake_io.GX_PROJECT).mkdir(parents=True, exist_ok=True)
        self.ctx = gx.get_context(mode="file", project_root_dir=lake_io.GX_PROJECT)
        ds = self.ctx.data_sources.add_or_update_pandas(name="iticket_candidates")
        asset = ds.get_asset("silver_candidates") if "silver_candidates" in [a.name for a in ds.assets] \
            else ds.add_dataframe_asset(name="silver_candidates")
        try:
            self.batch_def = asset.get_batch_definition("lot")
        except (KeyError, ValueError, LookupError):
            self.batch_def = asset.add_batch_definition_whole_dataframe("lot")

    def _checkpoint(self, columns: list[str]) -> gx.Checkpoint:
        blocking, batch_level = build_expectations(columns)
        suite = self.ctx.suites.add_or_update(gx.ExpectationSuite(
            name="silver_candidates_suite", expectations=blocking + batch_level,
            meta={"description": "Admission Silver ITicket AI (cahier des charges V2 §04)"}))
        vd = self.ctx.validation_definitions.add_or_update(
            gx.ValidationDefinition(name="silver_candidates_vd", data=self.batch_def, suite=suite))
        return self.ctx.checkpoints.add_or_update(gx.Checkpoint(
            name="silver_admission", validation_definitions=[vd],
            actions=[gx.checkpoint.UpdateDataDocsAction(name="data_docs")],
            result_format={"result_format": "COMPLETE", "unexpected_index_column_names": [ROW_ID],
                           "partial_unexpected_count": 20}))

    def validate_batch(self, batch_id: str) -> dict:
        t0 = time.time()
        table = lake_io.read(lake_io.CANDIDATES, batch_id=batch_id)
        run_id = f"gx-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
        if table.num_rows == 0:
            summary = self._summary(batch_id, run_id, 0, 0, [], [], True, t0, source=None)
            lake_io.append(self._summary_table(summary), lake_io.GX_RUNS)
            return summary

        df: pd.DataFrame = table.to_pandas()
        df[ROW_ID] = range(len(df))
        columns = [c for c in table.column_names]
        cp = self._checkpoint(columns)
        result = cp.run(batch_parameters={"dataframe": df})

        reasons: dict[int, list[str]] = {}
        failed, batch_failed = [], []
        schema_broken = False
        for vr in result.run_results.values():
            for r in vr.results:
                cfg = r.expectation_config
                motif = (cfg.meta or {}).get("motif", cfg.type)
                if r.success:
                    continue
                failed.append(motif)
                mostly = cfg.kwargs.get("mostly")
                if motif == "SCHEMA":
                    schema_broken = True
                elif mostly is not None and mostly < 1:
                    batch_failed.append(motif)             # complétude : alerte de lot, pas de rejet ligne
                else:
                    for idx in r.result.get("unexpected_index_list") or []:
                        row = idx[ROW_ID] if isinstance(idx, dict) else idx
                        reasons.setdefault(int(row), []).append(motif)

        if schema_broken:                                     # contrat rompu : tout le lot en quarantaine
            reasons = {i: ["SCHEMA"] for i in range(len(df))}

        rejected_idx = sorted(reasons)
        accepted_mask = pa.array([i not in reasons for i in range(len(df))])
        admitted = table.filter(accepted_mask)
        source = df["source"].dropna().iloc[0] if df["source"].notna().any() else None

        if rejected_idx:
            q = table.take(pa.array(rejected_idx))
            q = q.append_column("reject_reasons", pa.array([",".join(sorted(set(reasons[i]))) for i in rejected_idx]))
            q = q.append_column("gx_run_id", pa.array([run_id] * len(rejected_idx)))
            q = q.append_column("quarantined_at", pa.array([datetime.now(timezone.utc)] * len(rejected_idx),
                                                            type=pa.timestamp("us", tz="UTC")))
            q = q.append_column("replayed", pa.array([False] * len(rejected_idx)))
            lake_io.append_batch_once(q, lake_io.QUARANTINE, batch_id, keys=('event_key', 'reject_reasons'))

        stage_schema = lake_io.schema(lake_io.ADMITTED_STAGE) if lake_io.exists(lake_io.ADMITTED_STAGE) else admitted.schema
        lake_io.append_batch_once(lake_io.cast_like(admitted, stage_schema), lake_io.ADMITTED_STAGE, batch_id)

        summary = self._summary(batch_id, run_id, len(df), len(rejected_idx), failed, batch_failed,
                                result.success, t0, source)
        lake_io.append(self._summary_table(summary), lake_io.GX_RUNS)   # écrit EN DERNIER (reprise)
        push_metrics(summary)
        log.info("lot=%s évalués=%s admis=%s rejetés=%s conformité=%.4f échecs=%s", batch_id, len(df),
                 admitted.num_rows, len(rejected_idx), summary["conformity_rate"], sorted(set(failed)))
        return summary

    @staticmethod
    def _summary(batch_id, run_id, n, rej, failed, batch_failed, success, t0, source) -> dict:
        return {
            "batch_id": batch_id, "run_id": run_id, "run_ts": datetime.now(timezone.utc),
            "source": source, "evaluated_rows": n, "admitted_rows": n - rej, "rejected_rows": rej,
            "conformity_rate": 1.0 if n == 0 else (n - rej) / n,
            "expectations_failed": len(set(failed)), "failed_expectations": ",".join(sorted(set(failed))),
            "batch_level_alerts": ",".join(sorted(set(batch_failed))), "success": bool(success),
            "duration_s": round(time.time() - t0, 3),
        }

    @staticmethod
    def _summary_table(s: dict) -> pa.Table:
        schema = pa.schema([
            ("batch_id", pa.string()), ("run_id", pa.string()), ("run_ts", pa.timestamp("us", tz="UTC")),
            ("source", pa.string()), ("evaluated_rows", pa.int64()), ("admitted_rows", pa.int64()),
            ("rejected_rows", pa.int64()), ("conformity_rate", pa.float64()),
            ("expectations_failed", pa.int64()), ("failed_expectations", pa.string()),
            ("batch_level_alerts", pa.string()), ("success", pa.bool_()), ("duration_s", pa.float64())])
        return pa.Table.from_pylist([s], schema=schema)


def push_metrics(s: dict) -> None:
    url = os.environ.get("PUSHGATEWAY_URL")
    if not url:
        return
    try:
        from prometheus_client import CollectorRegistry, Gauge, push_to_gateway
        reg = CollectorRegistry()
        src = (s.get("source") or "unknown").lower()
        for name, val, doc in [("gx_rows_evaluated", s["evaluated_rows"], "Lignes évaluées"),
                               ("gx_rows_rejected", s["rejected_rows"], "Lignes rejetées"),
                               ("gx_conformity_rate", s["conformity_rate"], "Taux de conformité"),
                               ("gx_duration_seconds", s["duration_s"], "Durée de validation"),
                               ("gx_last_run_timestamp", time.time(), "Dernière validation")]:
            Gauge(name, doc, ["source"], registry=reg).labels(src).set(val)
        push_to_gateway(url, job=f"gx_{src}", registry=reg)
    except Exception as e:  # la supervision ne doit pas bloquer la qualité
        log.warning("Pushgateway indisponible : %s", e)


def pending_batches() -> list[str]:
    done = set(lake_io.distinct_batches(lake_io.GX_RUNS))
    return [b for b in lake_io.distinct_batches(lake_io.CANDIDATES) if b not in done and b != "bootstrap"]


def main() -> None:
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")
    log.setLevel(logging.INFO)
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["batch", "stream"], default="batch")
    ap.add_argument("--batch-id")
    ap.add_argument("--poll-seconds", type=int, default=10)
    ap.add_argument("--fail-on-reject-rate", type=float, default=None,
                    help="Échoue (code 2) si le taux de rejet dépasse ce seuil (utilisé par Airflow)")
    a = ap.parse_args()
    v = Validator()

    if a.mode == "batch":
        if not a.batch_id:
            ap.error("--batch-id est obligatoire en mode batch")
        s = v.validate_batch(a.batch_id)
        print(json.dumps({k: (str(x) if isinstance(x, datetime) else x) for k, x in s.items()}, ensure_ascii=False))
        limit = a.fail_on_reject_rate
        if limit is not None and s["evaluated_rows"] and s["rejected_rows"] / s["evaluated_rows"] > limit:
            raise SystemExit(2)
        return

    log.info("Service GX en écoute des micro-lots CDC (toutes les %ss)", a.poll_seconds)
    while True:
        try:
            for b in pending_batches():
                if b.startswith("cdc-") or b.startswith("replay-"):
                    v.validate_batch(b)
        except Exception:  # le service continue ; l'erreur est journalisée et le lot rejoué au tour suivant
            log.exception("Erreur de validation")
        time.sleep(a.poll_seconds)


if __name__ == "__main__":
    main()
