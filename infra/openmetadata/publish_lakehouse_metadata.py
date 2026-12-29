#!/usr/bin/env python3
"""
Publie via l'API OpenMetadata ce que les connecteurs ne découvrent pas automatiquement :
  - les tables Delta du Lakehouse (Bronze / Silver / Gold / quarantaine) avec schéma lu dans le _delta_log,
    description, propriétaire et étiquettes PII ;
  - le lineage de bout en bout : PostgreSQL -> Kafka/Bronze -> Silver -> Gold (+ Kaggle -> Bronze).

Variables : OM_HOST (http://openmetadata:8585/api), OM_JWT_TOKEN, ITICKET_LAKE (/lakehouse).
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import requests

OM = os.environ.get("OM_HOST", "http://localhost:8585/api").rstrip("/")
LAKE = os.environ.get("ITICKET_LAKE", "/lakehouse")
HEADERS = {"Authorization": f"Bearer {os.environ.get('OM_JWT_TOKEN', '')}", "Content-Type": "application/json"}
SERVICE, DATABASE = "iticket-lakehouse", "lakehouse"
PG_SERVICE = "iticket-postgres"

TABLES = {
    # schéma: {table: (chemin relatif, description)}
    "bronze": {
        "kaggle_events": ("bronze/kaggle_events", "Journal d'événements Kaggle BRUT (toutes colonnes texte), lot, empreinte SHA-256. Accès restreint."),
        "cdc_events": ("bronze/cdc_events", "Enveloppes Debezium BRUTES (topic, partition, offset, horodatage). Accès restreint."),
    },
    "silver": {
        "_candidates": ("silver/_candidates", "Candidats nettoyés/typés par Scala, en attente du contrôle Great Expectations."),
        "_admitted_stage": ("silver/_admitted_stage", "Lignes conformes GX en attente d'admission (MERGE)."),
        "ticket_events": ("silver/ticket_events", "Historique complet des événements validés (clé event_key, insertion idempotente)."),
        "tickets_current": ("silver/tickets_current", "État courant par clé métier (source, incident_id), MERGE ordonné par version."),
        "interventions": ("silver/interventions", "Historique des interventions (ticket_events PostgreSQL via CDC)."),
    },
    "quarantine": {
        "rejected": ("quarantine/rejected", "Rejets Great Expectations : motif, lot, run GX ; correction et rejeu contrôlé."),
    },
    "gold": {
        "fact_tickets": ("gold/fact_tickets", "FAIT : une ligne par ticket CONSOLIDÉ (batch + streaming réconciliés)."),
        "dim_date": ("gold/dim_date", "Dimension date (jour, mois, trimestre, année)."),
        "dim_categorie": ("gold/dim_categorie", "Dimension catégorie (taxonomie ITicket, catégorie et sous-catégorie historiques)."),
        "dim_priorite": ("gold/dim_priorite", "Dimension priorité P1-P4 et objectifs SLA PROPOSÉS."),
        "dim_technicien": ("gold/dim_technicien", "Dimension technicien (identifiant pseudonymisé, équipe)."),
        "dim_statut": ("gold/dim_statut", "Dimension statut du cycle de vie."),
        "cube_tickets": ("gold/cube_tickets", "Cube Spark SQL : CUBE(période, catégorie, priorité, équipe)."),
        "kpi_daily": ("gold/kpi_daily", "KPI quotidiens : volume, backlog, résolution, SLA."),
        "kpi_technicien": ("gold/kpi_technicien", "Charge et performance par technicien pseudonymisé."),
        "predictions": ("gold/predictions", "Prédictions réconciliées (modèle, version, confiance)."),
        "ml_features": ("gold/ml_features", "Variables connues à l'ouverture + cibles (entraînement MLlib)."),
        "quality_report": ("gold/quality_report", "Rapport qualité avant/après et résultats GX par lot."),
    },
}
PII_COLUMNS = {"caller_pid", "opened_by_pid", "assigned_to_pid", "resolved_by_pid", "technicien_pid", "actor_pid",
               "description_clean", "title_clean", "comment_clean", "value", "caller_id", "opened_by",
               "assigned_to", "resolved_by"}
LINEAGE = [
    (("pg", "public.tickets"), ("lake", "bronze.cdc_events"), "Debezium (WAL) -> Kafka -> Spark Structured Streaming Q1"),
    (("pg", "public.ticket_events"), ("lake", "bronze.cdc_events"), "Debezium (WAL) -> Kafka -> Spark Q1"),
    (("lake", "bronze.cdc_events"), ("lake", "silver._candidates"), "Spark Q2 : nettoyage partagé (Cleaning.scala)"),
    (("lake", "bronze.cdc_events"), ("lake", "silver.interventions"), "Spark Q2 : historique des interventions"),
    (("lake", "bronze.kaggle_events"), ("lake", "silver._candidates"), "SilverCandidatesBatch : dédoublonnage exact + nettoyage"),
    (("lake", "silver._candidates"), ("lake", "silver._admitted_stage"), "Great Expectations : lignes conformes"),
    (("lake", "silver._candidates"), ("lake", "quarantine.rejected"), "Great Expectations : rejets"),
    (("lake", "silver._admitted_stage"), ("lake", "silver.ticket_events"), "SilverAdmission : insertion idempotente"),
    (("lake", "silver._admitted_stage"), ("lake", "silver.tickets_current"), "SilverAdmission : MERGE ordonné"),
    (("lake", "silver.ticket_events"), ("lake", "gold.ml_features"), "Features : variables à l'ouverture"),
    (("lake", "silver.tickets_current"), ("lake", "gold.predictions"), "Inférence (modèle champion MLflow)"),
    (("lake", "silver.tickets_current"), ("lake", "gold.fact_tickets"), "GoldBuild : réconciliation"),
    (("lake", "silver.interventions"), ("lake", "gold.fact_tickets"), "GoldBuild : prise en charge (SLA)"),
    (("lake", "gold.predictions"), ("lake", "gold.fact_tickets"), "GoldBuild : priorité prédite"),
    (("lake", "gold.fact_tickets"), ("lake", "gold.cube_tickets"), "Spark SQL CUBE"),
    (("lake", "gold.fact_tickets"), ("lake", "gold.kpi_daily"), "KPI quotidiens"),
    (("lake", "gold.fact_tickets"), ("lake", "gold.kpi_technicien"), "KPI techniciens"),
    (("lake", "gold.cube_tickets"), ("pg", "gold.cube_tickets"), "Publication atomique PostgreSQL"),
    (("lake", "gold.kpi_daily"), ("pg", "gold.kpi_daily"), "Publication atomique PostgreSQL"),
]
TYPE_MAP = {"string": "STRING", "long": "BIGINT", "integer": "INT", "int": "INT", "double": "DOUBLE",
            "float": "FLOAT", "boolean": "BOOLEAN", "timestamp": "TIMESTAMP", "date": "DATE", "short": "SMALLINT"}


def api(method: str, path: str, body: dict | None = None) -> dict:
    r = requests.request(method, f"{OM}{path}", json=body, headers=HEADERS, timeout=30)
    if r.status_code >= 400:
        raise RuntimeError(f"{method} {path} -> {r.status_code} {r.text[:300]}")
    return r.json() if r.text else {}


def delta_columns(rel: str) -> list[dict]:
    path = Path(LAKE) / rel
    try:
        from deltalake import DeltaTable
        fields = DeltaTable(str(path)).schema().to_pyarrow()
        cols = []
        for f in fields:
            t = str(f.type)
            dt = "TIMESTAMP" if t.startswith("timestamp") else TYPE_MAP.get(t.replace("int64", "long")
                 .replace("int32", "int").replace("bool", "boolean").replace("large_string", "string"), "STRING")
            c = {"name": f.name, "dataType": dt, "dataTypeDisplay": t}
            if f.name in PII_COLUMNS:
                c["tags"] = [{"tagFQN": "PII.Sensitive", "source": "Classification", "labelType": "Manual", "state": "Confirmed"}]
            cols.append(c)
        return cols
    except Exception as e:  # noqa: BLE001
        print(f"  (schéma non lu pour {rel} : {e})", file=sys.stderr)
        return [{"name": "batch_id", "dataType": "STRING"}]


def main() -> None:
    api("PUT", "/v1/services/databaseServices", {
        "name": SERVICE, "serviceType": "CustomDatabase",
        "description": "Lakehouse Delta ITicket AI (architecture Medallion)",
        "connection": {"config": {"type": "CustomDatabase", "sourcePythonClass": "manual.publication.api"}}})
    api("PUT", "/v1/databases", {"name": DATABASE, "service": SERVICE})
    ids: dict[tuple[str, str], str] = {}
    for schema, tables in TABLES.items():
        api("PUT", "/v1/databaseSchemas", {"name": schema, "database": f"{SERVICE}.{DATABASE}"})
        for name, (rel, desc) in tables.items():
            t = api("PUT", "/v1/tables", {"name": name, "databaseSchema": f"{SERVICE}.{DATABASE}.{schema}",
                                          "description": f"{desc}\n\nChemin : `{LAKE}/{rel}` (Delta Lake)",
                                          "tableType": "Regular", "columns": delta_columns(rel)})
            ids[("lake", f"{schema}.{name}")] = t["id"]
            print("table", schema, name)
    for (fk, fn), (tk, tn), desc in LINEAGE:
        try:
            src = ids.get((fk, fn)) or api("GET", f"/v1/tables/name/{PG_SERVICE}.iticket.{fn}")["id"]
            dst = ids.get((tk, tn)) or api("GET", f"/v1/tables/name/{PG_SERVICE}.iticket.{tn}")["id"]
            api("PUT", "/v1/lineage", {"edge": {"fromEntity": {"id": src, "type": "table"},
                                                "toEntity": {"id": dst, "type": "table"},
                                                "lineageDetails": {"description": desc}}})
            print("lineage", fn, "->", tn)
        except Exception as e:  # noqa: BLE001
            print(f"lineage ignoré {fn} -> {tn} : {e}", file=sys.stderr)


if __name__ == "__main__":
    main()
