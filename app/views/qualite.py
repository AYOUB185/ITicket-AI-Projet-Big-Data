"""Qualité des données (rapport avant/après, GX) et qualité ML (corrections / prédictions revues)."""
import pandas as pd
import plotly.express as px
import streamlit as st

from core import auth, db

auth.require("admin")
st.title("🧪 Qualité des données et des modèles")

st.subheader("Rapport qualité avant / après (valeurs mesurées)")
if not db.table_exists("gold.quality_report"):
    st.info("Aucun rapport publié : exécutez le DAG `iticket_batch_pipeline`.")
else:
    q = db.frame("SELECT * FROM gold.quality_report")
    batch = st.selectbox("Lot", sorted(q["batch_id"].unique(), reverse=True))
    qb = q[q["batch_id"] == batch]
    glob = qb[qb["column"] == "*"].pivot_table(index="metric", columns="stage", values="value", aggfunc="first")
    st.dataframe(glob, use_container_width=True)
    nulls = qb[(qb["metric"] == "null_rate")].pivot_table(index="column", columns="stage", values="value", aggfunc="first")
    if not nulls.empty:
        nulls = nulls.sort_values(nulls.columns[0], ascending=False).head(20).reset_index()
        st.plotly_chart(px.bar(nulls.melt(id_vars="column", var_name="étape", value_name="taux"),
                               x="column", y="taux", color="étape", barmode="group",
                               title="Taux de valeurs nulles / inconnues par colonne (top 20)"),
                        use_container_width=True)
    anomalies = qb[qb["metric"] == "anomaly_count"][["detail", "value"]].rename(columns={"detail": "anomalie", "value": "lignes"})
    if not anomalies.empty:
        st.markdown("**Anomalies isolées (non supprimées)**")
        st.dataframe(anomalies, hide_index=True)
    st.caption("Le détail des attentes est consultable dans les Data Docs Great Expectations "
               "(volume lakehouse : quality/gx_project/gx/uncommitted/data_docs/local_site/index.html).")

st.subheader("Qualité ML en production")
if db.table_exists("gold.kpi_ml"):
    st.dataframe(db.frame("SELECT * FROM gold.kpi_ml"), hide_index=True, use_container_width=True)
live = db.frame("""SELECT q.priority_model AS modele, q.priority_model_version AS version, count(*) AS revues,
                          sum(CASE WHEN q.priority_validated <> q.predicted_priority THEN 1 ELSE 0 END) AS corrections
                   FROM v_ticket_queue q WHERE q.priority_validated IS NOT NULL AND q.predicted_priority IS NOT NULL
                   GROUP BY 1, 2""")
if not live.empty:
    live["taux_correction"] = (live["corrections"] / live["revues"]).round(3)
    st.markdown("**En direct** — part des prédictions revues qui ont été corrigées par un technicien")
    st.dataframe(live, hide_index=True)
else:
    st.caption("Aucune prédiction revue pour l'instant.")

st.subheader("Quarantaine")
st.markdown("Les lignes rejetées par Great Expectations sont conservées dans `quarantine/rejected` "
            "(motif, lot, run GX). Correction et rejeu contrôlé : `python -m quality.replay_quarantine --help`.")
