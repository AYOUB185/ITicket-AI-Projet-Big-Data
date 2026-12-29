"""Tableau de bord métier (équivalent Superset proposé) : KPI Gold + indicateurs opérationnels en direct."""
import pandas as pd
import plotly.express as px
import streamlit as st

from core import auth, db
from core.tickets import CATEGORIES

auth.require("technicien", "admin")
st.title("📊 Tableau de bord du support")

# ------------------------------------------------------------------ En direct (PostgreSQL opérationnel)
live = db.one("""SELECT count(*) FILTER (WHERE status NOT IN ('RESOLU','FERME')) AS ouverts,
                        count(*) FILTER (WHERE status NOT IN ('RESOLU','FERME') AND priority_effective='P1') AS p1_ouverts,
                        count(*) FILTER (WHERE created_at >= date_trunc('day', now())) AS crees_jour,
                        count(*) FILTER (WHERE resolved_at >= date_trunc('day', now())) AS resolus_jour,
                        count(*) FILTER (WHERE priority_validated IS NOT NULL) AS valides
                 FROM v_ticket_queue WHERE NOT is_simulated""")
st.caption("En direct — tickets de l'application")
c = st.columns(5)
for col, (k, lab) in zip(c, [("ouverts", "Backlog"), ("p1_ouverts", "P1 ouverts"), ("crees_jour", "Créés aujourd'hui"),
                             ("resolus_jour", "Résolus aujourd'hui"), ("valides", "Classifications validées")]):
    col.metric(lab, live[k] if live else 0)

if not db.table_exists("gold.kpi_daily"):
    st.warning("Les agrégats Gold ne sont pas encore publiés : exécutez le DAG Airflow `iticket_batch_pipeline`.")
    st.stop()

refresh = db.one("SELECT gold_refreshed_at, nb_tickets FROM gold.refresh_status") if db.table_exists("gold.refresh_status") else None
if refresh:
    st.caption(f"Historique consolidé (Gold) — {refresh['nb_tickets']} tickets · actualisé le "
               f"{refresh['gold_refreshed_at']:%d/%m/%Y %H:%M} UTC")

# ------------------------------------------------------------------ Historique consolidé (Gold)
kd = db.frame("SELECT * FROM gold.kpi_daily ORDER BY date_key")
kd["date"] = pd.to_datetime(kd["date"])
active = kd[(kd["crees"] > 0) | (kd["resolus"] > 0)]
if not active.empty:
    lo, hi = active["date"].min().date(), active["date"].max().date()
    d1, d2 = st.slider("Période", min_value=lo, max_value=hi, value=(lo, hi))
    kd = kd[(kd["date"].dt.date >= d1) & (kd["date"].dt.date <= d2)]

k = st.columns(4)
created, resolved = int(kd["crees"].sum()), int(kd["resolus"].sum())
k[0].metric("Tickets créés", f"{created:,}".replace(",", " "))
k[1].metric("Tickets résolus", f"{resolved:,}".replace(",", " "))
k[2].metric("Backlog fin de période", int(kd["backlog"].iloc[-1]) if len(kd) else 0)
w = kd.dropna(subset=["temps_moyen_resolution_min"])
k[3].metric("Temps moyen de résolution",
            f"{(w['temps_moyen_resolution_min'] * w['resolus']).sum() / max(1, w['resolus'].sum()) / 60:.1f} h")

t1, t2 = st.columns(2)
weekly = kd.set_index("date")[["crees", "resolus"]].resample("W").sum().reset_index()
t1.plotly_chart(px.bar(weekly, x="date", y=["crees", "resolus"], barmode="group",
                       labels={"value": "tickets", "variable": "", "date": "semaine"},
                       title="Créés vs résolus (par semaine)"), use_container_width=True)
t2.plotly_chart(px.line(kd, x="date", y="backlog", title="Backlog (tickets ouverts à la date)"),
                use_container_width=True)

cube = db.frame("SELECT * FROM gold.cube_tickets")
b1, b2 = st.columns(2)
by_prio = cube[(cube["niveau_agregation"] == 13)].dropna(subset=["priorite"])  # grouping par priorité seule
if not by_prio.empty:
    b1.plotly_chart(px.bar(by_prio.sort_values("priorite"), x="priorite", y="taux_respect_sla",
                           title="Respect SLA par priorité", range_y=[0, 1],
                           labels={"taux_respect_sla": "taux de respect", "priorite": "priorité"}),
                    use_container_width=True)
by_cat = cube[(cube["niveau_agregation"] == 11)].dropna(subset=["categorie"])   # grouping par catégorie seule
if not by_cat.empty:
    by_cat = by_cat.assign(libelle=by_cat["categorie"].map(lambda c: CATEGORIES.get(c, c)))
    b2.plotly_chart(px.pie(by_cat, names="libelle", values="nb_tickets", title="Répartition par catégorie"),
                    use_container_width=True)

with st.expander("🔎 Explorer le cube (CUBE période × catégorie × priorité × équipe)"):
    st.caption("niveau_agregation = GROUPING_ID : 0 = détail complet, 15 = total général.")
    lvl = st.selectbox("Niveau d'agrégation", sorted(cube["niveau_agregation"].unique()))
    st.dataframe(cube[cube["niveau_agregation"] == lvl].drop(columns=["niveau_agregation"]),
                 hide_index=True, use_container_width=True)

if db.table_exists("gold.kpi_technicien"):
    st.subheader("Charge par technicien (identifiants pseudonymisés)")
    kt = db.frame("SELECT * FROM gold.kpi_technicien ORDER BY tickets_ouverts DESC LIMIT 30")
    st.dataframe(kt, hide_index=True, use_container_width=True)
