"""File technicien : tri par priorité effective, validation/correction des prédictions, affectation, statuts."""
import pandas as pd
import streamlit as st

from core import auth, db
from core.tickets import (CATEGORIES, PRIORITIES, STATUS_LABELS, TRANSITIONS, assign, change_status, history,
                          log_event, validate)

user = auth.require("technicien", "admin")
st.title("🛠️ File de traitement")

# Incidents critiques : lus directement dans PostgreSQL => visibles même si le pipeline est indisponible
critical = db.query("""SELECT id, title, created_at, age_minutes FROM v_ticket_queue
                       WHERE status NOT IN ('RESOLU','FERME') AND (declared_critical OR priority_effective = 'P1')
                       AND assigned_to IS NULL ORDER BY created_at""")
if critical:
    st.error(f"🚨 {len(critical)} incident(s) critique(s) non affecté(s) : " +
             ", ".join(f"#{c['id']} {c['title']} ({int(c['age_minutes'])} min)" for c in critical))

c1, c2, c3, c4 = st.columns(4)
f_status = c1.multiselect("Statut", list(STATUS_LABELS), default=[s for s in STATUS_LABELS if s not in ("FERME",)],
                          format_func=STATUS_LABELS.get)
f_prio = c2.multiselect("Priorité", list(PRIORITIES), default=list(PRIORITIES))
f_mine = c3.toggle("Mes tickets uniquement")
f_lowconf = c4.toggle("Faible confiance uniquement")

where, params = ["status = ANY(%s)", "priority_effective = ANY(%s)", "NOT is_simulated"], [f_status, f_prio]
if f_mine:
    where.append("assigned_to = %s"); params.append(user["id"])
if f_lowconf:
    where.append("(priority_low_confidence OR sla_low_confidence OR category_low_confidence)")
rows = db.query(f"""SELECT * FROM v_ticket_queue WHERE {' AND '.join(where)}
                    ORDER BY declared_critical DESC, priority_effective, created_at LIMIT 500""", tuple(params))

if not rows:
    st.info("Aucun ticket pour ces filtres.")
    st.stop()

df = pd.DataFrame(rows)
view = pd.DataFrame({
    "#": df["id"], "Titre": df["title"], "Statut": df["status"].map(STATUS_LABELS),
    "Priorité": df["priority_effective"], "Origine": df["priority_origin"],
    "Confiance": pd.to_numeric(df["priority_confidence"], errors="coerce").round(2),
    "Risque SLA": pd.to_numeric(df["predicted_sla_risk"], errors="coerce").round(2),
    "⚠️": (df["priority_low_confidence"].fillna(False) | df["sla_low_confidence"].fillna(False)
           | df["category_low_confidence"].fillna(False)).map(lambda x: "⚠️" if x else ""),
    "Catégorie": df["category_effective"].map(lambda c: CATEGORIES.get(c, c) if c else "—"),
    "Technicien": df["assignee_name"], "Âge (min)": df["age_minutes"].astype(int),
})
st.dataframe(view, hide_index=True, use_container_width=True, height=320)

tid = st.selectbox("Ouvrir le ticket", df["id"].tolist(), format_func=lambda i: f"#{i} — {df.set_index('id').loc[i, 'title']}")
t = df.set_index("id").loc[tid]

left, right = st.columns([3, 2])
with left:
    st.subheader(f"#{tid} — {t['title']}")
    st.write(t["description"])
    st.caption(f"Client : {t['client_name']} · créé le {t['created_at']:%d/%m/%Y %H:%M} · impact {t['impact']} · "
               f"urgence {t['urgency']} · règle {t['rule_priority']}" + (" · 🚨 déclaré critique" if t["declared_critical"] else ""))
    if pd.notna(t["predicted_priority"]):
        conf = t["priority_confidence"]
        st.info(f"🤖 Proposition : **{t['predicted_priority']}** · modèle `{t['priority_model']}` "
                f"v`{t['priority_model_version']}` · confiance {conf:.2f}"
                + (" · ⚠️ **faible confiance : vérification recommandée**" if t["priority_low_confidence"] else ""))
    else:
        st.warning("Pas encore de prédiction (pipeline en cours ou indisponible) : la règle impact × urgence s'applique.")
    if pd.notna(t["predicted_category"]):
        st.info(f"🏷️ Catégorie proposée : **{CATEGORIES.get(t['predicted_category'], t['predicted_category'])}** "
                f"(mots-clés, confiance {t['category_confidence']:.2f})"
                + (" · ⚠️ faible confiance" if t["category_low_confidence"] else "")
                + (f" · déclarée par le client : {CATEGORIES.get(t['declared_category'], t['declared_category'])}"
                   if t["declared_category"] and t["declared_category"] != t["predicted_category"] else ""))
    if pd.notna(t["predicted_sla_risk"]):
        st.progress(float(t["predicted_sla_risk"]), text=f"Risque de dépassement SLA : {t['predicted_sla_risk']:.0%}")

    st.markdown("**Historique des interventions**")
    st.dataframe(history(int(tid)), hide_index=True, use_container_width=True)

with right:
    with st.form("validate"):
        st.markdown("**Valider / corriger la classification**")
        cats = list(CATEGORIES)
        proposed = t["category_validated"] or t["declared_category"] or t["predicted_category"]
        cat_default = proposed if proposed in cats else "AUTRE"
        cat = st.selectbox("Catégorie", cats, index=cats.index(cat_default), format_func=CATEGORIES.get)
        prios = list(PRIORITIES)
        prio = st.selectbox("Priorité", prios, index=prios.index(t["priority_effective"]), format_func=PRIORITIES.get)
        com = st.text_input("Commentaire (facultatif)")
        if st.form_submit_button("Enregistrer", type="primary"):
            validate(int(tid), user["id"], cat, prio, com or None)
            st.success("Classification enregistrée (prioritaire sur les prédictions).")
            st.rerun()

    techs = db.query("SELECT id, full_name, team FROM app_users WHERE role IN ('technicien','admin') "
                     "AND active AND erased_at IS NULL ORDER BY full_name")
    with st.form("assign"):
        st.markdown("**Affectation**")
        ids = [x["id"] for x in techs]
        default = ids.index(user["id"]) if user["id"] in ids else 0
        who = st.selectbox("Technicien", ids, index=default,
                           format_func=lambda i: next(x["full_name"] for x in techs if x["id"] == i))
        team = st.text_input("Équipe", value=t["assignment_group"] or (user.get("team") or ""))
        if st.form_submit_button("Affecter"):
            assign(int(tid), user["id"], who, team or None)
            st.rerun()

    with st.form("status"):
        st.markdown("**Statut**")
        nexts = TRANSITIONS.get(t["status"], [])
        if not nexts:
            st.caption("Aucune transition possible.")
        new = st.selectbox("Nouveau statut", nexts, format_func=STATUS_LABELS.get) if nexts else None
        note = st.text_area("Note (obligatoire pour résoudre)")
        if st.form_submit_button("Mettre à jour", disabled=not nexts):
            err = change_status(int(tid), user["id"], new, note or None)
            if err:
                st.error(err)
            else:
                st.rerun()

    with st.form("comment", clear_on_submit=True):
        c = st.text_input("Ajouter un commentaire")
        if st.form_submit_button("Commenter") and c.strip():
            log_event(int(tid), user["id"], "COMMENTAIRE", comment=c.strip())
            st.rerun()
