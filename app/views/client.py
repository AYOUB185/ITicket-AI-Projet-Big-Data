"""Espace client : créer un ticket, suivre SES propres tickets."""
import streamlit as st

from core import auth, db
from core.tickets import CATEGORIES, LEVELS, STATUS_LABELS, change_status, create_ticket, history

user = auth.require("client")
st.title("🎫 Mes tickets")

with st.expander("➕ Nouveau ticket", expanded=False):
    with st.form("new_ticket", clear_on_submit=True):
        title = st.text_input("Titre", max_chars=200)
        desc = st.text_area("Décrivez le problème",
                            help="N'indiquez jamais de mot de passe ni d'information confidentielle.")
        cat = st.selectbox("Catégorie (si vous la connaissez)", [None] + list(CATEGORIES),
                           format_func=lambda c: "Je ne sais pas" if c is None else CATEGORIES[c])
        c1, c2 = st.columns(2)
        impact = c1.selectbox("Impact (combien de personnes / services touchés ?)", list(LEVELS), index=1,
                              format_func=LEVELS.get)
        urgency = c2.selectbox("Urgence (combien de temps pouvez-vous attendre ?)", list(LEVELS), index=1,
                               format_func=LEVELS.get)
        critical = st.checkbox("🚨 Service essentiel bloqué (incident critique)")
        if st.form_submit_button("Envoyer", type="primary"):
            if len(title.strip()) < 3 or len(desc.strip()) < 5:
                st.error("Titre et description sont obligatoires.")
            else:
                tid = create_ticket(user["id"], title, desc, cat, impact, urgency, critical)
                st.success(f"Ticket #{tid} créé. Il est visible immédiatement par le support.")

rows = db.query("""SELECT id, title, status, priority_effective, priority_origin, category_effective,
                          assignee_name, created_at, resolved_at, resolution_note
                   FROM v_ticket_queue WHERE client_id = %s ORDER BY created_at DESC""", (user["id"],))
if not rows:
    st.info("Vous n'avez encore aucun ticket.")
for r in rows:
    label = f"#{r['id']} — {r['title']} · {STATUS_LABELS.get(r['status'], r['status'])} · {r['priority_effective']}"
    with st.expander(label):
        c1, c2, c3 = st.columns(3)
        c1.metric("Statut", STATUS_LABELS.get(r["status"], r["status"]))
        c2.metric("Priorité", r["priority_effective"] or "—",
                  help="Validée par un technicien" if r["priority_origin"] == "VALIDEE" else "Proposée, à valider")
        c3.metric("Technicien", r["assignee_name"] or "Non affecté")
        if r["resolution_note"]:
            st.success(f"Résolution : {r['resolution_note']}")
        if r["status"] == "RESOLU":
            b1, b2 = st.columns(2)
            if b1.button("✅ Confirmer et fermer", key=f"close{r['id']}"):
                err = change_status(r["id"], user["id"], "FERME")
                if err:
                    st.error(err)
                else:
                    st.rerun()
            if b2.button("↩️ Le problème persiste (réouvrir)", key=f"reopen{r['id']}"):
                err = change_status(r["id"], user["id"], "REOUVERT", "Réouverture par le client")
                if err:
                    st.error(err)
                else:
                    st.rerun()
        st.caption("Historique")
        st.dataframe([{k: h[k] for k in ("created_at", "event_type", "new_value", "acteur")} for h in history(r["id"])],
                     hide_index=True, use_container_width=True)
