"""Administration : comptes et rôles, RGPD (export anonymisé, effacement), état des services."""
import hashlib
import io
import os
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from core import auth, db

user = auth.require("admin")
st.title("⚙️ Administration")
SECRET = os.environ.get("PSEUDO_SECRET", "dev-only-secret")


def pseudo(v) -> str | None:
    """Même pseudonymisation que Spark (SHA-256 salé, 16 caractères)."""
    return None if v is None else hashlib.sha256(f"{SECRET}:{v}".encode()).hexdigest()[:16]


tab_users, tab_rgpd, tab_services = st.tabs(["Comptes et rôles", "RGPD", "Services"])

with tab_users:
    users = db.frame("SELECT id, email, full_name, role, team, active, created_at, erased_at FROM app_users "
                     "WHERE erased_at IS NULL ORDER BY id")
    st.dataframe(users, hide_index=True, use_container_width=True)
    c1, c2 = st.columns(2)
    with c1.form("new_user", clear_on_submit=True):
        st.markdown("**Créer un compte**")
        email = st.text_input("E-mail"); name = st.text_input("Nom")
        role = st.selectbox("Rôle", auth.ROLES, index=1); team = st.text_input("Équipe")
        pw = st.text_input("Mot de passe initial", type="password")
        if st.form_submit_button("Créer"):
            err = auth.create_user(email, name, pw, role, team or None)
            if err:
                st.error(err)
            else:
                st.success("Compte créé.")
    with c2:
        st.markdown("**Modifier un compte**")
        uid = st.selectbox("Compte", users["id"].tolist() if not users.empty else [],
                           format_func=lambda i: users.set_index("id").loc[i, "email"])
        selected = users.loc[users["id"] == uid].iloc[0] if uid is not None else None
        current_role = selected["role"] if selected is not None else "client"
        with st.form("edit_user", clear_on_submit=True):
            new_role = st.selectbox("Rôle", auth.ROLES, index=auth.ROLES.index(current_role),
                                    key=f"admin_role_{uid}")
            active = st.checkbox("Actif", value=bool(selected["active"]) if selected is not None else True,
                                 key=f"admin_active_{uid}")
            new_password = st.text_input("Nouveau mot de passe (laisser vide pour conserver)", type="password")
            apply = st.form_submit_button("Appliquer")
        if apply and uid is not None:
            error = auth.validate_new_password(new_password) if new_password else None
            if error:
                st.error(error)
            elif uid == user["id"] and (new_role != "admin" or not active):
                st.error("Vous ne pouvez pas retirer votre propre rôle administrateur ni désactiver votre compte.")
            elif current_role == "admin" and (new_role != "admin" or not active):
                admins = db.one("SELECT count(*) AS n FROM app_users WHERE role='admin' AND active AND erased_at IS NULL")
                if admins and admins["n"] <= 1:
                    st.error("Impossible de désactiver ou rétrograder le dernier administrateur actif.")
                else:
                    db.execute("UPDATE app_users SET role=%s, active=%s, "
                               "password_hash=COALESCE(%s, password_hash) WHERE id=%s",
                               (new_role, active, auth.hash_password(new_password) if new_password else None, uid))
                    st.success("Compte mis à jour."); st.rerun()
            else:
                db.execute("UPDATE app_users SET role=%s, active=%s, "
                           "password_hash=COALESCE(%s, password_hash) WHERE id=%s",
                           (new_role, active, auth.hash_password(new_password) if new_password else None, uid))
                st.success("Compte mis à jour."); st.rerun()

with tab_rgpd:
    st.markdown("**Export anonymisé** — identifiants pseudonymisés, texte libre exclu, aucune donnée de contact.")
    if st.button("Générer l'export CSV"):
        df = db.frame("""SELECT id, client_id, assigned_to, declared_category, category_validated, impact, urgency,
                                rule_priority, priority_validated, status, created_at, resolved_at, closed_at, reopen_count
                         FROM tickets WHERE NOT is_simulated""")
        if not df.empty:
            for c in ("id", "client_id", "assigned_to"):
                df[c] = df[c].map(lambda v: pseudo(int(v)) if pd.notna(v) else None)
        buf = io.StringIO(); df.to_csv(buf, index=False)
        st.download_button("Télécharger", buf.getvalue(), file_name=f"iticket_export_anonymise_{datetime.now():%Y%m%d}.csv",
                           mime="text/csv")
    st.divider()
    st.markdown("**Droit à l'effacement** — anonymise le compte et le contenu libre de ses tickets dans PostgreSQL. "
                "La propagation vers Kafka, Delta et les sauvegardes suit la procédure `docs/rgpd.md` "
                "(les couches Silver/Gold ne contiennent que des identifiants pseudonymisés).")
    with st.form("erase"):
        target = st.number_input("Identifiant du compte à effacer", min_value=1, step=1)
        confirm = st.text_input("Tapez EFFACER pour confirmer")
        if st.form_submit_button("Effacer", type="primary"):
            if confirm != "EFFACER":
                st.error("Confirmation incorrecte.")
            elif int(target) == user["id"]:
                st.error("Impossible d'effacer votre propre compte.")
            else:
                with db.conn() as c, c.cursor() as cur:
                    cur.execute("""UPDATE app_users SET email = 'efface-' || id || '@invalid', full_name = 'Compte effacé',
                                   password_hash = 'x', active = FALSE, erased_at = now() WHERE id = %s""", (int(target),))
                    cur.execute("""UPDATE tickets SET title = '[contenu effacé]', description = '[contenu effacé]',
                                   resolution_note = NULL WHERE client_id = %s""", (int(target),))
                    cur.execute("""UPDATE ticket_events SET comment = NULL WHERE actor_id = %s""", (int(target),))
                st.success(f"Compte {int(target)} effacé le {datetime.now(timezone.utc):%d/%m/%Y %H:%M} UTC.")

with tab_services:
    st.markdown("**Fraîcheur des traitements**")
    fresh = db.one("SELECT max(predicted_at) AS last_pred, count(*) AS n FROM ticket_predictions")
    waiting = db.one("""SELECT count(*) AS n FROM tickets t WHERE NOT EXISTS
                        (SELECT 1 FROM ticket_predictions p WHERE p.ticket_id = t.id)
                        AND t.status NOT IN ('RESOLU','FERME') AND t.created_at < now() - interval '2 minutes'""")
    c = st.columns(3)
    c[0].metric("Dernière prédiction", f"{fresh['last_pred']:%d/%m %H:%M:%S}" if fresh and fresh["last_pred"] else "—")
    c[1].metric("Tickets en attente de prédiction (> 2 min)", waiting["n"] if waiting else 0,
                help="> 0 : vérifier Debezium, Spark Streaming et le service GX dans Grafana.")
    if db.table_exists("gold.refresh_status"):
        r = db.one("SELECT gold_refreshed_at FROM gold.refresh_status")
        c[2].metric("Dernier recalcul Gold", f"{r['gold_refreshed_at']:%d/%m %H:%M}")
    st.markdown("""
| Service | URL locale |
|---|---|
| Airflow (orchestration) | http://localhost:8088 |
| MLflow (expériences, registre) | http://localhost:5000 |
| Grafana (supervision technique) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Spark Master / Streaming UI | http://localhost:8080 · http://localhost:4040 |
| Kafka Connect (Debezium) | http://localhost:8083/connectors/iticket-postgres-cdc/status |
| OpenMetadata (profil gouvernance) | http://localhost:8585 |
""")
