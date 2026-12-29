"""
ITicket AI — application Streamlit (clients, techniciens, administrateurs).

Les créations/mises à jour de tickets sont écrites dans PostgreSQL ; Debezium les capture (WAL)
et les publie dans Kafka pour le chemin streaming. Les prédictions et agrégats Gold sont relus ici.
"""
from __future__ import annotations

import streamlit as st

from core import auth

st.set_page_config(page_title="ITicket AI", page_icon="🎫", layout="wide")


def login_page() -> None:
    st.title("🎫 ITicket AI")
    st.caption("Analyse intelligente des tickets informatiques — EMSI Casablanca")
    tab_login, tab_signup = st.tabs(["Connexion", "Créer un compte client"])
    with tab_login:
        with st.form("login"):
            email = st.text_input("E-mail")
            pw = st.text_input("Mot de passe", type="password")
            if st.form_submit_button("Se connecter", type="primary"):
                u = auth.login(email, pw)
                if u:
                    st.session_state["user"] = u
                    st.rerun()
                st.error("Identifiants invalides.")
    with tab_signup:
        st.info("Les comptes technicien et administrateur sont créés par un administrateur.")
        with st.form("signup"):
            name = st.text_input("Nom complet")
            email = st.text_input("E-mail ", key="su_email")
            pw = st.text_input("Mot de passe (10 caractères min., lettres et chiffres)", type="password")
            consent = st.checkbox("J'accepte que mes données soient traitées pour la gestion de mes tickets "
                                  "(voir la politique de confidentialité).")
            if st.form_submit_button("Créer mon compte"):
                if not consent:
                    st.error("L'acceptation de la politique de confidentialité est requise.")
                else:
                    err = auth.create_user(email, name, pw, "client")
                    if err:
                        st.error(err)
                    else:
                        st.success("Compte créé : vous pouvez vous connecter.")


def logout() -> None:
    st.session_state.pop("user", None)   # callback : Streamlit relance le script ensuite


auth.ensure_admin()
user = auth.current_user()
if not user:
    st.navigation([st.Page(login_page, title="Connexion", icon="🔐")]).run()
else:
    role = user["role"]
    pages: dict[str, list] = {}
    if role == "client":
        pages["Mes demandes"] = [st.Page("views/client.py", title="Mes tickets", icon="🎫", default=True)]
    if role in ("technicien", "admin"):
        pages["Support"] = [st.Page("views/technicien.py", title="File de traitement", icon="🛠️", default=True),
                            st.Page("views/dashboard.py", title="Tableau de bord", icon="📊")]
    if role == "admin":
        pages["Administration"] = [st.Page("views/admin.py", title="Administration", icon="⚙️"),
                                   st.Page("views/qualite.py", title="Qualité & modèles", icon="🧪")]
    with st.sidebar:
        st.markdown(f"**{user['full_name']}**  \n`{role}`")
        st.button("Se déconnecter", on_click=logout)
    st.navigation(pages).run()
