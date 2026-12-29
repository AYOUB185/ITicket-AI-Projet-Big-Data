"""Authentification et RBAC (client / technicien / admin). Mots de passe hachés avec bcrypt."""
from __future__ import annotations

import os
import re

import bcrypt
import streamlit as st

from core import db

ROLES = ("client", "technicien", "admin")
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def hash_password(pw: str) -> str:
    return bcrypt.hashpw(pw.encode(), bcrypt.gensalt(rounds=12)).decode()


def check_password(pw: str, hashed: str) -> bool:
    try:
        return bcrypt.checkpw(pw.encode(), hashed.encode())
    except ValueError:
        return False


def validate_new_password(pw: str) -> str | None:
    if len(pw) < 10:
        return "Le mot de passe doit contenir au moins 10 caractères."
    if len(pw.encode("utf-8")) > 72:
        return "Le mot de passe ne peut pas dépasser 72 octets."
    if not (re.search(r"[A-Za-z]", pw) and re.search(r"\d", pw)):
        return "Le mot de passe doit contenir des lettres et des chiffres."
    return None


def ensure_admin() -> None:
    """Crée l'administrateur initial (variables d'environnement) s'il n'existe aucun admin."""
    if db.one("SELECT 1 AS x FROM app_users WHERE role = 'admin' LIMIT 1"):
        return
    email = os.environ.get("APP_ADMIN_EMAIL", "admin@iticket.local")
    pw = os.environ.get("APP_ADMIN_PASSWORD")
    if not pw:
        return
    db.execute("INSERT INTO app_users(email, full_name, password_hash, role) VALUES (%s,%s,%s,'admin') "
               "ON CONFLICT (email) DO NOTHING", (email, "Administrateur", hash_password(pw)))


def create_user(email: str, full_name: str, password: str, role: str = "client", team: str | None = None) -> str | None:
    email = email.strip().lower()
    if not EMAIL_RE.match(email):
        return "Adresse e-mail invalide."
    if not full_name or not full_name.strip():
        return "Le nom complet est obligatoire."
    if role not in ROLES:
        return "Rôle invalide."
    err = validate_new_password(password)
    if err:
        return err
    if db.one("SELECT 1 AS x FROM app_users WHERE email = %s", (email,)):
        return "Un compte existe déjà avec cette adresse."
    db.execute("INSERT INTO app_users(email, full_name, password_hash, role, team) VALUES (%s,%s,%s,%s,%s)",
               (email, full_name.strip(), hash_password(password), role, team))
    return None


def login(email: str, password: str) -> dict | None:
    u = db.one("SELECT id, email, full_name, password_hash, role, team FROM app_users "
               "WHERE email = %s AND active AND erased_at IS NULL", (email.strip().lower(),))
    if u and check_password(password, u["password_hash"]):
        u.pop("password_hash")
        return u
    return None


def current_user() -> dict | None:
    return st.session_state.get("user")


def require(*roles: str) -> dict:
    u = current_user()
    if not u or u["role"] not in roles:
        st.error("Accès refusé pour ce rôle.")
        st.stop()
    return u
