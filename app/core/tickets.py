"""Règles métier des tickets côté application (cycle de vie, validation humaine, historique)."""
from __future__ import annotations

from core import db

CATEGORIES = {"MATERIEL": "Matériel", "LOGICIEL": "Logiciel", "SYSTEME": "Système", "RESEAU": "Réseau",
              "SECURITE": "Sécurité", "COMPTES_ACCES": "Comptes et accès", "AUTRE": "Autre"}
PRIORITIES = {"P1": "P1 — Critique (15 min)", "P2": "P2 — Urgent (1 h)",
              "P3": "P3 — Normal (8 h)", "P4": "P4 — Faible (48 h)"}
LEVELS = {1: "1 — Élevé", 2: "2 — Moyen", 3: "3 — Faible"}
STATUS_LABELS = {"CREE": "Créé", "EN_ATTENTE_CLASSIFICATION": "En attente de classification",
                 "CLASSIFIE": "Classifié", "AFFECTE": "Affecté", "EN_COURS": "En cours",
                 "RESOLU": "Résolu", "FERME": "Fermé", "REOUVERT": "Réouvert"}
# Transitions autorisées : Créé -> attente -> classifié -> affecté -> en cours -> résolu -> fermé (+ réouverture)
TRANSITIONS = {
    "CREE": ["EN_ATTENTE_CLASSIFICATION", "CLASSIFIE", "AFFECTE"],
    "EN_ATTENTE_CLASSIFICATION": ["CLASSIFIE", "AFFECTE"],
    "CLASSIFIE": ["AFFECTE", "EN_COURS"],
    "AFFECTE": ["EN_COURS", "RESOLU"],
    "EN_COURS": ["RESOLU", "AFFECTE"],
    "RESOLU": ["FERME", "REOUVERT"],
    "FERME": ["REOUVERT"],
    "REOUVERT": ["AFFECTE", "EN_COURS"],
}


def log_event(ticket_id: int, actor_id: int | None, event_type: str, old=None, new=None, comment=None) -> None:
    db.execute("INSERT INTO ticket_events(ticket_id, actor_id, event_type, old_value, new_value, comment) "
               "VALUES (%s,%s,%s,%s,%s,%s)", (ticket_id, actor_id, event_type, old, new, comment))


def create_ticket(client_id: int, title: str, description: str, category: str | None,
                  impact: int, urgency: int, critical: bool) -> int:
    with db.conn() as c, c.cursor() as cur:
        cur.execute("""INSERT INTO tickets(client_id, title, description, declared_category, impact, urgency,
                       declared_critical, status) VALUES (%s,%s,%s,%s,%s,%s,%s,'EN_ATTENTE_CLASSIFICATION')
                       RETURNING id, rule_priority""",
                    (client_id, title.strip(), description.strip(), category, impact, urgency, critical))
        tid, rule = cur.fetchone()
        cur.execute("INSERT INTO ticket_events(ticket_id, actor_id, event_type, new_value) VALUES (%s,%s,'CREATION',%s)",
                    (tid, client_id, rule))
    return tid


def validate(ticket_id: int, tech_id: int, category: str, priority: str, comment: str | None) -> None:
    t = db.one("SELECT declared_category, predicted_category, rule_priority, predicted_priority "
               "FROM v_ticket_queue WHERE id = %s", (ticket_id,))
    proposed_p = t["predicted_priority"] or t["rule_priority"]
    proposed_c = t["predicted_category"] or t["declared_category"]
    kind = "VALIDATION" if (priority == proposed_p and category == proposed_c) else "CORRECTION"
    db.execute("""UPDATE tickets SET category_validated=%s, priority_validated=%s, validated_by=%s,
                  validated_at=now(), status = CASE WHEN status IN ('CREE','EN_ATTENTE_CLASSIFICATION')
                  THEN 'CLASSIFIE' ELSE status END WHERE id=%s""", (category, priority, tech_id, ticket_id))
    log_event(ticket_id, tech_id, kind, f"{proposed_c}/{proposed_p}", f"{category}/{priority}", comment)


def assign(ticket_id: int, actor_id: int, tech_id: int, team: str | None) -> None:
    old = db.one("SELECT assigned_to FROM tickets WHERE id=%s", (ticket_id,))
    db.execute("""UPDATE tickets SET assigned_to=%s, assignment_group=%s,
                  status = CASE WHEN status IN ('CREE','EN_ATTENTE_CLASSIFICATION','CLASSIFIE','REOUVERT')
                  THEN 'AFFECTE' ELSE status END WHERE id=%s""", (tech_id, team, ticket_id))
    log_event(ticket_id, actor_id, "AFFECTATION", str(old["assigned_to"]) if old else None, str(tech_id))


def change_status(ticket_id: int, actor_id: int, new_status: str, note: str | None = None) -> str | None:
    cur = db.one("SELECT status FROM tickets WHERE id=%s", (ticket_id,))
    if not cur:
        return "Ticket introuvable."
    if new_status not in TRANSITIONS.get(cur["status"], []):
        return f"Transition interdite : {cur['status']} → {new_status}"
    if new_status == "RESOLU" and not (note and note.strip()):
        return "Une note de résolution est obligatoire."
    db.execute("UPDATE tickets SET status=%s, resolution_note = COALESCE(%s, resolution_note) WHERE id=%s",
               (new_status, note if new_status == "RESOLU" else None, ticket_id))
    log_event(ticket_id, actor_id, "STATUT", cur["status"], new_status, note)
    return None


def history(ticket_id: int) -> list[dict]:
    return db.query("""SELECT e.created_at, e.event_type, e.old_value, e.new_value, e.comment,
                              COALESCE(u.full_name, 'système') AS acteur
                       FROM ticket_events e LEFT JOIN app_users u ON u.id = e.actor_id
                       WHERE e.ticket_id = %s ORDER BY e.created_at, e.id""", (ticket_id,))
