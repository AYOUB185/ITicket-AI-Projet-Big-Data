#!/usr/bin/env python3
"""
Test de charge du chemin streaming (CDC -> Kafka -> Spark -> GX -> prédiction) et mesure de la LATENCE
de bout en bout : created_at (PostgreSQL) -> predicted_at (ticket_predictions).

Les tickets créés sont marqués is_simulated = TRUE (exclus des KPI métier) et rattachés au compte
« simulateur@test.local ». Nettoyage : --cleanup.

    python scripts/load_test.py --dsn postgresql://iticket:...@localhost:5432/iticket --tickets 500 --rate 20
"""
from __future__ import annotations

import argparse
import random
import statistics
import time

import psycopg2

TITLES = ["Imprimante hors ligne", "VPN déconnecté", "Mot de passe expiré", "Écran bleu au démarrage",
          "Lenteur réseau", "Outlook ne s'ouvre plus", "Accès refusé au partage", "Alerte antivirus"]
CATS = ["MATERIEL", "RESEAU", "COMPTES_ACCES", "SYSTEME", "RESEAU", "LOGICIEL", "COMPTES_ACCES", "SECURITE"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", required=True)
    ap.add_argument("--tickets", type=int, default=200)
    ap.add_argument("--rate", type=float, default=10.0, help="tickets par seconde")
    ap.add_argument("--timeout", type=int, default=300)
    ap.add_argument("--cleanup", action="store_true")
    a = ap.parse_args()
    c = psycopg2.connect(a.dsn); c.autocommit = True; cur = c.cursor()

    if a.cleanup:
        cur.execute("DELETE FROM tickets WHERE is_simulated"); print(f"{cur.rowcount} tickets simulés supprimés"); return

    cur.execute("""INSERT INTO app_users(email, full_name, password_hash, role) VALUES
                   ('simulateur@test.local', 'Simulateur de charge', 'x', 'client')
                   ON CONFLICT (email) DO UPDATE SET email = EXCLUDED.email RETURNING id""")
    client = cur.fetchone()[0]
    ids, t0 = [], time.time()
    for i in range(a.tickets):
        k = random.randrange(len(TITLES))
        cur.execute("""INSERT INTO tickets(client_id, title, description, declared_category, impact, urgency,
                       is_simulated, status) VALUES (%s,%s,%s,%s,%s,%s,TRUE,'EN_ATTENTE_CLASSIFICATION') RETURNING id""",
                    (client, f"[SIM] {TITLES[k]}", "Ticket simulé pour test de charge", CATS[k],
                     random.choice([1, 2, 2, 2, 3]), random.choice([1, 2, 2, 2, 3])))
        ids.append(cur.fetchone()[0])
        time.sleep(max(0.0, (i + 1) / a.rate - (time.time() - t0)))
    sent = time.time() - t0
    print(f"{len(ids)} tickets insérés en {sent:.1f}s ({len(ids) / sent:.1f}/s) — attente des prédictions...")

    deadline = time.time() + a.timeout
    while time.time() < deadline:
        cur.execute("SELECT count(DISTINCT ticket_id) FROM ticket_predictions WHERE ticket_id = ANY(%s)", (ids,))
        done = cur.fetchone()[0]
        if done >= len(ids):
            break
        time.sleep(2)
    cur.execute("""SELECT EXTRACT(EPOCH FROM (min(p.predicted_at) - t.created_at)) FROM tickets t
                   JOIN ticket_predictions p ON p.ticket_id = t.id WHERE t.id = ANY(%s) GROUP BY t.id, t.created_at""", (ids,))
    lat = sorted(float(r[0]) for r in cur.fetchall())
    if not lat:
        print("Aucune prédiction reçue : vérifier Debezium, Spark Streaming et le service GX."); return
    q = lambda p: lat[min(len(lat) - 1, int(p * len(lat)))]  # noqa: E731
    print(f"Prédictions reçues : {len(lat)}/{len(ids)}")
    print(f"Latence bout en bout (s) : min={lat[0]:.1f} p50={q(0.5):.1f} p95={q(0.95):.1f} "
          f"max={lat[-1]:.1f} moyenne={statistics.mean(lat):.1f}")


if __name__ == "__main__":
    main()
