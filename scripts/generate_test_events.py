#!/usr/bin/env python3
"""
Générateur d'événements SIMULÉS au format du journal UCI #498 (ServiceNow).

⚠️  Données de TEST uniquement (débit, reprise, montée en charge, tests automatisés).
    Elles sont écrites dans data/test_events/ et ne doivent JAMAIS être mélangées
    aux données réelles (data/raw/). Les identifiants sont préfixés « SIM ».

Exemples :
    python scripts/generate_test_events.py --incidents 3000  --out data/test_events/sim_small.csv
    python scripts/generate_test_events.py --incidents 25000 --out data/test_events/sim_100k.csv   # ~100 000 événements
    python scripts/generate_test_events.py --incidents 250000 --out data/test_events/sim_1m.csv    # ~1 million
"""
from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta

COLUMNS = [
    "number", "incident_state", "active", "reassignment_count", "reopen_count", "sys_mod_count",
    "made_sla", "caller_id", "opened_by", "opened_at", "sys_created_by", "sys_created_at",
    "sys_updated_by", "sys_updated_at", "contact_type", "location", "category", "subcategory",
    "u_symptom", "cmdb_ci", "impact", "urgency", "priority", "assignment_group", "assigned_to",
    "knowledge", "u_priority_confirmation", "notify", "problem_id", "rfc", "vendor", "caused_by",
    "closed_code", "resolved_by", "resolved_at", "closed_at",
]
LEVEL = {1: "1 - High", 2: "2 - Medium", 3: "3 - Low"}
PRIO = {"P1": "1 - Critical", "P2": "2 - High", "P3": "3 - Moderate", "P4": "4 - Low"}
SLA_MIN = {"P1": 15, "P2": 60, "P3": 480, "P4": 2880}


def rule(impact: int, urgency: int) -> str:
    return {2: "P1", 3: "P2", 4: "P3"}.get(impact + urgency, "P4")


def fmt(d: datetime | None) -> str:
    return "?" if d is None else f"{d.day}/{d.month}/{d.year} {d:%H:%M}"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--incidents", type=int, default=3000)
    ap.add_argument("--out", default="data/test_events/sim_small.csv")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--start", default="2016-02-29")
    a = ap.parse_args()
    rnd = random.Random(a.seed)
    start = datetime.fromisoformat(a.start)
    groups = [f"Group {i}" for i in range(1, 41)]
    hard_groups = set(rnd.sample(groups, 8))           # équipes plus lentes (signal pour le risque SLA)
    cats = [f"Category {i}" for i in range(1, 31)]
    n_events = 0
    with open(a.out, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(COLUMNS)
        for i in range(a.incidents):
            number = f"SIM{i:07d}"
            opened = start + timedelta(minutes=rnd.randint(0, 365 * 24 * 60))
            impact = rnd.choices([1, 2, 3], [0.1, 0.8, 0.1])[0]
            urgency = rnd.choices([1, 2, 3], [0.1, 0.8, 0.1])[0]
            prio = rule(impact, urgency)
            if rnd.random() < 0.005:                       # incohérences rares (à détecter, pas à corriger)
                prio = rnd.choice(list(PRIO))
            group = rnd.choice(groups)
            contact = rnd.choices(["Phone", "Email", "Self service", "IVR"], [0.9, 0.04, 0.05, 0.01])[0]
            cat = rnd.choice(cats)
            # Durée de prise en charge : dépend de la priorité, de l'équipe et de l'heure d'ouverture
            base = SLA_MIN[prio] * rnd.lognormvariate(0, 0.8)
            if group in hard_groups:
                base *= 2.2
            if opened.hour < 7 or opened.hour > 19:
                base *= 1.6
            made_sla = base <= SLA_MIN[prio] * 1.3
            resolve = opened + timedelta(minutes=max(5, base * rnd.uniform(2, 8)))
            close = resolve + timedelta(days=rnd.uniform(1, 6))
            anomaly = rnd.random() < 0.002
            if anomaly:
                resolve = opened - timedelta(hours=3)      # durée impossible
            states = ["New", "Active"] + (["Awaiting User Info"] if rnd.random() < 0.3 else []) + \
                     (["Active"] if rnd.random() < 0.3 else []) + ["Resolved", "Closed"]
            caller = f"Caller {rnd.randint(1, 5000)}"
            reassign = 0
            for k, st in enumerate(states):
                t = opened + (resolve - opened) * (k / max(1, len(states) - 2)) if st not in ("Closed",) else close
                if st == "Resolved":
                    t = resolve
                if k > 1 and rnd.random() < 0.2:
                    reassign += 1
                row = {
                    "number": number, "incident_state": st, "active": str(st not in ("Resolved", "Closed")).lower(),
                    "reassignment_count": reassign, "reopen_count": 0, "sys_mod_count": k,
                    "made_sla": str(made_sla).lower(), "caller_id": caller if rnd.random() > 0.01 else "?",
                    "opened_by": f"Opened by {rnd.randint(1, 200)}", "opened_at": fmt(opened),
                    "sys_created_by": "?", "sys_created_at": fmt(opened),
                    "sys_updated_by": f"Updated by {rnd.randint(1, 300)}", "sys_updated_at": fmt(t),
                    "contact_type": contact, "location": f"Location {rnd.randint(1, 60)}",
                    "category": cat, "subcategory": f"Subcategory {rnd.randint(1, 80)}",
                    "u_symptom": "?" if rnd.random() < 0.2 else f"Symptom {rnd.randint(1, 120)}",
                    "cmdb_ci": "?", "impact": LEVEL[impact], "urgency": LEVEL[urgency], "priority": PRIO[prio],
                    "assignment_group": group if st != "New" else ("?" if rnd.random() < 0.3 else group),
                    "assigned_to": "?" if st == "New" else f"Resolver {rnd.randint(1, 230)}",
                    "knowledge": str(rnd.random() < 0.15).lower(),
                    "u_priority_confirmation": str(rnd.random() < 0.4).lower(), "notify": "Do Not Notify",
                    "problem_id": "?", "rfc": "?", "vendor": "?", "caused_by": "?",
                    "closed_code": f"code {rnd.randint(1, 17)}" if st in ("Resolved", "Closed") else "?",
                    "resolved_by": f"Resolved by {rnd.randint(1, 200)}" if st in ("Resolved", "Closed") else "?",
                    "resolved_at": fmt(resolve) if st in ("Resolved", "Closed") else "?",
                    "closed_at": fmt(close) if st == "Closed" else "?",
                }
                w.writerow([row[c] for c in COLUMNS])
                n_events += 1
                if rnd.random() < 0.01:                    # doublons exacts injectés
                    w.writerow([row[c] for c in COLUMNS])
                    n_events += 1
    print(f"{n_events} événements simulés pour {a.incidents} incidents -> {a.out}")


if __name__ == "__main__":
    main()
