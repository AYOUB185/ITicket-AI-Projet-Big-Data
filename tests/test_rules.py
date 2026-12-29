"""Cohérence des règles métier entre PostgreSQL, Scala et l'application."""
import re

from conftest import ROOT
from core.tickets import CATEGORIES, PRIORITIES, STATUS_LABELS, TRANSITIONS

SCHEMA = (ROOT / "infra/postgres/01-schema.sql").read_text(encoding="utf-8")
CLEANING = (ROOT / "spark-jobs/src/main/scala/ma/emsi/iticket/common/Cleaning.scala").read_text(encoding="utf-8")


def test_statuts_alignes_avec_contrainte_sql():
    check = re.search(r"status IN\s*\(([^)]*)\)", SCHEMA, re.S).group(1)
    sql_status = set(re.findall(r"'([A-Z_]+)'", check))
    assert sql_status == set(STATUS_LABELS)
    for src, dsts in TRANSITIONS.items():
        assert src in sql_status and set(dsts) <= sql_status


def test_taxonomie_et_priorites():
    assert set(re.findall(r"\('([A-Z_]+)','", SCHEMA.split("INSERT INTO ref_category")[1].split(";")[0])) == set(CATEGORIES)
    assert set(PRIORITIES) == {"P1", "P2", "P3", "P4"}
    for cat in CATEGORIES:
        assert f'"{cat}"' in CLEANING                              # même taxonomie côté Spark


def test_regle_impact_urgence_identique():
    def rule(i, u):  # référence : matrice ITIL 3x3
        return {2: "P1", 3: "P2", 4: "P3"}.get(i + u, "P4")
    assert "WHEN 2 THEN 'P1' WHEN 3 THEN 'P2' WHEN 4 THEN 'P3' ELSE 'P4'" in SCHEMA
    assert 'when(s === 2, "P1").when(s === 3, "P2").when(s === 4, "P3").otherwise("P4")' in CLEANING
    assert [rule(1, 1), rule(2, 2), rule(3, 3)] == ["P1", "P3", "P4"]
