"""Promotion conditionnelle : jamais de promotion sans gain sur le baseline ni régression vs champion."""
from track_and_promote import decide


def m(f1, base, rec1=0.9, target="sla_risk"):
    return {"target": target, "test": {"f1_macro": f1, "per_class": [{"label": "1.0", "recall": rec1}]},
            "baseline": {"test": {"f1_macro": base}}}


def test_refus_si_pas_mieux_que_baseline():
    ok, why = decide(m(0.70, 0.70), None)
    assert not ok and "baseline" in why


def test_promotion_premier_modele():
    assert decide(m(0.75, 0.50), None)[0]


def test_refus_regression_champion():
    champ = {"test_f1_macro": 0.80, "test_recall_1_0": 0.90}
    assert not decide(m(0.70, 0.50), champ)[0]
    assert not decide(m(0.81, 0.50, rec1=0.80), champ)[0]       # rappel critique dégradé
    assert decide(m(0.81, 0.50, rec1=0.91), champ)[0]
