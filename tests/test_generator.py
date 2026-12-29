import csv
import subprocess
import sys

from conftest import ROOT


def test_generateur_format_kaggle(tmp_path):
    out = tmp_path / "sim.csv"
    subprocess.run([sys.executable, str(ROOT / "scripts/generate_test_events.py"), "--incidents", "50",
                    "--out", str(out)], check=True, capture_output=True)
    rows = list(csv.DictReader(out.open()))
    assert {"number", "incident_state", "sys_mod_count", "made_sla", "priority"} <= set(rows[0])
    assert all(r["number"].startswith("SIM") for r in rows)          # séparés des données réelles
    assert {r["incident_state"] for r in rows} >= {"New", "Resolved", "Closed"}
