#!/usr/bin/env python3
"""
Acquisition du journal d'incidents UCI #498 (Incident Management Process Enriched Event Log).

- Télécharge l'archive officielle UCI si aucun CSV n'est déjà présent dans data/raw/.
- Un CSV existant est conservé et sa provenance est inscrite dans le manifeste.
- Calcule SHA-256, volume et colonnes pour rendre chaque lot reproductible.
- Affiche en dernière ligne un JSON {file, sha256, batch_id, rows} (XCom Airflow).

Les chiffres annoncés par la source (141 712 événements / 24 918 incidents) sont INDICATIFS :
seuls les comptages mesurés ici font foi.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

UCI_DATASET_URL = "https://archive.ics.uci.edu/static/public/498/incident%2Bmanagement%2Bprocess%2Benriched%2Bevent%2Blog.zip"
UCI_PAGE = "https://archive.ics.uci.edu/dataset/498/incident+management+process+enriched+event+log"
EXPECTED_COLUMNS = {"number", "incident_state", "sys_mod_count", "opened_at", "sys_updated_at", "impact",
                    "urgency", "priority", "category", "made_sla"}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def download(raw: Path) -> None:
    if list(raw.glob("*.csv")):
        print("[acquisition] CSV local détecté : téléchargement ignoré", file=sys.stderr)
        return
    archive = raw / "uci_incident_498.zip"
    print(f"[acquisition] téléchargement UCI #498 : {UCI_DATASET_URL}", file=sys.stderr)
    urllib.request.urlretrieve(UCI_DATASET_URL, archive)
    with zipfile.ZipFile(archive) as zf:
        member = next((name for name in zf.namelist() if Path(name).name == "incident_event_log.csv"), None)
        if member is None:
            raise ValueError("L'archive UCI ne contient pas incident_event_log.csv")
        (raw / "incident_event_log.csv").write_bytes(zf.read(member))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", default=os.environ.get("ITICKET_RAW_DIR", "/data/raw"))
    ap.add_argument("--file", help="CSV précis (sinon le plus gros CSV de raw-dir)")
    ap.add_argument("--no-download", action="store_true")
    a = ap.parse_args()
    raw = Path(a.raw_dir); raw.mkdir(parents=True, exist_ok=True)
    if not a.no_download and not a.file:
        download(raw)

    path = Path(a.file) if a.file else max(raw.glob("*.csv"), key=lambda p: p.stat().st_size, default=None)
    if path is None or not path.exists():
        sys.exit(f"Aucun CSV dans {raw} et téléchargement UCI impossible. "
                 f"Téléchargez le dataset sur {UCI_PAGE} et déposez incident_event_log.csv dans {raw}.")

    with path.open(newline="", encoding="utf-8", errors="replace") as f:
        reader = csv.reader(f)
        header = next(reader)
        rows = sum(1 for _ in reader)
    missing = EXPECTED_COLUMNS - set(header)
    if missing:
        sys.exit(f"Colonnes attendues absentes : {sorted(missing)} — vérifier la version du jeu.")

    digest = sha256(path)
    manifest = {
        "file": str(path), "sha256": digest, "batch_id": f"uci-{digest[:12]}", "rows": rows,
        "columns": header, "size_bytes": path.stat().st_size,
        "source": UCI_PAGE,
        "citation": "Amaral, C., Fantinato, M., & Peres, S. (2018). Incident management process enriched event log. UCI Machine Learning Repository. https://doi.org/10.24432/C57S4H.",
        "license": "CC BY 4.0",
        "acquired_at": datetime.now(timezone.utc).isoformat(),
    }
    (path.parent / f"{path.stem}.manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False))
    print(json.dumps({k: manifest[k] for k in ("file", "sha256", "batch_id", "rows")}))


if __name__ == "__main__":
    main()
