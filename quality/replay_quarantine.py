"""
Correction et rejeu CONTRÔLÉ des lignes en quarantaine (cahier des charges §04).

1. Exporter les rejets d'un lot pour correction humaine :
     python -m quality.replay_quarantine export --batch-id kaggle-xxxx --out rejets.csv
2. Corriger le CSV (ne modifier que les colonnes métier ; NE PAS inventer de label).
3. Réinjecter comme nouveau lot candidat « replay-<horodatage> » :
     python -m quality.replay_quarantine import --file rejets_corriges.csv
   Le lot repasse par Great Expectations (service GX continu, ou : python -m quality.gx_validate --batch-id replay-...),
   puis par l'admission Silver (MERGE idempotent : aucune duplication possible) :
     - lignes STREAMLIT : admises automatiquement par le streaming (requête Q3) ;
     - lignes KAGGLE    : spark-submit ... SilverAdmissionBatch --batch-id replay-...
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.csv as pacsv

from quality import lake_io

QUARANTINE_ONLY = ["reject_reasons", "gx_run_id", "quarantined_at", "replayed"]


def export(batch_id: str, out: str) -> None:
    t = lake_io.read(lake_io.QUARANTINE, batch_id=batch_id)
    pacsv.write_csv(t, out)
    print(f"{t.num_rows} lignes exportées vers {out}")


def import_(path: str) -> str:
    target = lake_io.schema(lake_io.CANDIDATES)
    t = pacsv.read_csv(path, convert_options=pacsv.ConvertOptions(
        column_types={f.name: f.type for f in target if not pa.types.is_timestamp(f.type)},
        strings_can_be_null=True))
    t = t.drop_columns([c for c in QUARANTINE_ONLY if c in t.column_names])
    batch = f"replay-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
    t = t.set_column(t.column_names.index("batch_id"), "batch_id", pa.array([batch] * t.num_rows))
    lake_io.append(lake_io.cast_like(t, target), lake_io.CANDIDATES)
    print(f"{t.num_rows} lignes réinjectées dans le lot {batch} (à valider par GX)")
    return batch


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("export"); e.add_argument("--batch-id", required=True); e.add_argument("--out", required=True)
    i = sub.add_parser("import"); i.add_argument("--file", required=True)
    a = ap.parse_args()
    export(a.batch_id, a.out) if a.cmd == "export" else import_(a.file)


if __name__ == "__main__":
    main()
