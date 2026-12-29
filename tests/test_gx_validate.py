"""Great Expectations : rejet ligne à ligne avec motif, admission des lignes conformes, rapport de lot."""
import importlib
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest


@pytest.fixture()
def gx_env(tmp_path, monkeypatch):
    monkeypatch.setenv("ITICKET_LAKE", str(tmp_path))
    monkeypatch.setenv("ITICKET_LAKE_FORMAT", "parquet")
    monkeypatch.delenv("PUSHGATEWAY_URL", raising=False)
    from quality import lake_io
    importlib.reload(lake_io)
    from quality import gx_validate
    importlib.reload(gx_validate)
    return lake_io, gx_validate


def _candidates(lake_io):
    t0 = datetime(2026, 12, 1, 9, tzinfo=timezone.utc)
    base = dict(source="KAGGLE", status="EN_COURS", priority="P3", impact=2, urgency=2, opened_at=t0,
                resolved_at=t0 + timedelta(hours=2), closed_at=None, event_ts=t0, category_raw="Category 1",
                contact_type="Phone", assignment_group="Group 1", batch_id="b1")
    rows = [dict(base, incident_id=f"INC{i}", event_key=f"k{i}") for i in range(6)]
    rows[1]["incident_id"] = None                                   # identifiant manquant
    rows[2]["priority"] = "P9"                                      # hors domaine
    rows[3]["resolved_at"] = t0 - timedelta(hours=1)               # incohérence temporelle
    rows[5]["event_key"] = "k4"                                     # clé événement dupliquée
    schema = pa.schema([("source", pa.string()), ("incident_id", pa.string()), ("event_key", pa.string()),
                        ("event_ts", pa.timestamp("us", tz="UTC")), ("status", pa.string()),
                        ("priority", pa.string()), ("impact", pa.int32()), ("urgency", pa.int32()),
                        ("opened_at", pa.timestamp("us", tz="UTC")), ("resolved_at", pa.timestamp("us", tz="UTC")),
                        ("closed_at", pa.timestamp("us", tz="UTC")), ("category_raw", pa.string()),
                        ("contact_type", pa.string()), ("assignment_group", pa.string()), ("batch_id", pa.string())])
    import os
    os.makedirs(lake_io.CANDIDATES)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), f"{lake_io.CANDIDATES}/part-0.parquet")


def test_rejets_et_admission(gx_env):
    lake_io, gx_validate = gx_env
    _candidates(lake_io)
    s = gx_validate.Validator().validate_batch("b1")
    assert s["evaluated_rows"] == 6
    assert s["rejected_rows"] == 5          # lignes 1, 2, 3 + les deux lignes de la clé dupliquée
    assert s["admitted_rows"] == 1
    q = lake_io.read(lake_io.QUARANTINE).to_pylist()
    motifs = {r["event_key"]: r["reject_reasons"] for r in q}
    assert "ID_INCIDENT_MANQUANT" in motifs["k1"]
    assert "PRIORITE_HORS_DOMAINE" in motifs["k2"]
    assert "RESOLUTION_AVANT_OUVERTURE" in motifs["k3"]
    assert "CLE_EVENEMENT_DUPLIQUEE" in motifs["k4"]
    assert lake_io.read(lake_io.ADMITTED_STAGE).column("event_key").to_pylist() == ["k0"]
    assert gx_validate.pending_batches() == []                    # lot marqué comme traité
