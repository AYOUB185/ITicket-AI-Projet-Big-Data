"""
Accès Lakehouse côté Python (Great Expectations).

- Production : tables Delta (lecture/écriture via delta-rs, `deltalake`).
- Tests locaux : ITICKET_LAKE_FORMAT=parquet (mêmes chemins, fichiers Parquet).
"""
from __future__ import annotations

import os
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

LAKE = os.environ.get("ITICKET_LAKE", "/lakehouse")
FORMAT = os.environ.get("ITICKET_LAKE_FORMAT", "delta")

CANDIDATES = f"{LAKE}/silver/_candidates"
ADMITTED_STAGE = f"{LAKE}/silver/_admitted_stage"
QUARANTINE = f"{LAKE}/quarantine/rejected"
GX_RUNS = f"{LAKE}/quality/gx_runs"
GX_PROJECT = os.environ.get("GX_PROJECT_DIR", f"{LAKE}/quality/gx_project")


def exists(path: str) -> bool:
    if FORMAT == "delta":
        return Path(path, "_delta_log").exists()
    return Path(path).exists() and any(Path(path).rglob("*.parquet"))


def _dataset(path: str) -> ds.Dataset:
    if FORMAT == "delta":
        from deltalake import DeltaTable
        return DeltaTable(path).to_pyarrow_dataset()
    # Spark écrit des fichiers part-*.parquet ; on ignore _SUCCESS et les fichiers cachés
    return ds.dataset(path, format="parquet", partitioning="hive",
                      exclude_invalid_files=True, ignore_prefixes=[".", "_"])


def schema(path: str) -> pa.Schema:
    return _dataset(path).schema


def read(path: str, batch_id: str | None = None, columns: list[str] | None = None) -> pa.Table:
    d = _dataset(path)
    flt = (pc.field("batch_id") == batch_id) if batch_id is not None else None
    return d.to_table(filter=flt, columns=columns)


def distinct_batches(path: str) -> list[str]:
    if not exists(path):
        return []
    t = read(path, columns=["batch_id"])
    return sorted(set(t.column("batch_id").to_pylist()) - {None})


def append(table: pa.Table, path: str) -> None:
    if table.num_rows == 0:
        return
    if FORMAT == "delta":
        from deltalake import write_deltalake
        write_deltalake(path, table, mode="append")
    else:
        Path(path).mkdir(parents=True, exist_ok=True)
        # Spark 3.5 ne lit pas les timestamps en nanosecondes : forcer la microseconde
        pq.write_table(table, f"{path}/part-gx-{uuid.uuid4().hex}.parquet",
                       coerce_timestamps="us", allow_truncated_timestamps=True)


def cast_like(table: pa.Table, target: pa.Schema) -> pa.Table:
    """Aligne un tableau sur le schéma d'une table cible (mêmes colonnes, mêmes types)."""
    cols = []
    for f in target:
        if f.name in table.column_names:
            cols.append(table.column(f.name).cast(f.type, safe=False))
        else:
            cols.append(pa.nulls(table.num_rows, f.type))
    return pa.Table.from_arrays(cols, schema=target)


def append_batch_once(
    table: pa.Table,
    path: str,
    batch_id: str,
    keys: tuple[str, ...] = ("event_key",),
) -> None:
    """Ecriture append-only idempotente pour un lot immuable."""
    from collections import Counter

    def signatures(t):
        return Counter(zip(*(t.column(k).to_pylist() for k in keys)))

    incoming = signatures(table)

    if table.num_rows and set(table["batch_id"].to_pylist()) != {batch_id}:
        raise ValueError("Lot incoherent")

    if exists(path):
        previous = read(path, batch_id=batch_id, columns=list(keys))

        if previous.num_rows:
            existing = signatures(previous)

            if incoming and existing.keys() == incoming.keys():
                factor, remainder = divmod(previous.num_rows, table.num_rows)

                if remainder == 0 and factor >= 1 and all(
                    existing[k] == factor * n
                    for k, n in incoming.items()
                ):
                    return

            raise RuntimeError(
                f"Lot {batch_id} deja present avec un contenu de cles different"
            )

    append(table, path)
