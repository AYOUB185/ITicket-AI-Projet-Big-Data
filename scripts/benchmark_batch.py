#!/usr/bin/env python3
"""
Justification MESURÉE du traitement distribué (cahier des charges §03) :
compare, sur des volumes croissants d'événements simulés, le nettoyage Spark (job Scala réel :
Bronze + candidats Silver) à un nettoyage pandas mono-processus équivalent.

    python scripts/benchmark_batch.py --sizes 100000 1000000 --spark-master local[*] \
        --jar /opt/iticket/jars/iticket-spark.jar --jars <dépendances séparées par des virgules>

Résultats écrits dans docs/benchmarks.md (valeurs MESURÉES sur la machine de test, à commenter :
le volume historique seul ne garantit pas un gain de Spark).
"""
from __future__ import annotations

import argparse
import os
import platform
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def gen(n_events: int) -> Path:
    out = ROOT / "data" / "test_events" / f"sim_{n_events}.csv"
    if not out.exists():
        subprocess.run([sys.executable, str(ROOT / "scripts" / "generate_test_events.py"),
                        "--incidents", str(max(1, int(n_events / 4.65))), "--out", str(out)], check=True)
    return out


def pandas_clean(path: Path) -> tuple[float, int]:
    import pandas as pd
    t0 = time.time()
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df = df.drop_duplicates()
    df = df.replace({"?": None, "": None})
    for c in ("opened_at", "resolved_at", "closed_at", "sys_updated_at"):
        df[c] = pd.to_datetime(df[c], format="%d/%m/%Y %H:%M", errors="coerce")
    for c in ("impact", "urgency"):
        df[c] = pd.to_numeric(df[c].str.extract(r"^(\d)")[0], errors="coerce")
    df["priority"] = "P" + df["priority"].str.extract(r"^(\d)")[0]
    df["anomalie"] = df["resolved_at"] < df["opened_at"]
    return time.time() - t0, len(df)


def spark_clean(path: Path, a) -> float:
    env = {**os.environ, "ITICKET_LAKE": tempfile.mkdtemp(prefix="bench_lake_"),
           "ITICKET_LAKE_FORMAT": a.lake_format}
    base = ["spark-submit", "--master", a.spark_master, "--driver-memory", "3g"]
    if a.jars:
        base += ["--jars", a.jars]
    t0 = time.time()
    for cls, extra in (("batch.BronzeKaggleIngestion", ["--file", str(path)]), ("batch.SilverCandidatesBatch", [])):
        subprocess.run(base + ["--class", f"ma.emsi.iticket.{cls}", a.jar, "--batch-id", "bench"] + extra,
                       check=True, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return time.time() - t0


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", type=int, nargs="+", default=[100_000, 1_000_000])
    ap.add_argument("--spark-master", default="local[*]")
    ap.add_argument("--jar", default="/opt/iticket/jars/iticket-spark.jar")
    ap.add_argument("--jars", default="")
    ap.add_argument("--lake-format", default="delta")
    a = ap.parse_args()
    lines = ["# Mesures de performance batch", "",
             f"Machine : {platform.machine()} · {os.cpu_count()} cœurs · Spark `{a.spark_master}` · format `{a.lake_format}`", "",
             "| Événements (fichier) | Lignes après dédoublonnage | pandas (s) | Spark Bronze+Silver (s) |",
             "|---|---|---|---|"]
    for n in a.sizes:
        p = gen(n)
        with p.open(encoding="utf-8") as fh:
            n_file = sum(1 for _ in fh) - 1
        tp, rows = pandas_clean(p)
        ts = spark_clean(p, a)
        lines.append(f"| {n_file:,} | {rows:,} | {tp:.1f} | {ts:.1f} |".replace(",", " "))
        print(lines[-1])
    lines += ["", "Spark inclut le démarrage de deux applications (~10 s chacune) et l'écriture transactionnelle "
              "Delta ; pandas tient tout en mémoire sur un seul cœur. À commenter dans le rapport."]
    (ROOT / "docs" / "benchmarks.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
