"""Accès PostgreSQL (opérationnel + agrégats Gold publiés)."""
from __future__ import annotations

import os
from contextlib import contextmanager

import pandas as pd
import psycopg2
import psycopg2.extras
import psycopg2.pool

DSN = os.environ.get("PG_DSN", "postgresql://iticket:change_me_pg@localhost:5432/iticket")
_pool: psycopg2.pool.SimpleConnectionPool | None = None


def pool() -> psycopg2.pool.SimpleConnectionPool:
    global _pool
    if _pool is None:
        _pool = psycopg2.pool.SimpleConnectionPool(1, 8, DSN, client_encoding="UTF8")
    return _pool


@contextmanager
def conn():
    c = pool().getconn()
    try:
        yield c
        c.commit()
    except Exception:
        c.rollback()
        raise
    finally:
        pool().putconn(c)


def query(sql: str, params: tuple | dict | None = None) -> list[dict]:
    with conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, params)
        return [dict(r) for r in cur.fetchall()] if cur.description else []


def one(sql: str, params: tuple | dict | None = None) -> dict | None:
    rows = query(sql, params)
    return rows[0] if rows else None


def execute(sql: str, params: tuple | dict | None = None) -> None:
    with conn() as c, c.cursor() as cur:
        cur.execute(sql, params)


def frame(sql: str, params: tuple | dict | None = None) -> pd.DataFrame:
    return pd.DataFrame(query(sql, params))


def table_exists(schema_table: str) -> bool:
    r = one("SELECT to_regclass(%s) IS NOT NULL AS ok", (schema_table,))
    return bool(r and r["ok"])
