"""DuckDB warehouse helper (local reference engine of the Delta Lakehouse).

The local engine keeps the same layer names as the Databricks implementation
(`bronze`, `silver`, `gold`, `rag`, `memory`, `audit`, `meta`) so that each SQL
statement can be translated to Spark SQL. Every function opens a short-lived
connection to avoid file locks on Windows.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Iterable

import duckdb
import pandas as pd

from . import config

SCHEMAS = (
    "bronze",
    "silver",
    "gold_staging",
    "gold",
    "rag_staging",
    "rag",
    "memory",
    "audit",
    "meta",
)

_ENSURED: set[str] = set()


def ensure_schemas(db_path: Path | str | None = None) -> None:
    path = str(db_path or config.active_db())
    if path in _ENSURED:
        return
    con = duckdb.connect(path)
    try:
        for schema in SCHEMAS:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    finally:
        con.close()
    _ENSURED.add(path)


def connect(db_path: Path | str | None = None) -> duckdb.DuckDBPyConnection:
    path = str(db_path or config.active_db())
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    ensure_schemas(path)
    return duckdb.connect(path)


def execute(sql: str, params: Iterable[Any] | None = None, db_path: Path | str | None = None) -> None:
    con = connect(db_path)
    try:
        con.execute(sql, list(params) if params is not None else None)
    finally:
        con.close()


def query(sql: str, params: Iterable[Any] | None = None, db_path: Path | str | None = None) -> pd.DataFrame:
    con = connect(db_path)
    try:
        return con.execute(sql, list(params) if params is not None else None).fetch_df()
    finally:
        con.close()


def scalar(sql: str, params: Iterable[Any] | None = None, db_path: Path | str | None = None) -> Any:
    con = connect(db_path)
    try:
        row = con.execute(sql, list(params) if params is not None else None).fetchone()
        return row[0] if row else None
    finally:
        con.close()


def write_table(
    schema: str,
    table: str,
    df: pd.DataFrame,
    db_path: Path | str | None = None,
    replace: bool = True,
) -> int:
    """Write a DataFrame as a table and return the row count."""
    con = connect(db_path)
    try:
        con.register("_df_in", df)
        verb = "CREATE OR REPLACE TABLE" if replace else "CREATE TABLE"
        con.execute(f"{verb} {schema}.{table} AS SELECT * FROM _df_in")
        con.unregister("_df_in")
        return len(df)
    finally:
        con.close()


def append_table(schema: str, table: str, df: pd.DataFrame, db_path: Path | str | None = None) -> int:
    con = connect(db_path)
    try:
        con.register("_df_in", df)
        exists = con.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name=?",
            [schema, table],
        ).fetchone()[0]
        if exists:
            con.execute(f"INSERT INTO {schema}.{table} SELECT * FROM _df_in")
        else:
            con.execute(f"CREATE TABLE {schema}.{table} AS SELECT * FROM _df_in")
        con.unregister("_df_in")
        return len(df)
    finally:
        con.close()


def table_exists(schema: str, table: str, db_path: Path | str | None = None) -> bool:
    con = connect(db_path)
    try:
        n = con.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name=?",
            [schema, table],
        ).fetchone()[0]
        return bool(n)
    finally:
        con.close()


def list_tables(schema: str, db_path: Path | str | None = None) -> list[str]:
    con = connect(db_path)
    try:
        rows = con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema=? ORDER BY table_name",
            [schema],
        ).fetchall()
        return [r[0] for r in rows]
    finally:
        con.close()


def drop_table(schema: str, table: str, db_path: Path | str | None = None) -> None:
    execute(f"DROP TABLE IF EXISTS {schema}.{table}", db_path=db_path)
