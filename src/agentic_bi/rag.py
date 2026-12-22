"""Semantic knowledge base (RAG) on metadata only.

Zero student data and zero real school names. Entries cover the KPI dictionary,
Gold schema, business rule and source-to-target mapping. A4 writes proposals
to `rag_staging.semantique`; the H3 gate promotes them to `rag.semantique`.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pandas as pd

from . import db

COLUMNS = ["id", "categorie", "cle", "contenu", "version", "source", "maj_le"]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def write_entries(schema: str, entries: list[dict[str, str]], version: str = "v1", db_path=None) -> int:
    rows = []
    for e in entries:
        rows.append({
            "id": e["id"], "categorie": e["categorie"], "cle": e["cle"],
            "contenu": e["contenu"], "version": e.get("version", version),
            "source": e.get("source", "A4"), "maj_le": _now(),
        })
    df = pd.DataFrame(rows, columns=COLUMNS)
    return db.write_table(schema, "semantique", df, db_path=db_path)


def promote(db_path=None) -> int:
    if not db.table_exists("rag_staging", "semantique", db_path):
        return 0
    df = db.query("SELECT * FROM rag_staging.semantique", db_path=db_path)
    return db.write_table("rag", "semantique", df, db_path=db_path)


def get(cle: str, db_path=None) -> str | None:
    if not db.table_exists("rag", "semantique", db_path):
        return None
    val = db.scalar("SELECT contenu FROM rag.semantique WHERE cle=? LIMIT 1", [cle], db_path)
    return str(val) if val is not None else None


def search(query_text: str, limit: int = 5, db_path=None) -> list[dict[str, Any]]:
    """Deterministic keyword retrieval over the semantic table (metadata only)."""
    if not db.table_exists("rag", "semantique", db_path):
        return []
    df = db.query("SELECT * FROM rag.semantique", db_path=db_path)
    tokens = {t.lower() for t in query_text.replace("_", " ").split() if len(t) > 2}
    scored = []
    for _, row in df.iterrows():
        hay = f"{row['cle']} {row['categorie']} {row['contenu']}".lower()
        score = sum(1 for t in tokens if t in hay)
        if score:
            scored.append((score, row.to_dict()))
    scored.sort(key=lambda x: (-x[0], x[1]["id"]))
    return [r for _, r in scored[:limit]]
