"""Append-only hash-chained audit log (ET3) and agent exchange journal."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import config
from . import db


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _canonical(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":"))


def sha256_obj(obj: Any) -> str:
    return hashlib.sha256(_canonical(obj).encode("utf-8")).hexdigest()


def append_jsonl(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")


def _last_hash(db_path: Path | str | None = None) -> str:
    if db.table_exists("audit", "journal", db_path):
        val = db.scalar("SELECT hash FROM audit.journal ORDER BY seq DESC LIMIT 1", db_path=db_path)
        if val:
            return str(val)
    return "GENESIS"


def log_event(
    *,
    run_id: str,
    agent_id: str,
    version_prompt: str,
    etape: str,
    entree: Any,
    sortie: Any,
    statut: str = "OK",
    message: str = "",
    validateur_humain: str | None = None,
    db_path: Path | str | None = None,
) -> dict[str, Any]:
    """Append an event to both the DuckDB audit table and the JSONL file."""
    prev = _last_hash(db_path)
    seq = 0
    if db.table_exists("audit", "journal", db_path):
        seq = int(db.scalar("SELECT COALESCE(MAX(seq),0) FROM audit.journal", db_path=db_path) or 0)
    record = {
        "seq": seq + 1,
        "run_id": run_id,
        "timestamp": _now(),
        "agent_id": agent_id,
        "version_prompt": version_prompt,
        "etape": etape,
        "hash_entree": sha256_obj(entree),
        "hash_sortie": sha256_obj(sortie),
        "statut": statut,
        "validateur_humain": validateur_humain,
        "message": message,
        "prev_hash": prev,
    }
    record["hash"] = hashlib.sha256((prev + _canonical({k: v for k, v in record.items() if k != "hash"})).encode("utf-8")).hexdigest()

    con = db.connect(db_path)
    try:
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS audit.journal (
                seq BIGINT, run_id VARCHAR, timestamp VARCHAR, agent_id VARCHAR,
                version_prompt VARCHAR, etape VARCHAR, hash_entree VARCHAR,
                hash_sortie VARCHAR, statut VARCHAR, validateur_humain VARCHAR,
                message VARCHAR, prev_hash VARCHAR, hash VARCHAR
            )
            """
        )
        con.execute(
            "INSERT INTO audit.journal VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                record["seq"], record["run_id"], record["timestamp"], record["agent_id"],
                record["version_prompt"], record["etape"], record["hash_entree"],
                record["hash_sortie"], record["statut"], record["validateur_humain"],
                record["message"], record["prev_hash"], record["hash"],
            ],
        )
    finally:
        con.close()

    append_jsonl(config.AUDIT_JSONL, record)
    return record


def log_exchange(
    *,
    run_id: str,
    agent_id: str,
    version_prompt: str,
    provider: str,
    model: str,
    system_prompt: str,
    user_prompt: str,
    response: str | None,
    used_llm: bool,
    error: str | None = None,
) -> None:
    record = {
        "run_id": run_id,
        "timestamp": _now(),
        "agent_id": agent_id,
        "version_prompt": version_prompt,
        "provider": provider,
        "model": model,
        "used_llm": used_llm,
        "prompt_hash": hashlib.sha256((system_prompt + user_prompt).encode("utf-8")).hexdigest(),
        "response_hash": hashlib.sha256((response or "").encode("utf-8")).hexdigest(),
        "system_prompt": system_prompt,
        "user_prompt": user_prompt,
        "response": response,
        "error": error,
    }
    append_jsonl(config.EXCHANGES_JSONL, record)


def verify_chain(db_path: Path | str | None = None) -> dict[str, Any]:
    """Recompute the whole hash chain and report any break."""
    con = db.connect(db_path)
    try:
        df = con.execute("SELECT * FROM audit.journal ORDER BY seq").fetch_df()
    finally:
        con.close()
    if df.empty:
        return {"events": 0, "valide": True, "rupture_seq": None}
    import math

    def _clean(v: Any) -> Any:
        if v is None:
            return None
        if isinstance(v, float) and math.isnan(v):
            return None
        if isinstance(v, (int, float, str)):
            return v
        return str(v)

    prev = "GENESIS"
    for _, row in df.iterrows():
        rec = {
            "seq": int(row["seq"]), "run_id": _clean(row["run_id"]), "timestamp": _clean(row["timestamp"]),
            "agent_id": _clean(row["agent_id"]), "version_prompt": _clean(row["version_prompt"]),
            "etape": _clean(row["etape"]), "hash_entree": _clean(row["hash_entree"]),
            "hash_sortie": _clean(row["hash_sortie"]), "statut": _clean(row["statut"]),
            "validateur_humain": _clean(row["validateur_humain"]), "message": _clean(row["message"]),
            "prev_hash": _clean(row["prev_hash"]),
        }
        if row["prev_hash"] != prev:
            return {"events": len(df), "valide": False, "rupture_seq": int(row["seq"]), "cause": "prev_hash"}
        recomputed = hashlib.sha256((prev + _canonical(rec)).encode("utf-8")).hexdigest()
        if recomputed != row["hash"]:
            return {"events": len(df), "valide": False, "rupture_seq": int(row["seq"]), "cause": "hash"}
        prev = row["hash"]
    return {"events": len(df), "valide": True, "rupture_seq": None}
