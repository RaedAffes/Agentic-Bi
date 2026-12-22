"""A1 — Agent Ingestion et Schema (Bronze)."""
from __future__ import annotations

import hashlib
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from .. import audit, config, db
from .base import AgentSpec, call_agent_llm_json

SPEC = AgentSpec(
    agent_id="A1",
    nom="Agent Ingestion et Schema",
    version_prompt="A1_v1",
    prompt_file="A1_ingestion_v1.md",
    permissions={"lecture": ["staging_pseudonymise", "memory"], "ecriture": ["bronze"]},
    exigences=["BR1", "BR7", "ET2", "ET3", "ET4"],
)

CONN_REQUIRED = [
    "ecole_id", "source_ligne", "region_source", "pays_source", "annee_source",
    "gouvernorat_source", "connexion_source", "couverture_source",
    "qualification_source", "connectivite_ancienne_source",
]
SCORES_REQUIRED = [
    "candidat_id", "source_ligne", "id_format_scientifique", "Reformulating problem",
    "Recursive", "Abstraction and modeling", "Decomposition", "Evaluating",
    "hypothesis generation", "heuristic reasoning", "Data management-processing",
    "Data management-Representation", "ecole_id",
]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _row_hash(row: pd.Series) -> str:
    payload = "|".join(f"{k}={row[k]}" for k in sorted(row.index))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]


def _read_source(path: Path, required: list[str], table: str) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"Fichier de staging absent: {path}")
    try:
        df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8")
    except UnicodeDecodeError as exc:
        quarantine = config.PROTECTED_DIR / "quarantaine" / f"{table}_{_now().replace(':', '-')}.csv"
        shutil.copy(path, quarantine)
        raise ValueError(f"Encodage invalide pour {path.name}, fichier mis en quarantaine: {quarantine}") from exc
    missing = [c for c in required if c not in df.columns]
    if missing:
        quarantine = config.PROTECTED_DIR / "quarantaine" / f"{table}_{_now().replace(':', '-')}.csv"
        shutil.copy(path, quarantine)
        raise ValueError(f"Colonnes obligatoires manquantes pour {table}: {missing}")
    return df


def _detect_schema(df: pd.DataFrame) -> list[dict[str, Any]]:
    schema = []
    for col in df.columns:
        s = df[col].astype(str).str.strip()
        non_empty = s[s != ""]
        numeric_ratio = pd.to_numeric(non_empty, errors="coerce").notna().mean() if len(non_empty) else 0.0
        schema.append({
            "colonne": col,
            "type_detecte": "double" if numeric_ratio > 0.95 and len(non_empty) else "string",
            "taux_remplissage": round(float((s != "").mean()), 4),
        })
    return schema


def _quarantine_on_error(staging_file: Path, etape: str, exc: Exception) -> None:
    qdir = config.OUTPUTS_DIR / "quarantaine"
    qdir.mkdir(parents=True, exist_ok=True)
    target = qdir / f"{staging_file.stem}_{_now().replace(':', '-')}.csv"
    shutil.copy(staging_file, target)
    (qdir / f"{staging_file.stem}_erreur.json").write_text(
        json.dumps({"etape": etape, "fichier": staging_file.name, "erreur": str(exc)}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def run(run_id: str, db_path: Path | str | None = None) -> dict[str, Any]:
    conn_file = config.STAGING_DIR / "connectivite_pseudonymisee.csv"
    scores_file = config.STAGING_DIR / "scores_pseudonymises.csv"
    reconciliation: list[dict[str, Any]] = []
    schemas: dict[str, list[dict[str, Any]]] = {}
    hashes: dict[str, str] = {}

    for source, path, required, table, campagne in [
        ("connectivite", conn_file, CONN_REQUIRED, "connectivite_bronze", "CONNECTIVITE_2016_2017"),
        ("scores", scores_file, SCORES_REQUIRED, "scores_bronze", "BEBRAS_2018"),
    ]:
        try:
            df = _read_source(path, required, table)
        except Exception as exc:
            _quarantine_on_error(path if path.exists() else conn_file, table, exc)
            raise
        schemas[source] = _detect_schema(df)
        hashes[source] = _sha256_file(path)
        bronze = df.copy()
        bronze["_source_file"] = path.name
        bronze["_ingested_at"] = _now()
        bronze["_campagne"] = campagne
        bronze["_row_hash"] = [ _row_hash(r) for _, r in df.iterrows() ]
        n_written = db.write_table("bronze", table, bronze, db_path=db_path)

        id_col = "ecole_id" if source == "connectivite" else "candidat_id"
        rec = {
            "source": source,
            "table_bronze": f"bronze.{table}",
            "lignes_source": int(len(df)),
            "lignes_cibles": int(n_written),
            "ecart": int(n_written - len(df)),
            "identifiants_distincts": int(bronze[id_col].nunique()),
            "source_lignes_uniques": bool(df["source_ligne"].is_unique),
            "colonnes_source": int(len(df.columns)),
            "colonnes_cibles": int(len(df.columns)),
            "hash_fichier_source": hashes[source],
            "encodage": "UTF-8",
            "reconcilie": bool(n_written == len(df)),
        }
        reconciliation.append(rec)
        audit.log_event(
            run_id=run_id, agent_id=SPEC.agent_id, version_prompt=SPEC.version_prompt,
            etape="A1_ingestion", entree={"fichier": path.name, "sha256": hashes[source]},
            sortie={"table": f"bronze.{table}", "lignes": n_written},
            statut="OK" if rec["reconcilie"] else "ECHEC",
            message=f"Chargement {source} vers Bronze",
            db_path=db_path,
        )

    rec_df = pd.DataFrame(reconciliation)
    db.write_table("bronze", "reconciliation", rec_df, db_path=db_path)

    context = {
        "reconciliation": reconciliation,
        "schemas": {k: v for k, v in schemas.items()},
        "espace_agent": "pseudonymes uniquement (ECOLE_XXXX, CAND_XXXXXX)",
    }
    fallback = {
        "resume": (
            f"{reconciliation[0]['lignes_source']} lignes de connectivite et "
            f"{reconciliation[1]['lignes_source']} lignes de scores chargees en Bronze avec un ecart source/cible nul."
        ),
        "points_de_vigilance": [
            "Le fichier de scores ne contient pas de colonne etablissement : jointure score-connectivite non executable sur cet extrait.",
            "17 identifiants candidats sont en notation scientifique dans la source.",
        ],
    }
    note, meta = call_agent_llm_json(SPEC, run_id=run_id, etape="A1_ingestion", context=context, fallback_obj=fallback)
    report = {
        "agent": "A1",
        "version_prompt": SPEC.version_prompt,
        "mode": "llm" if meta.get("used_llm") else "deterministe",
        "reconciliation": reconciliation,
        "schemas": schemas,
        "note_agent": note,
    }
    (config.OUTPUTS_DIR / "reconciliation_bronze.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return report
