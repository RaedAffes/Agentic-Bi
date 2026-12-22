"""A3 — Agent Experimentation et Imputation ML (Silver impute + Scenario A)."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from .. import audit, config, db, imputation, memory
from .base import AgentSpec, call_agent_llm_json

SPEC = AgentSpec(
    agent_id="A3",
    nom="Agent Experimentation et Imputation ML",
    version_prompt="A3_v1",
    prompt_file="A3_imputation_v1.md",
    permissions={"lecture": ["silver_propre", "rag", "memory"], "ecriture": ["silver_impute", "meta_lots"]},
    exigences=["BR2", "BR8", "ScenA", "ET2", "ET3", "ET4", "ET5"],
)

BATCH_SIZE = 2000


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _completed_lots(run_id: str, etape: str, db_path=None) -> set[int]:
    if not db.table_exists("meta", "lots", db_path):
        return set()
    df = db.query("SELECT lot FROM meta.lots WHERE run_id=? AND etape=?", [run_id, etape], db_path)
    return {int(x) for x in df["lot"].tolist()}


def _mark_lot(run_id: str, etape: str, lot: int, nb_lignes: int, db_path=None) -> None:
    con = db.connect(db_path)
    try:
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS meta.lots (
                run_id VARCHAR, etape VARCHAR, lot INTEGER, nb_lignes INTEGER, termine_le VARCHAR
            )
            """
        )
        exists = con.execute(
            "SELECT COUNT(*) FROM meta.lots WHERE run_id=? AND etape=? AND lot=?",
            [run_id, etape, lot],
        ).fetchone()[0]
        if not exists:
            con.execute("INSERT INTO meta.lots VALUES (?,?,?,?,?)", [run_id, etape, lot, nb_lignes, _now()])
    finally:
        con.close()


def _replace_lot_batch(table: str, lot_df: pd.DataFrame, db_path=None) -> None:
    con = db.connect(db_path)
    try:
        con.register("_lot_in", lot_df)
        con.execute(f"DELETE FROM silver.{table} WHERE candidat_id IN (SELECT candidat_id FROM _lot_in)")
        con.execute(f"INSERT INTO silver.{table} SELECT * FROM _lot_in")
        con.unregister("_lot_in")
    finally:
        con.close()


def write_scores_in_batches(
    run_id: str,
    scores_df: pd.DataFrame,
    fail_after_lot: int | None = None,
    db_path: Path | str | None = None,
) -> dict[str, Any]:
    """Idempotent batch loader with checkpoint per lot (ET4)."""
    n = len(scores_df)
    n_lots = max(1, (n + BATCH_SIZE - 1) // BATCH_SIZE)
    done = _completed_lots(run_id, "A3_scores", db_path)
    if not done or 0 not in done:
        if db.table_exists("silver", "scores_imputes", db_path):
            db.drop_table("silver", "scores_imputes", db_path)
    written = 0
    resumed_from = 0
    for lot in range(n_lots):
        if lot in done:
            resumed_from += 1
            continue
        lot_df = scores_df.iloc[lot * BATCH_SIZE:(lot + 1) * BATCH_SIZE].copy()
        if not db.table_exists("silver", "scores_imputes", db_path):
            db.write_table("silver", "scores_imputes", lot_df, db_path=db_path)
        else:
            _replace_lot_batch("scores_imputes", lot_df, db_path)
        _mark_lot(run_id, "A3_scores", lot, len(lot_df), db_path)
        written += len(lot_df)
        if fail_after_lot is not None and lot == fail_after_lot:
            raise RuntimeError(f"Panne simulee A3 apres le lot {lot} (lots deja valides: {sorted(done | {lot})})")
    return {"lots_total": n_lots, "lots_deja_valides": resumed_from, "lignes_ecrites": written, "lignes_table": int(db.scalar("SELECT COUNT(*) FROM silver.scores_imputes", db_path=db_path) or 0)}


def preview(run_id: str, db_path: Path | str | None = None) -> dict[str, Any]:
    scores = db.query("SELECT * FROM silver.scores_propres", db_path=db_path)
    conn = db.query("SELECT * FROM silver.connectivite_propre", db_path=db_path)
    num_exp = imputation.run_numeric_experiment(scores)
    cat_exp = imputation.run_categorical_experiment(conn)
    scenario_a = {
        "agent": "A3",
        "run_id": run_id,
        "version_prompt": SPEC.version_prompt,
        "date": _now(),
        "numerique": num_exp,
        "categoriel": cat_exp,
    }
    (config.OUTPUTS_DIR / "scenario_a_metrics.json").write_text(
        json.dumps(scenario_a, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )
    audit.log_event(
        run_id=run_id, agent_id=SPEC.agent_id, version_prompt=SPEC.version_prompt,
        etape="A3_experiment",
        entree={"scores": len(scores), "connectivite": len(conn)},
        sortie={"strategies_proposees": cat_exp["strategie_par_colonne"]},
        statut="OK", message="Rapport de simulation H2 prêt; aucune imputation de production effectuée.",
        db_path=db_path,
    )
    return {
        "strategies_proposees": cat_exp["strategie_par_colonne"],
        "metriques_categorielles": cat_exp["resultats"],
        "metriques_numeriques": num_exp["resultats"],
        "rapport": str(config.OUTPUTS_DIR / "scenario_a_metrics.json"),
    }


def run(run_id: str, fail_after_lot: int | None = None, db_path: Path | str | None = None) -> dict[str, Any]:
    scores = db.query("SELECT * FROM silver.scores_propres", db_path=db_path)
    conn = db.query("SELECT * FROM silver.connectivite_propre", db_path=db_path)
    metrics_path = config.OUTPUTS_DIR / "scenario_a_metrics.json"
    if not metrics_path.is_file():
        raise FileNotFoundError("Le rapport d’expérimentation A3 est requis avant H2.")
    scenario_a = json.loads(metrics_path.read_text(encoding="utf-8"))
    if scenario_a.get("run_id") != run_id:
        raise ValueError("Le rapport d’expérimentation A3 ne correspond pas au run courant.")
    num_exp = scenario_a["numerique"]
    cat_exp = scenario_a["categoriel"]

    # ---- Production: scores unchanged (keep NULL, never impute student scores) ----
    scores_imp = scores.copy()
    scores_imp["est_impute"] = False
    scores_imp["methode_imputation"] = "aucune"
    scores_imp["score_confiance"] = 1.0
    batch_info = write_scores_in_batches(run_id, scores_imp, fail_after_lot=fail_after_lot, db_path=db_path)

    # ---- Production: categorical imputation on real missing values ----
    strategy = cat_exp["strategie_par_colonne"]
    conn_imp, imp_details = imputation.apply_production_imputation(conn, strategy)
    db.write_table("silver", "connectivite_imputee", conn_imp, db_path=db_path)

    # BR3 conformity after imputation
    check = conn_imp[conn_imp["etat_connectivite"].notna()]
    conformite = float((check["etat_connectivite"].isin(["bonne", "mauvaise"])).mean()) if len(check) else 1.0
    if len(check) != len(conn_imp):
        raise AssertionError("Des lignes sans etat_connectivite subsistent apres imputation")
    if conformite < 1.0:
        raise AssertionError("BR3 non conforme apres imputation")

    strategy_report = {
        "strategie_numerique_par_colonne": num_exp["strategie_par_colonne"],
        "strategie_categorielle_par_colonne": strategy,
        "strategie_scores_production": "conserve_null",
        "imputation_reelle": imp_details,
        "lots_scores": batch_info,
        "conformite_br3_apres_imputation": conformite,
    }
    (config.OUTPUTS_DIR / "scenario_a_strategy.json").write_text(
        json.dumps(strategy_report, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )

    report = {
        "agent": "A3",
        "version_prompt": SPEC.version_prompt,
        "scenario_a_fichier": "outputs/scenario_a_metrics.json",
        "strategie_fichier": "outputs/scenario_a_strategy.json",
        **strategy_report,
        "corrections_memoire_consultees": [c["id"] for c in memory.validated_corrections(db_path=db_path)],
    }

    context = {
        "n_scores": int(len(scores_imp)),
        "n_connectivite": int(len(conn_imp)),
        "strategie_categorielle": strategy,
        "imputation_reelle": imp_details,
        "metriques_numeriques_15pct": {
            m: num_exp["resultats"]["15pct"][m]["global"] for m in num_exp["parametres"]["methodes"]
        },
        "metriques_categorielles_15pct": {
            t: {m: {k: v for k, v in cat_exp["resultats"][t]["15pct"][m].items() if k != "exemples_predictions"} for m in cat_exp["parametres"]["methodes"]}
            for t in ("couverture_internet", "qualification")
        },
    }
    fallback = {
        "resume": (
            f"Experience Scenario A terminee (seed={config.SEED}). "
            f"Strategie categorielle retenue: couverture={strategy['couverture_internet']}, qualification={strategy['qualification']}. "
            f"{imp_details.get('lignes_imputees', 0)} lignes de connectivite imputees et tracees; "
            "aucun score d'eleve n'est impute en production."
        ),
        "strategie_proposee": strategy,
        "avertissements": [
            "Les scores individuels restent NULL en cas de valeur hors plage (pas d'imputation).",
            "L'echantillon categoriel complet est petit (182 lignes): les metriques sont indicatives.",
        ],
    }
    note, meta = call_agent_llm_json(SPEC, run_id=run_id, etape="A3_imputation", context=context, fallback_obj=fallback)
    report["note_agent"] = note
    report["mode"] = "llm" if meta.get("used_llm") else "deterministe"
    (config.OUTPUTS_DIR / "scenario_a_strategy.json").write_text(
        json.dumps({**strategy_report, "note_agent": note, "mode": report["mode"]}, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )

    audit.log_event(
        run_id=run_id, agent_id=SPEC.agent_id, version_prompt=SPEC.version_prompt,
        etape="A3_imputation",
        entree={"scores": len(scores), "connectivite": len(conn), "strategie": strategy},
        sortie={"scores_imputes": batch_info["lignes_table"], "connectivite_imputee": len(conn_imp), "lignes_imputees": imp_details.get("lignes_imputees")},
        statut="OK", message="Scenario A + imputation categorielle tracee", db_path=db_path,
    )
    return report
