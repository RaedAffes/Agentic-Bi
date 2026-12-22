"""Deterministic LangGraph workflow with database-backed step checkpoints.

Responsibilities:
  * execute the SAS + 7 agents in order
  * stop at human gates H1, H2, H3 (and HM for error-memory promotion)
  * persist step state for resume after failure (ET4)
  * support controlled failure injection for the ET4 demonstration
  * append every step to the hash-chained audit log (ET3)
"""
from __future__ import annotations

import json
import secrets
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, TypedDict

from langgraph.graph import END, START, StateGraph
from . import audit, benchmark, config, db, memory, rag, sas
from .agents import (
    a1_ingestion, a2_quality, a3_imputation, a4_gold_dax, a5_analyst, a6_auditeur,
    a7_powerbi,
)

STEPS = [
    "sas", "A1_ingestion", "H1", "A2_qualite", "A3_experiment", "H2",
    "A3_imputation", "A4_gold_dax", "H3", "A5_analyste", "export_powerbi",
    "A7_powerbi", "A6_auditeur", "HM",
]
GATES = {"H1", "H2", "H3", "HM"}
GATE_DESCRIPTIONS = {
    "H1": "Valider le schema Bronze, les comptages et les anomalies connues (active les corrections memoire de reference).",
    "H2": "Autoriser l'imputation massive des donnees de connectivite dans Silver.",
    "H3": "Valider la publication finale Gold, les mesures DAX et la base semantique RAG.",
    "HM": "Approuver la promotion des corrections proposees dans la memoire d'erreurs.",
}
AUTO_VALIDATOR = "auto-approbation_demo (a revalider par un humain en production)"


class PipelineState(TypedDict):
    run_id: str
    db_path: str
    auto_approve: bool
    inject_failure: str | None
    approve_fn: Callable[[str], tuple[bool, str, str]] | None
    use_llm: bool
    summary: dict[str, Any]
    stop: bool


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _ensure_state(db_path=None) -> None:
    con = db.connect(db_path)
    try:
        con.execute("""
            CREATE TABLE IF NOT EXISTS meta.runs (
                run_id VARCHAR PRIMARY KEY, started_at VARCHAR, updated_at VARCHAR,
                statut VARCHAR, current_step VARCHAR
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS meta.steps (
                run_id VARCHAR, step VARCHAR, statut VARCHAR, started_at VARCHAR,
                ended_at VARCHAR, message VARCHAR, PRIMARY KEY (run_id, step)
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS meta.gates (
                run_id VARCHAR, gate VARCHAR, statut VARCHAR, validateur VARCHAR,
                commentaire VARCHAR, timestamp VARCHAR, PRIMARY KEY (run_id, gate)
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS meta.injections (
                run_id VARCHAR, step VARCHAR, consumed_at VARCHAR, PRIMARY KEY (run_id, step)
            )
        """)
    finally:
        con.close()


def new_run_id() -> str:
    return f"run_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{secrets.token_hex(2)}"


def _run_exists(run_id: str, db_path=None) -> bool:
    return bool(db.scalar("SELECT COUNT(*) FROM meta.runs WHERE run_id=?", [run_id], db_path))


def _step_status(run_id: str, step: str, db_path=None) -> str | None:
    val = db.scalar("SELECT statut FROM meta.steps WHERE run_id=? AND step=?", [run_id, step], db_path)
    return str(val) if val is not None else None


def _set_run(run_id: str, statut: str, current_step: str | None, db_path=None, create: bool = False) -> None:
    if create or not _run_exists(run_id, db_path):
        db.execute(
            "INSERT INTO meta.runs VALUES (?,?,?,?,?)",
            [run_id, _now(), _now(), statut, current_step], db_path,
        )
    else:
        db.execute(
            "UPDATE meta.runs SET statut=?, current_step=?, updated_at=? WHERE run_id=?",
            [statut, current_step, _now(), run_id], db_path,
        )


def _mark_step(run_id: str, step: str, statut: str, message: str = "", details: dict | None = None, db_path=None) -> None:
    exists = bool(db.scalar("SELECT COUNT(*) FROM meta.steps WHERE run_id=? AND step=?", [run_id, step], db_path))
    if exists:
        db.execute(
            "UPDATE meta.steps SET statut=?, ended_at=?, message=? WHERE run_id=? AND step=?",
            [statut, _now(), message[:1000], run_id, step], db_path,
        )
    else:
        db.execute(
            "INSERT INTO meta.steps VALUES (?,?,?,?,?,?)",
            [run_id, step, statut, _now(), _now() if statut != "EN_COURS" else None, message[:1000]], db_path,
        )


def _gate_record(run_id: str, gate: str, db_path=None) -> dict[str, Any] | None:
    if not db.table_exists("meta", "gates", db_path):
        return None
    df = db.query("SELECT * FROM meta.gates WHERE run_id=? AND gate=?", [run_id, gate], db_path)
    return None if df.empty else df.iloc[0].to_dict()


def record_gate_decision(run_id: str, gate: str, statut: str, validateur: str, commentaire: str = "", db_path=None) -> None:
    _ensure_state(db_path)
    exists = _gate_record(run_id, gate, db_path) is not None
    if exists:
        db.execute(
            "UPDATE meta.gates SET statut=?, validateur=?, commentaire=?, timestamp=? WHERE run_id=? AND gate=?",
            [statut, validateur, commentaire, _now(), run_id, gate], db_path,
        )
    else:
        db.execute(
            "INSERT INTO meta.gates VALUES (?,?,?,?,?,?)",
            [run_id, gate, statut, validateur, commentaire, _now()], db_path,
        )


def _consume_injection(run_id: str, step: str, db_path=None) -> bool:
    exists = bool(db.scalar("SELECT COUNT(*) FROM meta.injections WHERE run_id=? AND step=?", [run_id, step], db_path))
    if exists:
        return False
    db.execute("INSERT INTO meta.injections VALUES (?,?,?)", [run_id, step, _now()], db_path)
    return True


def export_powerbi(db_path=None) -> dict[str, Any]:
    """Export Gold tables (pseudonymised) to CSV for Power BI import."""
    export_dir = config.OUTPUTS_DIR / "powerbi_export"
    export_dir.mkdir(parents=True, exist_ok=True)
    tables = db.list_tables("gold", db_path)
    model = {"tables": [], "k_anonymat": config.K_ANON, "genere_le": _now(), "source": "gold"}
    for t in tables:
        df = db.query(f"SELECT * FROM gold.{t}", db_path=db_path)
        df.to_csv(export_dir / f"{t}.csv", index=False, encoding="utf-8")
        model["tables"].append({"nom": t, "lignes": int(len(df)), "colonnes": list(df.columns)})
    kpi_path = config.OUTPUTS_DIR / "kpi_reference.json"
    if kpi_path.exists():
        model["kpi_reference"] = json.loads(kpi_path.read_text(encoding="utf-8")).get("kpis", {})
    (export_dir / "_model.json").write_text(json.dumps(model, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return {"dossier": str(export_dir), "tables_exportees": len(tables), "lignes": {t["nom"]: t["lignes"] for t in model["tables"]}}


def _gate_action(run_id: str, gate: str, validateur: str, commentaire: str, db_path=None) -> dict[str, Any]:
    action: dict[str, Any] = {"gate": gate, "validateur": validateur}
    if gate == "H1":
        added = memory.seed_reference_corrections(validateur, db_path=db_path)
        action["corrections_reference_validees"] = added
    elif gate == "H3":
        promoted = []
        for t in db.list_tables("gold_staging", db_path):
            db.execute(f"CREATE OR REPLACE TABLE gold.{t} AS SELECT * FROM gold_staging.{t}", db_path=db_path)
            promoted.append(t)
        rag_n = rag.promote(db_path=db_path)
        action["tables_gold_publiees"] = promoted
        action["entrees_rag_publiees"] = rag_n
    elif gate == "HM":
        promoted = memory.promote_pending(validateur, db_path=db_path)
        action["corrections_memoire_promues"] = promoted
    return action


def _execute_step(run_id: str, step: str, inject_failure: str | None, db_path=None, use_llm: bool = True) -> dict[str, Any]:
    if step == "sas":
        return sas.run_sas(run_id, db_path=db_path)
    if step == "A1_ingestion":
        return a1_ingestion.run(run_id, db_path=db_path)
    if step == "A2_qualite":
        return a2_quality.run(run_id, db_path=db_path)
    if step == "A3_experiment":
        return a3_imputation.preview(run_id, db_path=db_path)
    if step == "A3_imputation":
        fail_after = None
        if inject_failure == "A3_mid" and _consume_injection(run_id, "A3_mid", db_path):
            fail_after = 0
        return a3_imputation.run(run_id, fail_after_lot=fail_after, db_path=db_path)
    if step == "A4_gold_dax":
        return a4_gold_dax.run(run_id, db_path=db_path)
    if step == "A5_analyste":
        rt = a5_analyst.run_red_team(run_id, db_path=db_path)
        bm = benchmark.run_benchmark(run_id, db_path=db_path, use_llm=use_llm)
        return {
            "red_team_tous_conformes": rt["tous_conformes"],
            "benchmark": {k: bm[k] for k in ("nb_questions", "repartition_verdicts", "taux_correct", "profils_couverts", "objectif_90pct_correct")},
        }
    if step == "A6_auditeur":
        return a6_auditeur.run(run_id, db_path=db_path)
    if step == "export_powerbi":
        return export_powerbi(db_path=db_path)
    if step == "A7_powerbi":
        return a7_powerbi.run(run_id)
    raise ValueError(f"Etape inconnue: {step}")


def _pipeline_step_node(step: str):
    def execute(state: PipelineState) -> dict[str, Any]:
        run_id = state["run_id"]
        db_path = state["db_path"]
        summary = {**state["summary"], "steps": dict(state["summary"]["steps"])}

        if step in GATES:
            gate = _gate_record(run_id, step, db_path)
            approved = gate is not None and gate["statut"] == "APPROUVE"
            rejected = gate is not None and gate["statut"] == "REJETE"
            redo = gate is not None and gate["statut"] == "REFAIRE"
            if rejected:
                _set_run(run_id, "REJETE", step, db_path)
                audit.log_event(
                    run_id=run_id, agent_id="HUMAIN", version_prompt="gate_v1",
                    etape=step, entree={"gate": step, "description": GATE_DESCRIPTIONS[step]},
                    sortie={"gate": step, "decision": "REJETE"},
                    statut="REJETE", validateur_humain=gate["validateur"],
                    message=f"Porte {step} rejetee", db_path=db_path,
                )
                _mark_step(run_id, step, "REJETE", f"Porte {step} rejetee", db_path=db_path)
                summary["steps"][step] = {
                    "statut": "REJETE", "validateur": gate["validateur"],
                }
                summary.update({"statut": "REJETE", "gate": step, "message": f"Porte {step} rejetee: {gate['commentaire']}"})
                return {"summary": summary, "stop": True}
            if redo:
                _set_run(run_id, "EN_ATTENTE_VALIDATION", step, db_path)
                _mark_step(run_id, step, "EN_ATTENTE_VALIDATION", f"Porte {step} en attente après la relance de l’étape précédente.", db_path=db_path)
                summary["steps"][step] = {"statut": "EN_ATTENTE_VALIDATION", "decision": "REFAIRE"}
                summary.update({
                    "statut": "EN_ATTENTE_VALIDATION", "gate": step,
                    "message": f"Étape précédente relancée ; validation requise pour {step}.",
                })
                return {"summary": summary, "stop": True}
            if not approved:
                if state["auto_approve"]:
                    record_gate_decision(run_id, step, "APPROUVE", AUTO_VALIDATOR, "auto-approbation CLI --auto-approve", db_path)
                elif state["approve_fn"] is not None:
                    ok, validator, comment = state["approve_fn"](step)
                    if not ok:
                        record_gate_decision(run_id, step, "REJETE", validator, comment, db_path)
                        _set_run(run_id, "REJETE", step, db_path)
                        summary.update({"statut": "REJETE", "gate": step})
                        return {"summary": summary, "stop": True}
                    record_gate_decision(run_id, step, "APPROUVE", validator, comment, db_path)
                else:
                    _set_run(run_id, "EN_ATTENTE_VALIDATION", step, db_path)
                    summary.update({
                        "statut": "EN_ATTENTE_VALIDATION", "gate": step,
                        "message": f"Validation humaine requise pour {step}: {GATE_DESCRIPTIONS[step]}",
                        "commande": f"python -m agentic_bi approve --run-id {run_id} --gate {step} --validateur \"<nom>\"",
                    })
                    return {"summary": summary, "stop": True}
                gate = _gate_record(run_id, step, db_path)
            validator = gate["validateur"] if gate else AUTO_VALIDATOR
            action = _gate_action(run_id, step, validator, gate["commentaire"] if gate else "", db_path)
            audit.log_event(
                run_id=run_id, agent_id="HUMAIN", version_prompt="gate_v1", etape=step,
                entree={"gate": step, "description": GATE_DESCRIPTIONS[step]},
                sortie=action, statut="APPROUVE", validateur_humain=validator,
                message=f"Porte {step} approuvee", db_path=db_path,
            )
            _mark_step(run_id, step, "TERMINE", f"Porte {step} approuvee par {validator}", action, db_path)
            summary["steps"][step] = {"statut": "TERMINE", "action": action, "validateur": validator}
            return {"summary": summary, "stop": False}

        if _step_status(run_id, step, db_path) == "TERMINE":
            summary["steps"][step] = {"statut": "TERMINE", "reprise": "ignore (checkpoint)"}
            return {"summary": summary, "stop": False}

        if state["inject_failure"] == step and _consume_injection(run_id, step, db_path):
            message = f"Panne simulee injectee a l'etape {step}"
            _mark_step(run_id, step, "ECHEC", message, db_path=db_path)
            _set_run(run_id, "ECHEC", step, db_path)
            audit.log_event(
                run_id=run_id, agent_id="ORCHESTRATEUR", version_prompt="orch_v1", etape=step,
                entree={"run_id": run_id, "injection": step}, sortie={"statut": "ECHEC"},
                statut="ECHEC", message=message, db_path=db_path,
            )
            raise RuntimeError(f"{message}. Reprendre avec: python -m agentic_bi resume --run-id {run_id} --auto-approve")

        _mark_step(run_id, step, "EN_COURS", "", db_path=db_path)
        _set_run(run_id, "EN_COURS", step, db_path)
        try:
            result = _execute_step(
                run_id, step, state["inject_failure"], db_path=db_path, use_llm=state["use_llm"],
            )
            if step == "A6_auditeur" and isinstance(result, dict) and result.get("verdict_global") != "conforme":
                failed = [check["verification"] for check in result.get("verifications", []) if not check.get("ok")]
                raise RuntimeError(f"Audit A6 non conforme: {failed}")
        except Exception as exc:
            _mark_step(run_id, step, "ECHEC", str(exc), db_path=db_path)
            _set_run(run_id, "ECHEC", step, db_path)
            audit.log_event(
                run_id=run_id, agent_id="ORCHESTRATEUR", version_prompt="orch_v1", etape=step,
                entree={"run_id": run_id}, sortie={"erreur": str(exc)}, statut="ECHEC",
                message=str(exc)[:500], db_path=db_path,
            )
            raise
        _mark_step(run_id, step, "TERMINE", "OK", result, db_path)
        audit.log_event(
            run_id=run_id, agent_id="ORCHESTRATEUR", version_prompt="orch_v1", etape=step,
            entree={"run_id": run_id, "step": step}, sortie={"statut": "TERMINE"},
            statut="OK", message=f"Etape {step} terminee", db_path=db_path,
        )
        brief = result
        if step == "A5_analyste":
            brief = {"red_team_tous_conformes": result.get("red_team_tous_conformes"), "benchmark": result.get("benchmark")}
        elif isinstance(result, dict):
            brief = {key: value for key, value in result.items() if key not in ("kpi_reference", "verifications_manuelles")}
        summary["steps"][step] = {"statut": "TERMINE", "resultat": brief}
        return {"summary": summary, "stop": False}

    return execute


def _route_pipeline(state: PipelineState) -> str:
    return "stop" if state["stop"] else "continue"


def _finish_pipeline(state: PipelineState) -> dict[str, Any]:
    _set_run(state["run_id"], "TERMINE", None, state["db_path"])
    return {"summary": {**state["summary"], "statut": "TERMINE"}, "stop": True}


def _build_pipeline_graph():
    graph = StateGraph(PipelineState)
    for step in STEPS:
        graph.add_node(step, _pipeline_step_node(step))
    graph.add_node("finish", _finish_pipeline)
    graph.add_edge(START, STEPS[0])
    for index, step in enumerate(STEPS):
        next_node = STEPS[index + 1] if index + 1 < len(STEPS) else "finish"
        graph.add_conditional_edges(
            step, _route_pipeline, {"continue": next_node, "stop": END},
        )
    graph.add_edge("finish", END)
    return graph.compile()


def run_pipeline(
    run_id: str | None = None,
    *,
    auto_approve: bool = False,
    inject_failure: str | None = None,
    approve_fn: Callable[[str], tuple[bool, str, str]] | None = None,
    db_path: Path | str | None = None,
    fresh: bool = False,
    use_llm: bool = True,
) -> dict[str, Any]:
    db_path = str(db_path or config.active_db())
    config.set_active_run_id(run_id or "")
    if fresh and run_id:
        # remove state rows for this run (not the data layers)
        _ensure_state(db_path)
        for tbl in ("meta.steps", "meta.gates", "meta.injections"):
            db.execute(f"DELETE FROM {tbl} WHERE run_id=?", [run_id], db_path)
        db.execute("DELETE FROM meta.runs WHERE run_id=?", [run_id], db_path)
    _ensure_state(db_path)
    if run_id is None:
        run_id = new_run_id()
    config.set_active_run_id(run_id)
    resume_step = STEPS[0]
    if not fresh and _run_exists(run_id, db_path):
        redo_gates = db.query(
            "SELECT gate FROM meta.gates WHERE run_id=? AND statut='REFAIRE' ORDER BY timestamp DESC",
            [run_id], db_path,
        )
        if not redo_gates.empty:
            gate = str(redo_gates.iloc[0]["gate"])
            if gate in GATES:
                gate_index = STEPS.index(gate)
                resume_step = next(step for step in reversed(STEPS[:gate_index]) if step not in GATES)
                db.execute(
                    "DELETE FROM meta.steps WHERE run_id=? AND step=?",
                    [run_id, resume_step], db_path,
                )
    if not _run_exists(run_id, db_path):
        _set_run(run_id, "EN_COURS", resume_step, db_path, create=True)
    else:
        _set_run(run_id, "EN_COURS", resume_step, db_path)

    initial_state: PipelineState = {
        "run_id": run_id,
        "db_path": db_path,
        "auto_approve": auto_approve,
        "inject_failure": inject_failure,
        "approve_fn": approve_fn,
        "use_llm": use_llm,
        "summary": {"run_id": run_id, "db": db_path, "statut": "EN_COURS", "steps": {}},
        "stop": False,
    }
    return _build_pipeline_graph().invoke(initial_state)["summary"]



def resume_pipeline(run_id: str, *, auto_approve: bool = False, db_path=None, approve_fn=None, use_llm: bool = True) -> dict[str, Any]:
    return run_pipeline(run_id, auto_approve=auto_approve, approve_fn=approve_fn, db_path=db_path, use_llm=use_llm)


def pipeline_status(run_id: str, db_path=None) -> dict[str, Any]:
    db_path = str(db_path or config.active_db())
    _ensure_state(db_path)
    run = db.query("SELECT * FROM meta.runs WHERE run_id=?", [run_id], db_path)
    steps = db.query("SELECT step, statut, message, started_at, ended_at FROM meta.steps WHERE run_id=? ORDER BY started_at", [run_id], db_path)
    gates = db.query("SELECT gate, statut, validateur, commentaire, timestamp FROM meta.gates WHERE run_id=?", [run_id], db_path)
    return {
        "run": None if run.empty else run.iloc[0].to_dict(),
        "steps": steps.to_dict(orient="records"),
        "gates": gates.to_dict(orient="records"),
    }


def replay_pipeline(use_llm: bool = False) -> dict[str, Any]:
    """BR7: replay the full chain from raw sources in a fresh lakehouse and compare KPIs."""
    main_db = config.LAKEHOUSE_DB
    main_kpi_path = config.OUTPUTS_DIR / "kpi_reference.json"
    main_kpi = json.loads(main_kpi_path.read_text(encoding="utf-8")) if main_kpi_path.exists() else {}
    main_memory = memory.list_errors(db_path=main_db)

    replay_dir = config.OUTPUTS_DIR / "replay"
    replay_dir.mkdir(parents=True, exist_ok=True)
    replay_db = replay_dir / "lakehouse.duckdb"
    if replay_db.exists():
        replay_db.unlink()
    # new audit JSONL dedicated to replay to avoid mixing chains
    old_jsonl = config.AUDIT_JSONL
    config.AUDIT_JSONL = replay_dir / "audit_log.jsonl"
    if config.AUDIT_JSONL.exists():
        config.AUDIT_JSONL.unlink()
    try:
        db.ensure_schemas(replay_db)
        if len(main_memory):
            db.write_table("memory", "erreurs", main_memory, db_path=replay_db)
        replay_run_id = f"replay_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        summary = run_pipeline(replay_run_id, auto_approve=True, db_path=replay_db, use_llm=use_llm)
        replay_kpi = json.loads(main_kpi_path.read_text(encoding="utf-8")) if main_kpi_path.exists() else {}
        same = json.dumps(main_kpi.get("kpis", {}), sort_keys=True, ensure_ascii=False) == json.dumps(replay_kpi.get("kpis", {}), sort_keys=True, ensure_ascii=False)
        report = {
            "replay_run_id": replay_run_id,
            "replay_db": str(replay_db),
            "statut_replay": summary.get("statut"),
            "kpi_identiques_au_run_principal": bool(same),
            "verifications_identiques": bool(
                [c["ok"] for c in main_kpi.get("verifications_manuelles", [])] == [c["ok"] for c in replay_kpi.get("verifications_manuelles", [])]
            ),
            "memoire_reutilisee": {
                "corrections_validees": int((main_memory["statut"] == "valide").sum()) if len(main_memory) else 0,
                "ids": main_memory.loc[main_memory["statut"] == "valide", "id"].tolist() if len(main_memory) else [],
            },
            "kpi_principal_extrait": {k: main_kpi.get("kpis", {}).get(k) for k in (
                "K01_nb_candidats", "K02_score_moyen_global", "K08_nb_etablissements",
                "K11_taux_bonne_connectivite", "K14_taux_imputation")},
        }
        (config.OUTPUTS_DIR / "replay_report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
        )
        return report
    finally:
        config.AUDIT_JSONL = old_jsonl
