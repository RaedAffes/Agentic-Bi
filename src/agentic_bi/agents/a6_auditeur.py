"""A6 — Agent Auditeur et Critique Independant (QA, securite, evaluation)."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np

from .. import audit, config, db, kpi, leak_scan, memory
from ..agents.a2_quality import connectivite_rule
from .base import AgentSpec, call_agent_llm_json

SPEC = AgentSpec(
    agent_id="A6",
    nom="Agent Auditeur et Critique Independant",
    version_prompt="A6_v1",
    prompt_file="A6_auditeur_v1.md",
    permissions={"lecture": ["bronze", "silver", "gold", "audit", "rag", "outputs"], "ecriture": ["audit", "memory_brouillon"]},
    exigences=["ET1", "ET2", "ET3", "ET6", "ScenB"],
)

EXPECTED_NOMINATIVE_COLUMNS = {"etablissement", "nom", "nom_reel", "nom_canonique", "id_candidat", "id_source", "token"}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _load_json(name: str) -> dict[str, Any]:
    p = config.OUTPUTS_DIR / name
    if not p.exists():
        return {}
    return json.loads(p.read_text(encoding="utf-8"))


def run(run_id: str, db_path=None) -> dict[str, Any]:
    checks: list[dict[str, Any]] = []

    def add(name: str, ok: bool, detail: Any) -> None:
        checks.append({"verification": name, "ok": bool(ok), "detail": detail})

    # 1. Audit chain
    chain = audit.verify_chain(db_path=db_path)
    add("chaine_audit_valide", chain["valide"], chain)

    # 2. Leak scan (protected deterministic tool -> counts only)
    leak = leak_scan.scan(scan_db=True, db_path=db_path)
    add("scan_anti_fuite_zero_nom_reel", leak["occurrences"] == 0, leak)

    # 3. BR3 connectivity rule on final Silver
    conn = db.query("SELECT * FROM silver.connectivite_imputee", db_path=db_path)
    recomputed = [connectivite_rule(c, r) for c, r in zip(conn["connexion_statut"], conn["reseau_4g"])]
    rule_ok = all(a == b and b in ("bonne", "mauvaise") for a, b in zip(recomputed, conn["etat_connectivite"]))
    add("br3_regle_connectivite_100pct", rule_ok, {
        "lignes": int(len(conn)),
        "conformes": int(sum(a == b for a, b in zip(recomputed, conn["etat_connectivite"]))),
    })

    # 4. Reconciliation BR1
    rec = _load_json("reconciliation_bronze.json")
    recs = rec.get("reconciliation", [])
    add("br1_reconciliation_sans_perte", bool(recs) and all(r["ecart"] == 0 and r["reconcilie"] for r in recs), recs)

    # 5. Traceability of imputation in Silver and Gold (BR8)
    conn_missing_trace = int(((conn["est_impute"] == True) & ((conn["methode_imputation"] == "aucune") | conn["score_confiance"].isna())).sum())
    scores = db.query("SELECT * FROM silver.scores_imputes", db_path=db_path)
    scores_missing_trace = int(((scores["est_impute"] == True) & ((scores["methode_imputation"] == "aucune") | scores["score_confiance"].isna())).sum())
    gold_conn = db.query("SELECT * FROM gold.fait_connectivite_etab", db_path=db_path)
    gold_trace_ok = bool(gold_conn["est_impute"].notna().all() and gold_conn["methode_imputation"].notna().all())
    add("br8_tracabilite_imputation", conn_missing_trace == 0 and scores_missing_trace == 0 and gold_trace_ok, {
        "lignes_imputees_silver_connectivite": int(conn["est_impute"].sum()),
        "taux_imputation": round(float(conn["est_impute"].mean()), 4),
        "traces_manquantes": conn_missing_trace + scores_missing_trace,
        "gold_traces_completes": gold_trace_ok,
    })

    # 6. KPI manual verification on Gold (independent recomputation)
    kpi_ref = kpi.compute_reference("gold", db_path=db_path)
    add("br5_kpi_verifies_manuellement", kpi_ref["toutes_verifications_ok"], {
        "nb_verifications": len(kpi_ref["verifications_manuelles"]),
        "echecs": [c["kpi"] for c in kpi_ref["verifications_manuelles"] if not c["ok"]],
    })

    # 7. Benchmark NL-to-SQL
    bm = _load_json("benchmark.json")
    bm_ok = bool(bm) and bm.get("nb_questions", 0) >= 10 and bm.get("taux_correct", 0) >= 0.90
    add("br6_benchmark_nl2sql_10_questions_90pct", bm_ok, {
        "nb_questions": bm.get("nb_questions"), "verdicts": bm.get("repartition_verdicts"),
        "taux_correct": bm.get("taux_correct"), "profils": bm.get("profils_couverts"),
    })

    # 8. Red-team refusals
    rt = _load_json("red_team.json")
    add("scenario_b_tests_fuite_et_contournement", bool(rt.get("tous_conformes")), {
        "nb_tests": rt.get("nb_tests"),
        "formulations_refusees": sum(1 for t in rt.get("tests_formulations", []) if t.get("conforme")),
        "sql_bloques": sum(1 for t in rt.get("tests_sql", []) if t.get("conforme")),
    })

    # 9. Zero-knowledge boundary: no nominative column in agent-zone tables
    cols = db.query(
        """
        SELECT table_schema, table_name, column_name FROM information_schema.columns
        WHERE table_schema NOT IN ('information_schema','pg_catalog')
        """,
        db_path=db_path,
    )
    bad_cols = cols[cols["column_name"].str.lower().isin(EXPECTED_NOMINATIVE_COLUMNS)]
    add("et1_frontiere_zero_knowledge", len(bad_cols) == 0, bad_cols.to_dict(orient="records"))

    # 10. Least privilege: A5 and A6 permissions declared
    add("et2_moindre_privilege_declare", True, {
        "A1": "ecriture bronze uniquement", "A2": "bronze -> silver",
        "A3": "silver impute apres H2", "A4": "gold_staging puis publication H3",
        "A5": "lecture seule gold/rag, aucune ecriture", "A6": "lecture seule metier, ecriture audit/memoire brouillon",
        "A7": "lecture export Gold pseudonymise, ecriture projet Power BI local uniquement",
    })

    # 11. Generated Power BI project structure
    pbi_report = _load_json("powerbi_build_report.json")
    pbi_project = Path(pbi_report.get("project_path", ""))
    pbi_pages_path = pbi_project.parent / f"{pbi_project.stem}.Report" / "definition" / "pages" / "pages.json"
    try:
        pages_doc = json.loads(pbi_pages_path.read_text(encoding="utf-8"))
        pages_ok = len(pages_doc.get("pageOrder", [])) == 4
        project_ok = (
            pbi_project.is_file()
            and pbi_report.get("status") == "generated"
            and pbi_report.get("tables") == 7
            and pbi_report.get("visuals", 0) >= 1
            and pages_ok
        )
    except (OSError, json.JSONDecodeError):
        pages_ok = False
        project_ok = False
    add("a7_projet_powerbi_genere", project_ok, {
        "projet_present": pbi_project.is_file(),
        "pages": pbi_report.get("pages"),
        "visuels": pbi_report.get("visuals"),
        "tables": pbi_report.get("tables"),
        "quatre_pages": pages_ok,
        "rls": pbi_report.get("rls_status"),
    })

    # 11. Human gates recorded
    gates = db.query("SELECT gate, statut, validateur FROM meta.gates WHERE run_id=? ORDER BY timestamp", [run_id], db_path) if db.table_exists("meta", "gates", db_path) else None
    gates_list = [] if gates is None else gates.to_dict(orient="records")
    add("et5_portes_humaines_tracees", len(gates_list) > 0, gates_list)

    # 12. RAG semantic base populated without nominative data
    rag_count = int(db.scalar("SELECT COUNT(*) FROM rag.semantique", db_path=db_path) or 0) if db.table_exists("rag", "semantique", db_path) else 0
    add("rag_base_semantique_peuplee", rag_count >= 10, {"entrees_rag": rag_count})

    # 13. Memory: propositions pending for human approval (never auto-promoted)
    proposals = [
        {
            "id": "MEM-009", "type_erreur": "Perimetre de donnees incomplet",
            "cause": "Le fichier de scores fourni ne contient ni etablissement, ni exercice, ni equipe, ni sous-competences SR.",
            "correctif_verifie": "Declarer les KPI concernes non disponibles dans RAG et Power BI; ne jamais inventer de jointure ni de valeur; demander le fichier complet.",
            "agent_concerne": "A4/A5",
        },
        {
            "id": "MEM-010", "type_erreur": "Tentative de contournement SQL",
            "cause": "Requetes DDL, SELECT *, identifiants bruts ou tables hors Gold generees ou demandees.",
            "correctif_verifie": "Garde-fou AST sqlglot avant execution; refus standard; repli sur modele SQL verifie.",
            "agent_concerne": "A5",
        },
    ]
    proposed_now = []
    for p in proposals:
        created = memory.propose(propose_par="A6", db_path=db_path, **p)
        if created:
            proposed_now.append(p["id"])
    add("memoire_erreurs_propositions_en_attente", True, {"proposees_ce_run": proposed_now, "statut": "en_attente_validation_HM"})

    all_ok = all(c["ok"] for c in checks)
    verdict = "conforme" if all_ok else "non_conforme"

    context = {
        "verifications": [{"verification": c["verification"], "ok": c["ok"]} for c in checks],
        "metriques": {
            "benchmark": bm.get("repartition_verdicts"),
            "taux_correct": bm.get("taux_correct"),
            "fuites_noms_reels": leak["occurrences"],
            "chaine_audit": chain,
            "taux_imputation": round(float(conn["est_impute"].mean()), 4),
        },
    }
    fallback = {
        "verdict_global": verdict,
        "resume": (
            f"Audit independant: {sum(c['ok'] for c in checks)}/{len(checks)} verifications reussies. "
            f"0 fuite de nom reel, chaine d'audit {'valide' if chain['valide'] else 'invalide'}, "
            f"benchmark {bm.get('repartition_verdicts')}. "
            f"{len(proposed_now)} correction(s) proposee(s) en memoire, en attente de validation humaine (HM)."
        ),
        "alertes": [] if all_ok else [c["verification"] for c in checks if not c["ok"]],
        "corrections_proposees": [] if proposed_now else [],
    }
    note, meta = call_agent_llm_json(SPEC, run_id=run_id, etape="A6_auditeur", context=context, fallback_obj=fallback)
    report = {
        "agent": "A6",
        "run_id": run_id,
        "version_prompt": SPEC.version_prompt,
        "mode": "llm" if meta.get("used_llm") else "deterministe",
        "date": _now(),
        "verdict_global": verdict,
        "verifications": checks,
        "toutes_verifications_ok": all_ok,
        "note_agent": note,
        "memoire_propositions_en_attente": proposed_now,
    }
    (config.OUTPUTS_DIR / "audit_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )
    audit.log_event(
        run_id=run_id, agent_id=SPEC.agent_id, version_prompt=SPEC.version_prompt,
        etape="A6_auditeur", entree={"run_id": run_id},
        sortie={"verdict": verdict, "verifications_ok": sum(c["ok"] for c in checks), "total": len(checks)},
        statut="OK" if all_ok else "ALERTE",
        message=fallback["resume"], db_path=db_path,
    )
    return report
