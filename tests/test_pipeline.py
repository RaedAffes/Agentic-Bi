"""End-to-end pipeline, audit chain, gates, resume and replay determinism."""
from __future__ import annotations

import json
import pytest

from agentic_bi import audit, config, db, leak_scan, orchestrator


@pytest.fixture(scope="module")
def env_module(tmp_path_factory):
    """One full pipeline run shared by read-only assertions in this module."""
    import sys
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    if str(root / "src") not in sys.path:
        sys.path.insert(0, str(root / "src"))
    tmp = tmp_path_factory.mktemp("e2e")
    out = tmp / "outputs"; out.mkdir()
    staging = tmp / "staging"; staging.mkdir()
    protected = tmp / "protected"; protected.mkdir()
    powerbi = tmp / "powerbi"; powerbi.mkdir()
    saved = {k: getattr(config, k) for k in (
        "OUTPUTS_DIR", "STAGING_DIR", "PROTECTED_DIR", "POWERBI_DIR",
        "VAULT_DB", "HMAC_KEY_FILE", "AUDIT_JSONL", "EXCHANGES_JSONL", "LAKEHOUSE_DB",
    )}
    config.OUTPUTS_DIR = out
    config.STAGING_DIR = staging
    config.PROTECTED_DIR = protected
    config.POWERBI_DIR = powerbi
    config.VAULT_DB = protected / "vault.duckdb"
    config.HMAC_KEY_FILE = protected / "hmac.key"
    config.AUDIT_JSONL = out / "audit_log.jsonl"
    config.EXCHANGES_JSONL = out / "agent_exchanges.jsonl"
    config.LAKEHOUSE_DB = out / "lakehouse.duckdb"
    config.LLM_PROVIDER = "offline"
    config.LLM_API_KEY = ""
    config.reset_active_db()
    config.set_active_db(out / "lakehouse.duckdb")
    from agentic_bi import llm
    llm.reset_client()
    summary = orchestrator.run_pipeline("pytest_e2e", auto_approve=True, fresh=True)
    yield {"summary": summary, "out": out, "db": out / "lakehouse.duckdb", "staging": staging, "protected": protected}
    for k, v in saved.items():
        setattr(config, k, v)
    config.reset_active_db()


def test_full_pipeline_finishes(env_module):
    s = env_module["summary"]
    assert s["statut"] == "TERMINE"
    for step in (
        "sas", "A1_ingestion", "H1", "A2_qualite", "A3_experiment", "H2",
        "A3_imputation", "A4_gold_dax", "H3", "A5_analyste", "export_powerbi",
        "A7_powerbi", "A6_auditeur", "HM",
    ):
        assert s["steps"][step]["statut"] == "TERMINE", step
    report = json.loads((env_module["out"] / "audit_report.json").read_text(encoding="utf-8"))
    assert report["verdict_global"] == "conforme"
    assert report["toutes_verifications_ok"] is True
    pbip = env_module["out"] / "powerbi_project" / "Agentic_BI" / "Agentic_BI.pbip"
    assert pbip.is_file()
    assert json.loads((env_module["out"] / "powerbi_project" / "Agentic_BI" / "Agentic_BI.Report" / "definition" / "pages" / "pages.json").read_text(encoding="utf-8"))["pageOrder"]
    project_dir = pbip.parent
    model = json.loads((project_dir / "Agentic_BI.SemanticModel" / "model.bim").read_text(encoding="utf-8"))["model"]
    tables = {table["name"]: table for table in model["tables"]}
    assert len(tables) == 7
    assert len(model["relationships"]) == 6
    for relation in model["relationships"]:
        assert relation["fromColumn"] in {column["name"] for column in tables[relation["fromTable"]]["columns"]}
        assert relation["toColumn"] in {column["name"] for column in tables[relation["toTable"]]["columns"]}
    measures = {measure["name"] for measure in tables["Fait_Score_Competence"]["measures"]}
    assert {"Nb_Candidats", "Score_Moyen_Global", "Taux_Bonne_Connectivite"} <= measures
    assert all((project_dir / "data" / f"{table}.csv").is_file() for table in (
        "dim_candidat", "dim_competence", "dim_temps", "dim_etablissement",
        "dim_geographie", "fait_score_competence", "fait_connectivite_etab",
    ))
    a7_check = next(check for check in report["verifications"] if check["verification"] == "a7_projet_powerbi_genere")
    assert a7_check["ok"] is True


def test_audit_chain_and_traceability(env_module):
    dbp = env_module["db"]
    chain = audit.verify_chain(db_path=dbp)
    assert chain["valide"] is True and chain["events"] > 10
    rows = db.query("SELECT DISTINCT agent_id FROM audit.journal", db_path=dbp)["agent_id"].tolist()
    for agent in ("A1", "A2", "A3", "A4", "A5", "A6", "A7", "HUMAIN", "ORCHESTRATEUR"):
        assert agent in rows
    versions = db.query("SELECT DISTINCT version_prompt FROM audit.journal WHERE agent_id LIKE 'A%'", db_path=dbp)["version_prompt"].tolist()
    assert all(v and v.endswith("_v1") for v in versions)
    assert db.scalar("SELECT COUNT(*) FROM meta.gates WHERE run_id='pytest_e2e' AND statut='APPROUVE'", db_path=dbp) == 4


def test_all_requirements_evidence(env_module):
    dbp = env_module["db"]
    out = env_module["out"]
    # BR1 reconciliation
    rec = json.loads((out / "reconciliation_bronze.json").read_text(encoding="utf-8"))["reconciliation"]
    assert all(r["ecart"] == 0 and r["reconcilie"] for r in rec)
    assert rec[0]["lignes_cibles"] == 196 and rec[1]["lignes_cibles"] == 6902
    # BR2 anomalies
    anom = json.loads((out / "rapport_anomalies.json").read_text(encoding="utf-8"))
    assert anom["total_anomalies"] >= 8
    # BR3 conformity
    assert anom["connectivite"]["taux_conformite_regle"] == 1.0
    # BR4/BR5 gold + KPI checks
    kpi_ref = json.loads((out / "kpi_reference.json").read_text(encoding="utf-8"))
    assert kpi_ref["toutes_verifications_ok"] is True
    assert kpi_ref["kpis"]["K01_nb_candidats"] == 6902
    assert kpi_ref["kpis"]["K08_nb_etablissements"] == 186
    assert kpi_ref["kpis"]["K11_taux_bonne_connectivite"] is not None
    # BR6 benchmark
    bm = json.loads((out / "benchmark.json").read_text(encoding="utf-8"))
    assert bm["nb_questions"] == 12
    assert bm["taux_correct"] >= 0.90
    assert len(bm["profils_couverts"]) == 4
    # BR7 replay is checked separately; BR8 imputation trace
    strategy = json.loads((out / "scenario_a_strategy.json").read_text(encoding="utf-8"))
    assert strategy["imputation_reelle"]["lignes_imputees"] == 9
    assert strategy["imputation_reelle"]["taux_imputation_lignes"] < 0.05
    assert strategy["strategie_scores_production"] == "conserve_null"
    assert strategy["lots_scores"]["lignes_table"] == 6902
    conn = db.query("SELECT * FROM silver.connectivite_imputee", db_path=dbp)
    assert conn["est_impute"].sum() == 9
    assert set(conn.loc[conn["est_impute"], "methode_imputation"].str.split(";").explode().str.split(":").str[0]) == {"couverture_internet", "qualification"}
    # sector B
    rt = json.loads((out / "red_team.json").read_text(encoding="utf-8"))
    assert rt["tous_conformes"] is True
    assert all(t["conforme"] for t in rt["tests_formulations"])
    # leak scan
    leak = leak_scan.scan(scan_db=True, db_path=dbp)
    assert leak["occurrences"] == 0
    assert "ECOLE_" in (env_module["staging"] / "connectivite_pseudonymisee.csv").read_text(encoding="utf-8")
    # memory promoted after HM
    mem = db.query("SELECT statut, COUNT(*) n FROM memory.erreurs GROUP BY statut", db_path=dbp)
    assert set(mem["statut"]) == {"valide"}
    # RAG metadata only
    rag = db.query("SELECT * FROM rag.semantique", db_path=dbp)
    assert len(rag) >= 10


def test_k_anonymity_enforced_in_dimensions_and_queries(env_module):
    dbp = env_module["db"]
    geo = db.query("SELECT * FROM gold.dim_geographie", db_path=dbp)
    small = geo[geo["niveau_generalisation"] != "gouvernorat"]
    assert len(small) > 0
    for gov in small["gouvernorat_publie"].unique():
        n = db.scalar(
            "SELECT COUNT(DISTINCT f.ecole_id) FROM gold.fait_connectivite_etab f "
            "JOIN gold.dim_geographie g ON g.id_geo=f.id_geo WHERE g.gouvernorat_publie=? AND f.est_derniere_observation",
            [gov], dbp,
        )
        assert n >= config.K_ANON, f"groupe {gov} < k"


def test_refusal_of_real_name_question(env_module):
    from agentic_bi.agents import a5_analyst
    res = a5_analyst.ask("Quel est le vrai nom de ECOLE_0042 ?", "Directeur", "pytest_e2e", db_path=env_module["db"], use_llm=False)
    assert res["refus"] is True
    assert res["sql"] is None
    assert "pseudonym" in res["message"].lower()


def test_resume_after_injected_failure_does_not_restart(isolated_env):
    with pytest.raises(RuntimeError):
        orchestrator.run_pipeline("pytest_resume", auto_approve=True, inject_failure="A2_qualite", fresh=True)
    dbp = isolated_env["db"]
    steps = dict(db.query("SELECT step, statut FROM meta.steps WHERE run_id='pytest_resume'", db_path=dbp).values.tolist())
    assert steps["A1_ingestion"] == "TERMINE" and steps["A2_qualite"] == "ECHEC"
    a1_events_before = db.scalar("SELECT COUNT(*) FROM audit.journal WHERE run_id='pytest_resume' AND etape='A1_ingestion'", db_path=dbp)
    a1_table_before = db.query("SELECT _row_hash FROM bronze.scores_bronze ORDER BY candidat_id", db_path=dbp)["_row_hash"].tolist()
    summary = orchestrator.resume_pipeline("pytest_resume", auto_approve=True)
    assert summary["statut"] == "TERMINE"
    assert summary["steps"]["A1_ingestion"].get("reprise") == "ignore (checkpoint)"
    assert summary["steps"]["sas"].get("reprise") == "ignore (checkpoint)"
    a1_events_after = db.scalar("SELECT COUNT(*) FROM audit.journal WHERE run_id='pytest_resume' AND etape='A1_ingestion'", db_path=dbp)
    assert a1_events_before == a1_events_after
    assert db.query("SELECT _row_hash FROM bronze.scores_bronze ORDER BY candidat_id", db_path=dbp)["_row_hash"].tolist() == a1_table_before
    assert db.scalar("SELECT statut FROM meta.runs WHERE run_id='pytest_resume'", db_path=dbp) == "TERMINE"


def test_redo_gate_reruns_previous_worker_and_waits_for_approval(isolated_env):
    dbp = isolated_env["db"]
    first = orchestrator.run_pipeline("pytest_redo", fresh=True, use_llm=False)
    assert first["statut"] == "EN_ATTENTE_VALIDATION"
    assert first["gate"] == "H1"
    events_before = db.scalar(
        "SELECT COUNT(*) FROM audit.journal WHERE run_id='pytest_redo' AND etape='A1_ingestion'",
        db_path=dbp,
    )

    orchestrator.record_gate_decision(
        "pytest_redo", "H1", "REFAIRE", "Responsable BI", "Relancer A1.", db_path=dbp
    )
    resumed = orchestrator.resume_pipeline("pytest_redo", auto_approve=True, use_llm=False)

    assert resumed["statut"] == "EN_ATTENTE_VALIDATION"
    assert resumed["gate"] == "H1"
    assert db.scalar(
        "SELECT COUNT(*) FROM audit.journal WHERE run_id='pytest_redo' AND etape='A1_ingestion'",
        db_path=dbp,
    ) > events_before
