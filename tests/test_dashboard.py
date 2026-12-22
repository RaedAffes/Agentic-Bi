from __future__ import annotations

import re
from types import SimpleNamespace
from unittest.mock import Mock

from fastapi.testclient import TestClient

from agentic_bi import audit, config, db, orchestrator, web


def _prepare_run(monkeypatch, tmp_path, run_id: str, status: str, current_step: str):
    database = tmp_path / "dashboard.duckdb"
    monkeypatch.setattr(config, "_ACTIVE_DB", database)
    monkeypatch.setattr(config, "AUDIT_JSONL", tmp_path / "audit.jsonl")
    orchestrator._ensure_state(database)
    orchestrator._set_run(run_id, status, current_step, database, create=True)
    return database


def test_dashboard_serves_ui_and_real_pipeline_metadata():
    client = TestClient(web.app)

    page = client.get("/")
    script_path = re.search(r'<script[^>]+src="([^"]+)"', page.text).group(1)
    stylesheet_path = re.search(r'<link[^>]+href="([^"]+\.css)"', page.text).group(1)
    script = client.get(script_path)
    stylesheet = client.get(stylesheet_path)
    steps = client.get("/api/steps").json()["steps"]

    assert page.status_code == 200
    assert 'id="root"' in page.text
    assert script.status_code == 200
    assert stylesheet.status_code == 200
    assert len(steps) == len(orchestrator.STEPS)
    assert {step["id"] for step in steps if step["group"] == "Validation humaine"} == orchestrator.GATES


def test_react_landing_login_and_logout_are_in_the_production_bundle():
    client = TestClient(web.app)

    page = client.get("/")
    script_path = re.search(r'<script[^>]+src="([^"]+)"', page.text).group(1)
    bundle = client.get(script_path)

    assert page.status_code == 200
    assert 'id="root"' in page.text
    assert bundle.status_code == 200
    assert "/api/databricks/login" in bundle.text
    assert "/api/databricks/logout" in bundle.text
    assert "Déconnexion" in bundle.text
    assert "Se connecter avec Databricks" in bundle.text
    assert "URL du workspace" not in bundle.text


def test_dashboard_creates_run_state_before_returning(monkeypatch, tmp_path):
    database = tmp_path / "dashboard.duckdb"
    monkeypatch.setattr(config, "_ACTIVE_DB", database)

    def schedule(run_id, *, resume, before_start=None):
        if before_start is not None:
            before_start()

    monkeypatch.setattr(web, "_schedule_pipeline", schedule)
    client = TestClient(web.app)

    response = client.post("/api/runs", json={"execution_mode": "local"})

    assert response.status_code == 202
    run_id = response.json()["run_id"]
    assert client.get(f"/api/runs/{run_id}").status_code == 200
    assert client.get("/api/runs").json()["runs"][0]["run_id"] == run_id


def test_dashboard_does_not_claim_databricks_execution_is_available():
    client = TestClient(web.app)

    engine = client.get("/api/engine").json()
    remote_run = client.post("/api/runs", json={"execution_mode": "databricks"})

    assert engine["selected"] == "local"
    assert engine["available"] is True
    assert engine["databricks_available"] is False
    assert remote_run.status_code == 422


def test_databricks_login_starts_oauth_cli(monkeypatch):
    process = Mock()
    process.poll.return_value = None
    popen = Mock(return_value=process)
    monkeypatch.setattr(web, "_login_processes", {})
    monkeypatch.setattr(web.shutil, "which", lambda name: "databricks.exe")
    monkeypatch.setattr(web.subprocess, "Popen", popen)

    response = TestClient(web.app).post("/api/databricks/login")

    assert response.status_code == 202
    assert response.json()["status"] == "browser_login_started"
    assert response.json()["profile"] == "agentic-bi"
    assert len(response.json()["login_id"]) == 32
    assert popen.call_args.args[0] == [
        "databricks.exe", "auth", "login", "--profile", "agentic-bi"
    ]


def test_databricks_login_reuses_an_existing_oauth_flow(monkeypatch):
    process = Mock()
    process.poll.return_value = None
    monkeypatch.setattr(web, "_login_processes", {"login-in-progress": process})
    monkeypatch.setattr(web.shutil, "which", lambda name: "databricks.exe")
    popen = Mock()
    monkeypatch.setattr(web.subprocess, "Popen", popen)

    response = TestClient(web.app).post("/api/databricks/login")

    assert response.status_code == 202
    assert response.json() == {
        "login_id": "login-in-progress",
        "status": "waiting_for_browser",
        "profile": "agentic-bi",
        "resumed": True,
    }
    popen.assert_not_called()


def test_dashboard_gate_action_persists_human_decision(monkeypatch, tmp_path):
    database = _prepare_run(monkeypatch, tmp_path, "ui_gate", "EN_ATTENTE_VALIDATION", "H1")
    scheduled = []

    def schedule(run_id, *, resume, before_start=None):
        if before_start is not None:
            before_start()
        scheduled.append((run_id, resume))

    monkeypatch.setattr(web, "_schedule_pipeline", schedule)
    client = TestClient(web.app)

    response = client.post(
        "/api/runs/ui_gate/gates/H1",
        json={"decision": "APPROUVE", "validator": "Responsable BI", "comment": "Comptages vérifiés."},
    )

    assert response.status_code == 200
    assert scheduled == [("ui_gate", True)]
    assert db.scalar(
        "SELECT statut FROM meta.gates WHERE run_id='ui_gate' AND gate='H1'", db_path=database
    ) == "APPROUVE"
    assert db.scalar(
        "SELECT validateur FROM meta.gates WHERE run_id='ui_gate' AND gate='H1'", db_path=database
    ) == "Responsable BI"


def test_dashboard_rejects_decision_when_gate_is_not_waiting(monkeypatch, tmp_path):
    _prepare_run(monkeypatch, tmp_path, "ui_not_waiting", "EN_COURS", "A1_ingestion")
    client = TestClient(web.app)

    response = client.post(
        "/api/runs/ui_not_waiting/gates/H1",
        json={"decision": "APPROUVE", "validator": "Responsable BI", "comment": ""},
    )

    assert response.status_code == 409


def test_dashboard_requires_reason_for_rejection(monkeypatch, tmp_path):
    _prepare_run(monkeypatch, tmp_path, "ui_reject_empty", "EN_ATTENTE_VALIDATION", "H1")
    client = TestClient(web.app)

    response = client.post(
        "/api/runs/ui_reject_empty/gates/H1",
        json={"decision": "REJETE", "validator": "Responsable BI", "comment": ""},
    )

    assert response.status_code == 422
    assert db.scalar(
        "SELECT COUNT(*) FROM meta.gates WHERE run_id='ui_reject_empty' AND gate='H1'",
        db_path=tmp_path / "dashboard.duckdb",
    ) == 0


def test_dashboard_redo_resumes_the_gate_instead_of_rejecting(monkeypatch):
    calls = []
    monkeypatch.setattr(
        web,
        "_run_summary",
        lambda run_id: {"run_id": run_id, "status": "EN_ATTENTE_VALIDATION", "current_step": "H1"},
    )
    monkeypatch.setattr(web.leak_scan, "contains_protected_name", lambda value: False)
    monkeypatch.setattr(
        web.databricks_runner,
        "start_run",
        lambda run_id, **kwargs: calls.append((run_id, kwargs)),
    )
    client = TestClient(web.app)

    response = client.post(
        "/api/runs/ui_redo/gates/H1",
        json={
            "decision": "REFAIRE",
            "validator": "Responsable BI",
            "comment": "Relancer l’étape précédente.",
        },
    )

    assert response.status_code == 200
    assert response.json()["decision"] == "REFAIRE"
    assert calls == [(
        "ui_redo",
        {
            "gate": "H1",
            "decision": "REFAIRE",
            "validator": "Responsable BI",
            "comment": "Relancer l’étape précédente.",
        },
    )]


def test_dashboard_retry_calls_databricks_resume_only_after_failure(monkeypatch):
    monkeypatch.setattr(web, "_run_summary", lambda run_id: {"status": "ECHEC"})
    start_run = Mock()
    monkeypatch.setattr(web.databricks_runner, "start_run", start_run)
    client = TestClient(web.app)

    response = client.post("/api/runs/ui_retry/retry")

    assert response.status_code == 202
    assert response.json()["resuming_from_checkpoint"] is True
    start_run.assert_called_once_with("ui_retry")


def test_dashboard_retry_shows_databricks_preflight_error(monkeypatch):
    monkeypatch.setattr(web, "_run_summary", lambda run_id: {"status": "ECHEC"})
    message = "Le Secret Scope Databricks 'agentic-bi' est absent."

    def fail_start(run_id):
        raise RuntimeError(message)

    monkeypatch.setattr(web.databricks_runner, "start_run", fail_start)
    client = TestClient(web.app)

    response = client.post("/api/runs/ui_retry/retry")

    assert response.status_code == 502
    assert response.json()["detail"] == (
        f"Impossible de reprendre le job Databricks (RuntimeError): {message}"
    )


def test_dashboard_starts_databricks_login_without_workspace_url(monkeypatch):
    calls = []
    monkeypatch.setattr(web, "_login_processes", {})
    monkeypatch.setattr(web.shutil, "which", lambda command: "databricks.exe")

    def start_process(command, **kwargs):
        calls.append((command, kwargs))
        return SimpleNamespace(poll=lambda: None)

    monkeypatch.setattr(web.subprocess, "Popen", start_process)
    client = TestClient(web.app)

    response = client.post("/api/databricks/login")

    assert response.status_code == 202
    assert calls[0][0] == ["databricks.exe", "auth", "login", "--profile", "agentic-bi"]
    assert response.json()["status"] == "browser_login_started"
    status = client.get(f"/api/databricks/login/{response.json()['login_id']}")
    assert status.json()["status"] == "waiting_for_browser"


def test_dashboard_reports_oauth_cli_failure(monkeypatch):
    failed_process = SimpleNamespace(poll=lambda: 1, returncode=1)
    monkeypatch.setattr(web, "_login_processes", {"failed-login": failed_process})
    client = TestClient(web.app)

    response = client.get("/api/databricks/login/failed-login")

    assert response.status_code == 200
    assert response.json()["status"] == "login_failed"
    assert "code 1" in response.json()["message"]


def test_dashboard_reports_missing_databricks_cli(monkeypatch):
    monkeypatch.setattr(web.shutil, "which", lambda command: None)
    client = TestClient(web.app)

    response = client.post("/api/databricks/login")

    assert response.status_code == 503
    assert "CLI officiel" in response.json()["detail"]


def test_dashboard_blocks_protected_names_in_gate_comments(monkeypatch, tmp_path):
    database = _prepare_run(monkeypatch, tmp_path, "ui_private_comment", "EN_ATTENTE_VALIDATION", "H1")
    monkeypatch.setattr(web.leak_scan, "contains_protected_name", lambda comment: True)
    client = TestClient(web.app)

    response = client.post(
        "/api/runs/ui_private_comment/gates/H1",
        json={"decision": "APPROUVE", "validator": "Responsable BI", "comment": "protected"},
    )

    assert response.status_code == 422
    assert db.scalar(
        "SELECT COUNT(*) FROM meta.gates WHERE run_id='ui_private_comment' AND gate='H1'",
        db_path=database,
    ) == 0


def test_dashboard_returns_audit_events_for_selected_step(monkeypatch, tmp_path):
    database = _prepare_run(monkeypatch, tmp_path, "ui_events", "EN_COURS", "A1_ingestion")
    audit.log_event(
        run_id="ui_events",
        agent_id="A1_ingestion",
        version_prompt="A1_v1",
        etape="A1_ingestion",
        entree={"rows": 10},
        sortie={"rows": 10},
        message="Ingestion terminée.",
        db_path=database,
    )
    client = TestClient(web.app)

    response = client.get("/api/runs/ui_events/events?step_id=A1_ingestion")

    assert response.status_code == 200
    assert response.json()["events"][0]["message"] == "Ingestion terminée."


def test_dashboard_returns_known_agent_prompt_only():
    client = TestClient(web.app)

    prompt = client.get("/api/steps/A1_ingestion/prompt")
    unknown = client.get("/api/steps/H1/prompt")

    assert prompt.status_code == 200
    assert "A1" in prompt.json()["prompt"]
    assert unknown.status_code == 404


def test_dashboard_logs_out_of_databricks_without_deleting_profile(monkeypatch):
    calls = []
    monkeypatch.setattr(web.shutil, "which", lambda command: "databricks.exe")
    monkeypatch.setattr(
        web.subprocess,
        "run",
        lambda command, **kwargs: calls.append((command, kwargs)) or SimpleNamespace(returncode=0),
    )
    client = TestClient(web.app)

    response = client.post("/api/databricks/logout")

    assert response.status_code == 200
    assert response.json() == {"authenticated": False, "profile": "agentic-bi"}
    assert calls[0][0] == ["databricks.exe", "auth", "logout", "agentic-bi", "--auto-approve"]


def test_dashboard_does_not_download_pbip_from_incomplete_run(monkeypatch, tmp_path):
    _prepare_run(monkeypatch, tmp_path, "ui_incomplete", "EN_COURS", "A7_powerbi")
    client = TestClient(web.app)

    response = client.get("/api/runs/ui_incomplete/powerbi")

    assert response.status_code == 409


def test_rejected_human_gate_is_audited(monkeypatch, tmp_path):
    database = _prepare_run(monkeypatch, tmp_path, "ui_reject", "EN_COURS", "H1")
    orchestrator.record_gate_decision("ui_reject", "H1", "REJETE", "Responsable BI", "Schéma à corriger.", database)
    state = {
        "run_id": "ui_reject",
        "db_path": str(database),
        "auto_approve": False,
        "inject_failure": None,
        "approve_fn": None,
        "use_llm": False,
        "summary": {"run_id": "ui_reject", "steps": {}},
        "stop": False,
    }

    result = orchestrator._pipeline_step_node("H1")(state)

    assert result["summary"]["statut"] == "REJETE"
    assert db.scalar(
        "SELECT COUNT(*) FROM audit.journal WHERE run_id='ui_reject' AND agent_id='HUMAIN' AND statut='REJETE'",
        db_path=database,
    ) == 1
    assert orchestrator.pipeline_status("ui_reject", database)["steps"][0]["statut"] == "REJETE"
