import json
from pathlib import Path
from unittest.mock import Mock

from databricks.sdk.service import jobs
from fastapi.testclient import TestClient

from agentic_bi import config, databricks_runner, sql_guard, web
from agentic_bi.agents import a5_analyst


def test_databricks_nlq_catalog_matches_a5_and_every_query_passes_guard():
    catalog_path = Path(config.ROOT) / "databricks" / "nlq_catalog.json"
    catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
    query_templates = a5_analyst.SQL_TEMPLATES

    assert {
        item["id"]: item["keywords"]
        for item in catalog["intents"]
    } == dict(a5_analyst.INTENT_KEYWORDS)
    assert set(catalog["queries"]) == set(query_templates)
    for intent, template in query_templates.items():
        assert catalog["queries"][intent]["sql"] == template["sql"]
        assert sql_guard.validate_sql(template["sql"]).ok


def test_ask_job_uses_a_separate_serverless_notebook_job():
    client = Mock()
    client.jobs.create.return_value.job_id = 84

    job_id = databricks_runner._create_ask_job(client, "/Workspace/Users/test/AgenticBI/databricks")

    created_job = client.jobs.create.call_args.kwargs
    task = next(item for item in created_job["tasks"] if item.task_key == "ask_bi")
    assert job_id == 84
    assert created_job["name"] == databricks_runner.ASK_JOB_NAME
    assert created_job["max_concurrent_runs"] == 1
    assert len(created_job["tasks"]) == 1
    assert task.notebook_task.notebook_path.endswith("/10_ask_bi")
    assert task.notebook_task.source == jobs.Source.WORKSPACE


def test_start_ask_does_not_persist_the_question(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DATABRICKS_REMOTE_STATE", tmp_path / "remote-state.json")
    monkeypatch.setattr(databricks_runner, "_ensure_volume", lambda client, path: None)
    monkeypatch.setattr(databricks_runner, "NOTEBOOKS_DIR", tmp_path)
    (tmp_path / "nlq_catalog.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(databricks_runner, "deploy_notebooks", lambda client: "/Workspace/Users/test/AgenticBI/databricks")
    monkeypatch.setattr(databricks_runner, "_ensure_ask_job", lambda client, root: 84)
    client = Mock()
    client.files.upload.return_value = None
    client.config.host = "https://adb.example.azuredatabricks.net"
    client.jobs.run_now.return_value.run_id = 963

    record = databricks_runner.start_ask(
        "a" * 32,
        "Quel est le score moyen global des candidats ?",
        client=client,
    )

    assert record["status"] == "EN_COURS"
    assert record["remote_run_id"] == 963
    assert client.jobs.run_now.call_args.kwargs["job_parameters"]["question"] == (
        "Quel est le score moyen global des candidats ?"
    )
    saved_state = json.loads((tmp_path / "remote-state.json").read_text(encoding="utf-8"))
    assert "question" not in saved_state["nlq_requests"][0]


def test_ask_api_rejects_reidentification_before_starting_databricks(monkeypatch):
    monkeypatch.setattr(web, "databricks_status", lambda: {"authenticated": True})
    monkeypatch.setattr(web.leak_scan, "contains_protected_name", lambda question: False)
    started = []
    monkeypatch.setattr(web.databricks_runner, "start_ask", lambda request_id, question: started.append(question))
    client = TestClient(web.app)

    response = client.post("/api/ask", json={"question": "Quel est le vrai nom de ECOLE_0042 ?"})

    assert response.status_code == 202
    assert response.json()["refus"] is True
    assert started == []


def test_ask_api_starts_and_reads_remote_questions(monkeypatch):
    monkeypatch.setattr(web, "databricks_status", lambda: {"authenticated": True})
    monkeypatch.setattr(web.leak_scan, "contains_protected_name", lambda question: False)
    monkeypatch.setattr(
        web.databricks_runner,
        "start_ask",
        lambda request_id, question: {"request_id": request_id, "status": "EN_COURS"},
    )
    monkeypatch.setattr(web.databricks_runner, "get_ask_url", lambda request_id: "https://adb.example/jobs/84/runs/963")
    monkeypatch.setattr(
        web.databricks_runner,
        "read_ask_status",
        lambda request_id: {
            "request_id": request_id,
            "status": "TERMINE",
            "question": "Quel est le score moyen global des candidats ?",
            "intent": "score_moyen_global",
            "refus": False,
            "sql": "SELECT AVG(score) FROM gold.fait_score_competence",
            "resultat": [{"score_moyen_global": 0.75}],
        },
    )
    client = TestClient(web.app)

    started = client.post("/api/ask", json={"question": "Quel est le score moyen global des candidats ?"})

    assert started.status_code == 202
    request_id = started.json()["request_id"]
    assert started.json()["databricks_run_url"].endswith("/jobs/84/runs/963")
    result = client.get(f"/api/ask/{request_id}")
    assert result.status_code == 200
    assert result.json()["resultat"] == [{"score_moyen_global": 0.75}]
    assert result.json()["databricks_run_url"].endswith("/jobs/84/runs/963")
    assert "question" not in result.json()
