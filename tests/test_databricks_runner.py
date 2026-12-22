import io
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from databricks.sdk.service import jobs

from agentic_bi import databricks_runner


def _use_default_serverless_policy(client, policy_id="policy-42"):
    client.serverless_compute_service.list_compute_policies.return_value = [
        SimpleNamespace(
            is_default=True,
            can_use=True,
            compute_policy_id=policy_id,
        )
    ]


def test_job_uses_workspace_source_for_notebook_tasks():
    client = Mock()
    client.jobs.create.return_value.job_id = 42
    _use_default_serverless_policy(client)

    job_id = databricks_runner._create_job(client, "/Workspace/Users/test/AgenticBI/databricks")

    created_job = client.jobs.create.call_args.kwargs
    assert job_id == 42
    assert created_job["job_clusters"][0].serverless_compute.policy_id == "policy-42"
    assert created_job["environments"][0].spec.base_environment == (
        databricks_runner.SERVERLESS_BASE_ENVIRONMENT
    )
    assert all(
        task.notebook_task.source == jobs.Source.WORKSPACE
        for task in created_job["tasks"]
    )


def test_ask_job_uses_default_serverless_policy():
    client = Mock()
    client.jobs.create.return_value.job_id = 43
    _use_default_serverless_policy(client, "ask-policy")

    job_id = databricks_runner._create_ask_job(client, "/Workspace/Users/test/AgenticBI/databricks")

    created_job = client.jobs.create.call_args.kwargs
    assert job_id == 43
    assert created_job["job_clusters"][0].serverless_compute.policy_id == "ask-policy"
    assert created_job["environments"][0].spec.base_environment == (
        databricks_runner.SERVERLESS_BASE_ENVIRONMENT
    )


def test_job_creation_fails_when_no_usable_default_policy_exists():
    client = Mock()
    client.serverless_compute_service.list_compute_policies.return_value = [
        SimpleNamespace(is_default=True, can_use=False, compute_policy_id="restricted")
    ]

    with pytest.raises(RuntimeError, match="Aucune politique serverless par défaut utilisable"):
        databricks_runner._create_job(client, "/Workspace/Users/test/AgenticBI/databricks")

    client.jobs.create.assert_not_called()


def test_run_url_targets_the_specific_databricks_job_run(monkeypatch):
    monkeypatch.setattr(
        databricks_runner,
        "get_run_record",
        lambda run_id: {
            "job_id": 321,
            "remote_run_id": 654,
            "workspace_host": "https://adb.example.azuredatabricks.net",
        },
    )

    assert databricks_runner.get_run_url("run-1") == (
        "https://adb.example.azuredatabricks.net/jobs/321/runs/654"
    )


def test_orchestrator_url_targets_the_task_run_not_the_parent_job_run(monkeypatch):
    monkeypatch.setattr(
        databricks_runner,
        "get_run_record",
        lambda run_id: {
            "job_id": 321,
            "remote_run_id": 654,
            "workspace_host": "https://adb.example.azuredatabricks.net",
        },
    )
    client = Mock()
    client.jobs.get_run.return_value.tasks = [
        SimpleNamespace(task_key="setup", run_id=655),
        SimpleNamespace(task_key="orchestrator", run_id=656),
    ]

    assert databricks_runner.get_orchestrator_task_url("run-1", client) == (
        "https://adb.example.azuredatabricks.net/jobs/321/runs/656"
    )
    client.jobs.get_run.assert_called_once_with(654)


def test_pipeline_start_still_prepares_volumes_and_uploads_sources(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(databricks_runner.config, "DATABRICKS_REMOTE_STATE", tmp_path / "remote-state.json")
    monkeypatch.setattr(databricks_runner.config, "DATABRICKS_REMOTE_STATE", tmp_path / "remote-state.json")
    monkeypatch.setattr(databricks_runner, "ensure_volumes", lambda client: calls.append("volumes"))
    monkeypatch.setattr(databricks_runner, "upload_raw_sources", lambda client: calls.append("sources"))
    monkeypatch.setattr(databricks_runner, "deploy_notebooks", lambda client: "/Workspace/Users/test/AgenticBI/databricks")
    monkeypatch.setattr(databricks_runner, "_ensure_job", lambda client, root: 42)
    client = Mock()
    client.secrets.list_scopes.return_value = [
        SimpleNamespace(name=databricks_runner.config.DATABRICKS_SECRET_SCOPE)
    ]
    client.secrets.list_secrets.return_value = [SimpleNamespace(key="hmac-key")]
    client.config.host = "https://adb.example.azuredatabricks.net"
    client.jobs.run_now.return_value.run_id = 654

    record = databricks_runner.start_run("pipeline-run", client=client)

    assert calls == ["volumes", "sources"]
    assert record["status"] == "EN_COURS"
    upload_args, upload_kwargs = client.files.upload.call_args
    assert upload_args[0].endswith("/runs/pipeline-run/status.json")
    assert json.loads(upload_args[1].getvalue())["status"] == "EN_COURS"
    assert upload_kwargs["overwrite"] is True


@pytest.mark.parametrize(
    "gate,decision,current_step,status,steps",
    [
        (
            "H1",
            "APPROUVE",
            "H1",
            "EN_ATTENTE_VALIDATION",
            [
                {"id": "sas", "status": "TERMINE"},
                {"id": "A1_ingestion", "status": "TERMINE"},
                {"id": "H1", "status": "EN_ATTENTE_VALIDATION"},
            ],
        ),
        (
            "",
            "",
            "A3_experiment",
            "ECHEC",
            [
                {"id": "sas", "status": "TERMINE"},
                {"id": "A1_ingestion", "status": "TERMINE"},
                {"id": "H1", "status": "TERMINE"},
                {"id": "A2_qualite", "status": "TERMINE"},
                {"id": "A3_experiment", "status": "ECHEC"},
            ],
        ),
    ],
)
def test_resume_preserves_remote_checkpoints_and_current_stage(
    monkeypatch, tmp_path, gate, decision, current_step, status, steps
):
    state_path = tmp_path / "remote-state.json"
    status_path = "/Volumes/workspace/agentic_bi_landing/staging/runs/pipeline-run/status.json"
    previous_status = {
        "run_id": "pipeline-run",
        "status": status,
        "current_step": current_step,
        "steps": steps,
    }
    monkeypatch.setattr(databricks_runner.config, "DATABRICKS_REMOTE_STATE", state_path)
    databricks_runner._save_state({
        "runs": [{
            "run_id": "pipeline-run",
            "status_path": status_path,
            "status": status,
            "current_step": current_step,
            "started_at": "2026-12-22T10:00:00+01:00",
            "local_steps": {"A7_powerbi": "INACTIF"},
        }],
    })
    monkeypatch.setattr(databricks_runner, "ensure_volumes", lambda client: None)
    monkeypatch.setattr(databricks_runner, "upload_raw_sources", lambda client: None)
    monkeypatch.setattr(databricks_runner, "deploy_notebooks", lambda client: "/Workspace/Users/test/AgenticBI/databricks")
    monkeypatch.setattr(databricks_runner, "_ensure_job", lambda client, root: 42)
    client = Mock()
    client.secrets.list_scopes.return_value = [
        SimpleNamespace(name=databricks_runner.config.DATABRICKS_SECRET_SCOPE)
    ]
    client.secrets.list_secrets.return_value = [SimpleNamespace(key="hmac-key")]
    client.config.host = "https://adb.example.azuredatabricks.net"
    client.files.download.return_value = SimpleNamespace(
        contents=io.BytesIO(json.dumps(previous_status).encode("utf-8"))
    )
    client.jobs.run_now.return_value.run_id = 654

    record = databricks_runner.start_run(
        "pipeline-run",
        gate=gate,
        decision=decision,
        validator="Responsable BI",
        client=client,
    )

    uploaded_status = json.loads(client.files.upload.call_args.args[1].getvalue())
    assert record["current_step"] == current_step
    assert uploaded_status["current_step"] == current_step
    assert uploaded_status["steps"] == steps


def test_run_status_exposes_terminal_job_failure_when_volume_status_is_stale(monkeypatch, tmp_path):
    run_id = "stale-status"
    status_path = "/Volumes/workspace/agentic_bi_landing/staging/runs/stale-status/status.json"
    state_path = tmp_path / "remote-state.json"
    monkeypatch.setattr(databricks_runner.config, "DATABRICKS_REMOTE_STATE", state_path)
    databricks_runner._save_state({
        "runs": [{
            "run_id": run_id,
            "remote_run_id": 987,
            "status_path": status_path,
            "status": "EN_COURS",
            "current_step": "A2_qualite",
        }],
    })
    stale_status = {
        "run_id": run_id,
        "status": "EN_COURS",
        "current_step": "A2_qualite",
        "message": "",
        "steps": [
            {"id": "A1_ingestion", "status": "TERMINE"},
            {"id": "A2_qualite", "status": "EN_COURS"},
        ],
    }
    monkeypatch.setattr(databricks_runner, "_last_remote_state_checks", {})
    monkeypatch.setattr(databricks_runner, "_REMOTE_STATE_CHECK_INTERVAL", 0)
    client = Mock()
    client.files.download.side_effect = lambda _: SimpleNamespace(
        contents=io.BytesIO(json.dumps(stale_status).encode("utf-8"))
    )
    client.jobs.get_run.return_value = SimpleNamespace(state=SimpleNamespace(
        life_cycle_state=SimpleNamespace(value="INTERNAL_ERROR"),
        result_state=SimpleNamespace(value="FAILED"),
        state_message="Task orchestrator failed.",
    ))

    first_status = databricks_runner.read_run_status(run_id, client)
    second_status = databricks_runner.read_run_status(run_id, client)

    assert first_status["status"] == second_status["status"] == "ECHEC"
    assert first_status["steps"][1]["status"] == second_status["steps"][1]["status"] == "ECHEC"
    assert second_status["message"] == "Task orchestrator failed."
    client.jobs.get_run.assert_called_once_with(987)


def test_pipeline_start_rejects_missing_hmac_scope_before_side_effects():
    client = Mock()
    client.secrets.list_scopes.return_value = []

    with pytest.raises(RuntimeError, match="Secret Scope Databricks 'agentic-bi' est absent"):
        databricks_runner.start_run("pipeline-run", client=client)

    client.volumes.create.assert_not_called()
    client.files.upload.assert_not_called()
    client.jobs.run_now.assert_not_called()


def test_pipeline_start_rejects_missing_hmac_key_before_side_effects():
    client = Mock()
    client.secrets.list_scopes.return_value = [
        SimpleNamespace(name=databricks_runner.config.DATABRICKS_SECRET_SCOPE)
    ]
    client.secrets.list_secrets.return_value = []

    with pytest.raises(RuntimeError, match="clé 'hmac-key' est absente"):
        databricks_runner.start_run("pipeline-run", client=client)

    client.volumes.create.assert_not_called()
    client.files.upload.assert_not_called()
    client.jobs.run_now.assert_not_called()
