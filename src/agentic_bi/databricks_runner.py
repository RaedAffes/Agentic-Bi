"""Submit and monitor the Databricks-native notebook workflow."""
from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service import catalog, compute, jobs, workspace

from . import config

PROFILE = "agentic-bi"
JOB_NAME = "Agentic BI - Remote Pipeline"
ASK_JOB_NAME = "Agentic BI - Ask BI NLQ"
SERVERLESS_BASE_ENVIRONMENT = "workspace-base-environments/databricks_ml"
NOTEBOOKS_DIR = config.ROOT / "databricks"
_state_lock = threading.Lock()
_REMOTE_STATE_CHECK_INTERVAL = 5
_last_remote_state_checks: dict[str, float] = {}


def _remote_state_check_due(run_id: str) -> bool:
    now = time.monotonic()
    with _state_lock:
        previous = _last_remote_state_checks.get(run_id)
        if previous is not None and now - previous < _REMOTE_STATE_CHECK_INTERVAL:
            return False
        _last_remote_state_checks[run_id] = now
        if len(_last_remote_state_checks) > 100:
            oldest = min(_last_remote_state_checks, key=_last_remote_state_checks.get)
            del _last_remote_state_checks[oldest]
        return True


def _client() -> WorkspaceClient:
    return WorkspaceClient(profile=PROFILE)


def _validate_volume_path(path: str, expected_catalog: str) -> tuple[str, str, str]:
    parts = path.strip("/").split("/")
    if len(parts) != 4 or parts[0] != "Volumes":
        raise ValueError("Le chemin doit être un volume Unity Catalog: /Volumes/catalog/schema/volume.")
    _, catalog_name, schema_name, volume_name = parts
    identifier = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
    if catalog_name != expected_catalog or not all(
        identifier.fullmatch(value) for value in (catalog_name, schema_name, volume_name)
    ):
        raise ValueError("Le chemin du volume contient un identifiant Unity Catalog invalide.")
    return catalog_name, schema_name, volume_name


def _ensure_volume(client: WorkspaceClient, path: str) -> None:
    catalog_name, schema_name, volume_name = _validate_volume_path(path, config.DATABRICKS_CATALOG)
    client.catalogs.get(catalog_name)
    try:
        client.schemas.get(f"{catalog_name}.{schema_name}")
    except NotFound:
        client.schemas.create(name=schema_name, catalog_name=catalog_name)

    existing = {volume.name for volume in client.volumes.list(catalog_name, schema_name)}
    if volume_name not in existing:
        client.volumes.create(
            catalog_name=catalog_name,
            schema_name=schema_name,
            name=volume_name,
            volume_type=catalog.VolumeType.MANAGED,
        )


def ensure_volumes(client: WorkspaceClient | None = None) -> None:
    active_client = client or _client()
    _ensure_volume(active_client, config.DATABRICKS_RAW_VOLUME)
    _ensure_volume(active_client, config.DATABRICKS_LANDING_VOLUME)


def _workspace_root(client: WorkspaceClient) -> str:
    username = client.current_user.me().user_name
    if not username or "/" in username or "\\" in username:
        raise ValueError("Le profil Databricks ne fournit pas un nom d’utilisateur valide.")
    return f"/Workspace/Users/{username}/AgenticBI"


def deploy_notebooks(client: WorkspaceClient, root: str | None = None) -> str:
    workspace_root = root or _workspace_root(client)
    notebook_root = f"{workspace_root}/databricks"
    client.workspace.mkdirs(notebook_root)
    notebook_files = sorted(NOTEBOOKS_DIR.glob("[0-9][0-9]_*.py"))
    if not notebook_files:
        raise FileNotFoundError(f"Aucun notebook Databricks trouvé dans {NOTEBOOKS_DIR}.")

    for source_path in notebook_files:
        notebook_path = f"{notebook_root}/{source_path.stem}"
        content = base64.b64encode(source_path.read_bytes()).decode("ascii")
        client.workspace.import_(
            notebook_path,
            content=content,
            format=workspace.ImportFormat.SOURCE,
            language=workspace.Language.PYTHON,
            overwrite=True,
        )
    return notebook_root


def upload_raw_sources(client: WorkspaceClient | None = None) -> None:
    active_client = client or _client()
    uploads = (
        (config.RAW_DIR / "connectivite_etablissements.csv", config.DATABRICKS_RAW_VOLUME),
        (config.RAW_DIR / "score_par_competence.csv", config.DATABRICKS_RAW_VOLUME),
        (NOTEBOOKS_DIR / "benchmark_questions.json", config.DATABRICKS_LANDING_VOLUME),
        (NOTEBOOKS_DIR / "nlq_catalog.json", config.DATABRICKS_LANDING_VOLUME),
    )
    file_contents = []
    for source, target_root in uploads:
        if not source.is_file():
            raise FileNotFoundError(f"Fichier source requis absent: {source}")
        contents = source.read_bytes()
        file_contents.append((
            source.name,
            f"{target_root.rstrip('/')}/{source.name}",
            contents,
            hashlib.sha256(contents).hexdigest(),
        ))
    hashes = {name: digest for name, _, _, digest in file_contents}
    with _state_lock:
        state = _load_state()
        if state.get("source_hashes") == hashes:
            return
        import io
        for _, target, contents, _ in file_contents:
            active_client.files.upload(target, io.BytesIO(contents), overwrite=True)
        state["source_hashes"] = hashes
        _save_state(state)


def _load_state() -> dict[str, Any]:
    path = config.DATABRICKS_REMOTE_STATE
    if not path.exists():
        return {
            "job_id": None,
            "ask_job_id": None,
            "workspace_root": None,
            "runs": [],
            "nlq_requests": [],
        }
    with path.open(encoding="utf-8") as handle:
        state = json.load(handle)
    if (
        not isinstance(state, dict)
        or not isinstance(state.get("runs", []), list)
        or not isinstance(state.get("nlq_requests", []), list)
    ):
        raise ValueError("Le fichier local d’état Databricks est invalide.")
    state.setdefault("job_id", None)
    state.setdefault("ask_job_id", None)
    state.setdefault("workspace_root", None)
    state.setdefault("nlq_requests", [])
    return state


def _save_state(state: dict[str, Any]) -> None:
    path = config.DATABRICKS_REMOTE_STATE
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(state, handle, ensure_ascii=False, indent=2)
    os.replace(temporary, path)


def _job_parameters() -> list[jobs.JobParameterDefinition]:
    defaults = {
        "catalog": config.DATABRICKS_CATALOG,
        "schema_prefix": config.DATABRICKS_SCHEMA_PREFIX,
        "raw_path": config.DATABRICKS_RAW_VOLUME,
        "landing_path": config.DATABRICKS_LANDING_VOLUME,
        "secret_scope": config.DATABRICKS_SECRET_SCOPE,
        "run_id": "",
        "status_path": "",
        "gate": "",
        "decision": "",
        "validator": "",
        "comment": "",
    }
    return [jobs.JobParameterDefinition(name=name, default=value) for name, value in defaults.items()]


def _base_parameters(*names: str) -> dict[str, str]:
    return {name: f"{{{{job.parameters.{name}}}}}" for name in names}


def _default_serverless_policy_id(client: WorkspaceClient) -> str:
    policy = next(
        (
            item
            for item in client.serverless_compute_service.list_compute_policies()
            if item.is_default is True
            and item.can_use is True
            and item.compute_policy_id
        ),
        None,
    )
    if policy is None:
        raise RuntimeError("Aucune politique serverless par défaut utilisable n’est configurée dans Databricks.")
    return policy.compute_policy_id


def _require_hmac_secret(client: WorkspaceClient) -> None:
    scope_name = config.DATABRICKS_SECRET_SCOPE
    scopes = {item.name for item in client.secrets.list_scopes()}
    if scope_name not in scopes:
        raise RuntimeError(
            f"Le Secret Scope Databricks '{scope_name}' est absent. "
            "Créez-le avec la clé 'hmac-key' avant de lancer le pipeline."
        )

    keys = {item.key for item in client.secrets.list_secrets(scope_name)}
    if "hmac-key" not in keys:
        raise RuntimeError(
            f"La clé 'hmac-key' est absente du Secret Scope Databricks '{scope_name}'."
        )


def _create_job(client: WorkspaceClient, notebook_root: str) -> int:
    environment_key = "agentic-bi-python"
    serverless_key = "agentic-bi-serverless"
    dependencies = ["numpy", "pandas", "scikit-learn", "scipy", "sqlglot"]
    policy_id = _default_serverless_policy_id(client)
    environment = jobs.JobEnvironment(
        environment_key=environment_key,
        spec=compute.Environment(
            base_environment=SERVERLESS_BASE_ENVIRONMENT,
            dependencies=dependencies,
        ),
    )
    setup_task = jobs.Task(
        task_key="setup",
        job_cluster_key=serverless_key,
        environment_key=environment_key,
        notebook_task=jobs.NotebookTask(
            notebook_path=f"{notebook_root}/00_setup",
            base_parameters=_base_parameters("catalog", "schema_prefix", "raw_path", "landing_path", "secret_scope"),
            source=jobs.Source.WORKSPACE,
        ),
    )
    pipeline_task = jobs.Task(
        task_key="orchestrator",
        depends_on=[jobs.TaskDependency(task_key="setup")],
        job_cluster_key=serverless_key,
        environment_key=environment_key,
        notebook_task=jobs.NotebookTask(
            notebook_path=f"{notebook_root}/08_orchestrateur",
            base_parameters=_base_parameters(
                "catalog", "schema_prefix", "run_id", "status_path", "gate", "decision", "validator", "comment"
            ),
            source=jobs.Source.WORKSPACE,
        ),
    )
    response = client.jobs.create(
        name=JOB_NAME,
        max_concurrent_runs=1,
        parameters=_job_parameters(),
        job_clusters=[
            jobs.JobCluster(
                job_cluster_key=serverless_key,
                serverless_compute=jobs.JobClusterServerlessCompute(policy_id=policy_id),
            )
        ],
        environments=[environment],
        tasks=[setup_task, pipeline_task],
        tags={"application": "agentic-bi"},
    )
    if response.job_id is None:
        raise RuntimeError("Databricks n’a pas retourné l’identifiant du job créé.")
    return response.job_id


def _create_ask_job(client: WorkspaceClient, notebook_root: str) -> int:
    environment_key = "agentic-bi-python"
    serverless_key = "agentic-bi-serverless"
    dependencies = ["sqlglot"]
    policy_id = _default_serverless_policy_id(client)
    environment = jobs.JobEnvironment(
        environment_key=environment_key,
        spec=compute.Environment(
            base_environment=SERVERLESS_BASE_ENVIRONMENT,
            dependencies=dependencies,
        ),
    )
    ask_task = jobs.Task(
        task_key="ask_bi",
        job_cluster_key=serverless_key,
        environment_key=environment_key,
        notebook_task=jobs.NotebookTask(
            notebook_path=f"{notebook_root}/10_ask_bi",
            base_parameters=_base_parameters(
                "catalog", "schema_prefix", "landing_path", "request_id", "question", "output_path"
            ),
            source=jobs.Source.WORKSPACE,
        ),
    )
    parameters = {
        "catalog": config.DATABRICKS_CATALOG,
        "schema_prefix": config.DATABRICKS_SCHEMA_PREFIX,
        "landing_path": config.DATABRICKS_LANDING_VOLUME,
        "request_id": "",
        "question": "",
        "output_path": "",
    }
    response = client.jobs.create(
        name=ASK_JOB_NAME,
        max_concurrent_runs=1,
        parameters=[
            jobs.JobParameterDefinition(name=name, default=value)
            for name, value in parameters.items()
        ],
        job_clusters=[
            jobs.JobCluster(
                job_cluster_key=serverless_key,
                serverless_compute=jobs.JobClusterServerlessCompute(policy_id=policy_id),
            )
        ],
        environments=[environment],
        tasks=[ask_task],
        tags={"application": "agentic-bi", "feature": "nlq"},
    )
    if response.job_id is None:
        raise RuntimeError("Databricks n’a pas retourné l’identifiant du job Ask BI.")
    return response.job_id


def _ensure_ask_job(client: WorkspaceClient, notebook_root: str) -> int:
    with _state_lock:
        state = _load_state()
        job_id = state.get("ask_job_id")
        if job_id is not None:
            try:
                client.jobs.get(int(job_id))
                if state.get("workspace_root") == notebook_root:
                    return int(job_id)
            except NotFound:
                pass

        job_id = _create_ask_job(client, notebook_root)
        state["ask_job_id"] = job_id
        state["workspace_root"] = notebook_root
        _save_state(state)
        return job_id


def _ensure_job(client: WorkspaceClient, notebook_root: str) -> int:
    with _state_lock:
        state = _load_state()
        job_id = state.get("job_id")
        if job_id is not None:
            try:
                client.jobs.get(int(job_id))
                if state.get("workspace_root") == notebook_root:
                    return int(job_id)
            except NotFound:
                pass

        job_id = _create_job(client, notebook_root)
        state["job_id"] = job_id
        state["workspace_root"] = notebook_root
        _save_state(state)
        return job_id


def start_run(
    run_id: str,
    *,
    gate: str = "",
    decision: str = "",
    validator: str = "",
    comment: str = "",
    client: WorkspaceClient | None = None,
) -> dict[str, Any]:
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", run_id):
        raise ValueError("Identifiant de run invalide.")
    previous_record = get_run_record(run_id)
    active_client = client or _client()
    active_client.current_user.me()
    _require_hmac_secret(active_client)
    ensure_volumes(active_client)
    upload_raw_sources(active_client)
    notebook_root = deploy_notebooks(active_client)
    job_id = _ensure_job(active_client, notebook_root)
    status_path = f"{config.DATABRICKS_LANDING_VOLUME.rstrip('/')}/runs/{run_id}/status.json"
    parameters = {
        "catalog": config.DATABRICKS_CATALOG,
        "schema_prefix": config.DATABRICKS_SCHEMA_PREFIX,
        "raw_path": config.DATABRICKS_RAW_VOLUME,
        "landing_path": config.DATABRICKS_LANDING_VOLUME,
        "secret_scope": config.DATABRICKS_SECRET_SCOPE,
        "run_id": run_id,
        "status_path": status_path,
        "gate": gate,
        "decision": decision,
        "validator": validator,
        "comment": comment,
    }
    initial_status = {
        "run_id": run_id,
        "status": "EN_COURS",
        "current_step": gate or "sas",
        "steps": [],
        "message": "Reprise après décision humaine." if gate else "Run Databricks en cours de démarrage.",
        "updated_at": datetime.now().astimezone().isoformat(),
    }
    if previous_record is not None:
        try:
            previous_download = active_client.files.download(status_path)
        except NotFound as exc:
            raise RuntimeError(
                "Impossible de reprendre ce run : son état de progression est introuvable dans Databricks."
            ) from exc
        previous_status = json.loads(previous_download.contents.read().decode("utf-8"))
        if (
            not isinstance(previous_status, dict)
            or previous_status.get("run_id") != run_id
            or not isinstance(previous_status.get("steps"), list)
        ):
            raise ValueError("L’état distant du run est invalide; reprise annulée pour protéger les checkpoints.")
        current_step = gate or previous_status.get("current_step") or previous_record.get("current_step") or "sas"
        initial_status = {
            **previous_status,
            "run_id": run_id,
            "status": "EN_COURS",
            "current_step": current_step,
            "steps": previous_status["steps"],
            "message": "Reprise après décision humaine." if gate else "Reprise au dernier checkpoint.",
            "updated_at": datetime.now().astimezone().isoformat(),
        }
    active_client.files.upload(
        status_path,
        io.BytesIO(json.dumps(initial_status, ensure_ascii=False).encode("utf-8")),
        overwrite=True,
    )
    waiter = active_client.jobs.run_now(
        job_id=int(job_id),
        job_parameters=parameters,
        idempotency_token=f"agentic-bi-{run_id}-{uuid.uuid4().hex}"[:64],
    )
    remote_run_id = waiter.run_id
    if remote_run_id is None:
        raise RuntimeError("Databricks n’a pas retourné l’identifiant du run lancé.")
    record = {
        "run_id": run_id,
        "job_id": int(job_id),
        "remote_run_id": int(remote_run_id),
        "workspace_host": active_client.config.host,
        "status_path": status_path,
        "status": "EN_COURS",
        "current_step": initial_status["current_step"],
        "gate": gate or None,
        "started_at": None,
        "local_steps": {"A7_powerbi": "INACTIF"},
    }
    with _state_lock:
        state = _load_state()
        previous = next((entry for entry in state["runs"] if entry.get("run_id") == run_id), {})
        record["started_at"] = previous.get("started_at") or datetime.now().astimezone().isoformat()
        record["local_steps"] = previous.get("local_steps", record["local_steps"])
        runs = [entry for entry in state["runs"] if entry.get("run_id") != run_id]
        runs.insert(0, record)
        state["runs"] = runs[:50]
        _save_state(state)
    return record


def start_ask(request_id: str, question: str, client: WorkspaceClient | None = None) -> dict[str, Any]:
    if not re.fullmatch(r"[a-f0-9]{32}", request_id):
        raise ValueError("Identifiant de question invalide.")
    normalized_question = question.strip()
    if not 3 <= len(normalized_question) <= 500:
        raise ValueError("La question doit contenir entre 3 et 500 caractères.")

    active_client = client or _client()
    active_client.current_user.me()
    _ensure_volume(active_client, config.DATABRICKS_LANDING_VOLUME)
    catalog_path = NOTEBOOKS_DIR / "nlq_catalog.json"
    if not catalog_path.is_file():
        raise FileNotFoundError(f"Catalogue NLQ requis absent: {catalog_path}")
    import io
    active_client.files.upload(
        f"{config.DATABRICKS_LANDING_VOLUME.rstrip('/')}/nlq_catalog.json",
        io.BytesIO(catalog_path.read_bytes()),
        overwrite=True,
    )
    notebook_root = deploy_notebooks(active_client)
    job_id = _ensure_ask_job(active_client, notebook_root)
    output_path = f"{config.DATABRICKS_LANDING_VOLUME.rstrip('/')}/runs/nlq/{request_id}.json"
    parameters = {
        "catalog": config.DATABRICKS_CATALOG,
        "schema_prefix": config.DATABRICKS_SCHEMA_PREFIX,
        "landing_path": config.DATABRICKS_LANDING_VOLUME,
        "request_id": request_id,
        "question": normalized_question,
        "output_path": output_path,
    }
    waiter = active_client.jobs.run_now(
        job_id=int(job_id),
        job_parameters=parameters,
        idempotency_token=f"agentic-bi-nlq-{request_id}"[:64],
    )
    remote_run_id = waiter.run_id
    if remote_run_id is None:
        raise RuntimeError("Databricks n’a pas retourné l’identifiant du run Ask BI.")
    record = {
        "request_id": request_id,
        "job_id": int(job_id),
        "remote_run_id": int(remote_run_id),
        "workspace_host": active_client.config.host,
        "output_path": output_path,
        "status": "EN_COURS",
        "started_at": datetime.now().astimezone().isoformat(),
    }
    with _state_lock:
        state = _load_state()
        requests = [item for item in state.get("nlq_requests", []) if item.get("request_id") != request_id]
        requests.insert(0, record)
        state["nlq_requests"] = requests[:100]
        _save_state(state)
    return record


def get_ask_record(request_id: str) -> dict[str, Any] | None:
    with _state_lock:
        return next(
            (item for item in _load_state().get("nlq_requests", []) if item.get("request_id") == request_id),
            None,
        )


def get_ask_url(request_id: str) -> str | None:
    record = get_ask_record(request_id)
    if record is None:
        return None
    parsed_host = urlsplit(record.get("workspace_host") or "")
    if parsed_host.scheme != "https" or not parsed_host.netloc or parsed_host.username or parsed_host.password:
        return None
    job_id = record.get("job_id")
    remote_run_id = record.get("remote_run_id")
    if not isinstance(job_id, int) or not isinstance(remote_run_id, int):
        return None
    return f"{parsed_host.scheme}://{parsed_host.netloc}/jobs/{job_id}/runs/{remote_run_id}"


def read_ask_status(request_id: str, client: WorkspaceClient | None = None) -> dict[str, Any]:
    record = get_ask_record(request_id)
    if record is None:
        raise KeyError(request_id)
    active_client = client or _client()
    try:
        download = active_client.files.download(record["output_path"])
    except NotFound:
        remote_run = active_client.jobs.get_run(record["remote_run_id"])
        remote_state = remote_run.state
        lifecycle = getattr(remote_state, "life_cycle_state", None)
        lifecycle_value = getattr(lifecycle, "value", lifecycle)
        result_state = getattr(remote_state, "result_state", None)
        result_value = getattr(result_state, "value", result_state)
        if lifecycle_value in {"PENDING", "QUEUED", "RUNNING", "TERMINATING", "WAITING_FOR_RETRY"}:
            return {**record, "status": "EN_COURS"}
        if result_value == "FAILED":
            return {
                **record,
                "status": "ECHEC",
                "message": "Le traitement de la question a échoué dans Databricks.",
            }
        raise RuntimeError("Le job Ask BI a terminé sans enregistrer son résultat.")

    payload = json.loads(download.contents.read().decode("utf-8"))
    if not isinstance(payload, dict) or payload.get("request_id") != request_id:
        raise ValueError("Le résultat Databricks ne correspond pas à la question demandée.")
    if not isinstance(payload.get("resultat"), list):
        raise ValueError("Le résultat Databricks contient un format inattendu.")
    return {**record, **payload, "status": "TERMINE"}


def list_run_records() -> list[dict[str, Any]]:
    with _state_lock:
        return list(_load_state()["runs"])


def get_run_record(run_id: str) -> dict[str, Any] | None:
    return next((entry for entry in list_run_records() if entry.get("run_id") == run_id), None)


def get_run_url(run_id: str) -> str | None:
    record = get_run_record(run_id)
    if record is None:
        return None
    workspace_host = record.get("workspace_host")
    parsed_host = urlsplit(workspace_host or "")
    if parsed_host.scheme != "https" or not parsed_host.netloc or parsed_host.username or parsed_host.password:
        return None
    job_id = record.get("job_id")
    remote_run_id = record.get("remote_run_id")
    if not isinstance(job_id, int) or not isinstance(remote_run_id, int):
        return None
    return f"{parsed_host.scheme}://{parsed_host.netloc}/jobs/{job_id}/runs/{remote_run_id}"


def get_orchestrator_task_url(run_id: str, client: WorkspaceClient | None = None) -> str | None:
    record = get_run_record(run_id)
    if record is None:
        return None
    workspace_host = record.get("workspace_host")
    parsed_host = urlsplit(workspace_host or "")
    job_id = record.get("job_id")
    remote_run_id = record.get("remote_run_id")
    if (
        parsed_host.scheme != "https"
        or not parsed_host.netloc
        or parsed_host.username
        or parsed_host.password
        or not isinstance(job_id, int)
        or not isinstance(remote_run_id, int)
    ):
        return None
    remote_run = (client or _client()).jobs.get_run(remote_run_id)
    task_run_id = next(
        (
            task.run_id
            for task in (remote_run.tasks or [])
            if task.task_key == "orchestrator" and isinstance(task.run_id, int)
        ),
        None,
    )
    if task_run_id is None:
        return None
    return f"{parsed_host.scheme}://{parsed_host.netloc}/jobs/{job_id}/runs/{task_run_id}"


def read_run_status(run_id: str, client: WorkspaceClient | None = None) -> dict[str, Any]:
    record = get_run_record(run_id)
    if record is None:
        raise KeyError(run_id)
    active_client = client or _client()
    try:
        download = active_client.files.download(record["status_path"])
    except NotFound:
        remote_run = active_client.jobs.get_run(record["remote_run_id"])
        remote_state = remote_run.state
        lifecycle = getattr(remote_state, "life_cycle_state", None)
        lifecycle_value = getattr(lifecycle, "value", lifecycle)
        result_state = getattr(remote_state, "result_state", None)
        result_value = getattr(result_state, "value", result_state)
        if lifecycle_value in {"PENDING", "QUEUED", "RUNNING", "TERMINATING", "WAITING_FOR_RETRY"}:
            return {
                **record,
                "status": "EN_COURS",
                "steps": [],
                "message": "Run Databricks en cours de démarrage.",
            }
        if result_value == "FAILED":
            return {
                **record,
                "status": "ECHEC",
                "steps": [],
                "message": remote_state.state_message if remote_state else "Le job Databricks a échoué.",
            }
        raise RuntimeError("Le job a terminé sans écrire son état distant.")
    payload = json.loads(download.contents.read().decode("utf-8"))
    if not isinstance(payload, dict) or payload.get("run_id") != run_id:
        raise ValueError("L’état reçu du volume Databricks ne correspond pas au run demandé.")
    if payload.get("status") == "EN_COURS":
        if record.get("observed_terminal_run_id") == record.get("remote_run_id"):
            payload["status"] = record["status"]
            payload["current_step"] = record.get("current_step") or payload.get("current_step")
            payload["message"] = record.get("message") or payload.get("message")
            payload["steps"] = record.get("observed_terminal_steps", payload.get("steps", []))
        elif _remote_state_check_due(run_id):
            remote_run = active_client.jobs.get_run(record["remote_run_id"])
            remote_state = remote_run.state
            lifecycle = getattr(remote_state, "life_cycle_state", None)
            lifecycle_value = getattr(lifecycle, "value", lifecycle)
            result = getattr(remote_state, "result_state", None)
            result_value = getattr(result, "value", result)
            terminal_failure = result_value in {"FAILED", "TIMEDOUT", "CANCELED", "CANCELLED"} or (
                lifecycle_value in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}
                and result_value != "SUCCESS"
            )
            completed_without_status = (
                lifecycle_value in {"TERMINATED", "SKIPPED"}
                and result_value == "SUCCESS"
            )
            if terminal_failure or completed_without_status:
                message = (
                    getattr(remote_state, "state_message", None)
                    or "Le job Databricks s’est terminé sans finaliser l’état du pipeline."
                )
                current_step = payload.get("current_step") or record.get("current_step")
                payload.update({
                    "status": "ECHEC",
                    "current_step": current_step,
                    "message": message,
                    "updated_at": datetime.now().astimezone().isoformat(),
                })
                for step in payload.get("steps", []):
                    if step.get("id") == current_step and step.get("status") in {"INACTIF", "EN_COURS"}:
                        step["status"] = "ECHEC"
                        step["message"] = message
                        break
                record["observed_terminal_run_id"] = record.get("remote_run_id")
                record["observed_terminal_steps"] = payload.get("steps", [])
                record["status"] = "ECHEC"
                record["current_step"] = current_step
                record["message"] = message
    with _state_lock:
        state = _load_state()
        for entry in state["runs"]:
            if entry.get("run_id") == run_id:
                for key in (
                    "status",
                    "current_step",
                    "message",
                    "observed_terminal_run_id",
                    "observed_terminal_steps",
                ):
                    if key in payload:
                        entry[key] = payload[key]
                    elif key in record:
                        entry[key] = record[key]
                entry["updated_at"] = payload.get("updated_at")
                break
        _save_state(state)
    return {**record, **payload}


def _download_powerbi_exports(client: WorkspaceClient) -> None:
    from .agents.a7_powerbi import REQUIRED_TABLES

    export_root = f"{config.DATABRICKS_LANDING_VOLUME.rstrip('/')}/powerbi_export"
    local_export = config.OUTPUTS_DIR / "powerbi_export"
    local_export.mkdir(parents=True, exist_ok=True)
    for table in REQUIRED_TABLES:
        remote_directory = f"{export_root}/{table}"
        files = [
            item for item in client.files.list_directory_contents(remote_directory)
            if not item.is_directory and item.path.lower().endswith(".csv")
        ]
        if len(files) != 1:
            raise RuntimeError(f"Export Databricks ambigu ou absent pour la table {table}.")
        response = client.files.download(files[0].path)
        (local_export / f"{table}.csv").write_bytes(response.contents.read())
    model = client.files.download(f"{export_root}/_model.json")
    (local_export / "_model.json").write_bytes(model.contents.read())


def _set_local_step(run_id: str, status: str) -> None:
    with _state_lock:
        state = _load_state()
        for record in state["runs"]:
            if record.get("run_id") == run_id:
                record.setdefault("local_steps", {})["A7_powerbi"] = status
                _save_state(state)
                return
        raise KeyError(run_id)


def ensure_powerbi(run_id: str, client: WorkspaceClient | None = None) -> str:
    record = get_run_record(run_id)
    if record is None:
        raise KeyError(run_id)
    state = record.get("local_steps", {}).get("A7_powerbi", "INACTIF")
    if state in {"EN_COURS", "TERMINE"}:
        return state
    active_client = client or _client()
    _set_local_step(run_id, "EN_COURS")
    try:
        _download_powerbi_exports(active_client)
        from .agents.a7_powerbi import run as generate_powerbi

        generate_powerbi(run_id)
    except (DatabricksError, OSError, RuntimeError, ValueError):
        _set_local_step(run_id, "ECHEC")
        raise
    _set_local_step(run_id, "TERMINE")
    return "TERMINE"
