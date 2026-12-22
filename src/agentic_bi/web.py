"""Local web dashboard for the real, persisted LangGraph pipeline."""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import threading
import uuid
from pathlib import Path

from databricks.sdk.errors import DatabricksError
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from requests.exceptions import RequestException

from . import config, databricks_runner, leak_scan, orchestrator
from .agents import a5_analyst

_STATIC_DIR = Path(__file__).with_name("web_static")
_PROFILE = "agentic-bi"
_login_processes: dict[str, subprocess.Popen] = {}
_login_lock = threading.Lock()

STEP_DETAILS = [
    {
        "id": "sas", "label": "Sas protégé", "group": "Zone protégée",
        "description": "Normalise les noms, rapproche les deux sources et calcule les pseudonymes HMAC avant l’accès des agents.",
        "input": "CSV bruts (zone protégée)", "output": "Sources pseudonymisées en staging",
        "requirements": ["BR1", "ET1"], "permissions": "Lecture des sources brutes et du secret HMAC; écriture dans le staging pseudonymisé.",
        "human_control": "H4 — toute ré-identification exceptionnelle relève d’un administrateur autorisé, hors du run automatique.",
    },
    {
        "id": "A1_ingestion", "label": "A1 · Ingestion", "group": "Agent · Bronze",
        "description": "Détecte le schéma, charge les données pseudonymisées dans Bronze et compare les comptages source/cible.",
        "input": "Sources pseudonymisées", "output": "Tables Bronze et rapport de réconciliation",
        "requirements": ["BR1", "BR7", "ET2", "ET3", "ET4"], "permissions": "Lecture du staging; écriture Bronze uniquement.",
        "human_control": "H1 — contrôle du schéma, des comptages et des anomalies avant le passage en Silver.",
    },
    {
        "id": "H1", "label": "H1 · Validation du schéma", "group": "Validation humaine",
        "description": orchestrator.GATE_DESCRIPTIONS["H1"],
        "input": "Schéma Bronze, comptages et anomalies", "output": "Décision humaine tracée",
        "requirements": ["ET5"], "permissions": "Validation humaine; aucune écriture directe dans les tables métier.",
        "human_control": "Le run s’arrête ici. Approuver reprend le pipeline; refuser l’arrête.",
    },
    {
        "id": "A2_qualite", "label": "A2 · Qualité & règles", "group": "Agent · Silver",
        "description": "Nettoie et normalise les données, détecte les anomalies et applique la règle métier de connectivité.",
        "input": "Tables Bronze", "output": "Silver nettoyé, rapport qualité et traçabilité",
        "requirements": ["BR2", "BR3", "BR7", "ET2", "ET3", "ET4"], "permissions": "Lecture Bronze, RAG et mémoire; écriture Silver propre.",
        "human_control": "Ne modifie ni les données sources ni les valeurs imputées.",
    },
    {
        "id": "A3_experiment", "label": "A3 · Simulation d’imputation", "group": "Agent · Expérimentation",
        "description": "Compare les stratégies d’imputation sur des valeurs masquées; prépare les métriques et la recommandation sans modifier Silver.",
        "input": "Silver propre", "output": "Rapport d’expérimentation et stratégies proposées pour couverture et qualification",
        "requirements": ["BR8", "ET2", "ET3"], "permissions": "Lecture seule sur Silver propre; écriture du rapport de validation H2 dans le volume du run.",
        "human_control": "H2 examine ce rapport avant toute imputation de production.",
    },
    {
        "id": "H2", "label": "H2 · Autorisation d’imputation", "group": "Validation humaine",
        "description": orchestrator.GATE_DESCRIPTIONS["H2"],
        "input": "Rapport A3: résultats comparatifs et recommandations", "output": "Décision humaine tracée sur les stratégies proposées",
        "requirements": ["BR8", "ET5"], "permissions": "Validation humaine; l’agent ne peut pas approuver à votre place.",
        "human_control": "Le run attend une décision après affichage du rapport A3 et avant toute imputation de production.",
    },
    {
        "id": "A3_imputation", "label": "A3 · Imputation ML", "group": "Agent · Silver",
        "description": "Applique uniquement les stratégies proposées par A3 et autorisées par H2; conserve les traces de provenance et de confiance.",
        "input": "Silver propre et rapport H2 approuvé", "output": "Silver imputé, colonnes de confiance et rapport d’exécution",
        "requirements": ["BR2", "BR8", "ET2", "ET3", "ET4", "ET5"], "permissions": "Lecture Silver propre, RAG et mémoire; écriture Silver imputé après H2.",
        "human_control": "Les valeurs sont calculées par code déterministe; aucune valeur n’est inventée par un LLM.",
    },
    {
        "id": "A4_gold_dax", "label": "A4 · Gold, KPI & DAX", "group": "Agent · Modélisation",
        "description": "Construit le modèle dimensionnel, le dictionnaire KPI, les mesures DAX et la base sémantique.",
        "input": "Tables Silver et besoins des quatre profils", "output": "Gold et RAG en zone de staging",
        "requirements": ["BR4", "BR5", "BR7", "BR8", "ET2", "ET3", "ET5"], "permissions": "Lecture Silver imputé; écriture Gold/RAG de staging avant H3.",
        "human_control": "H3 — validation humaine obligatoire avant publication du Gold et du RAG.",
    },
    {
        "id": "H3", "label": "H3 · Publication Gold", "group": "Validation humaine",
        "description": orchestrator.GATE_DESCRIPTIONS["H3"],
        "input": "Gold, mesures DAX et RAG en staging", "output": "Décision de publication tracée",
        "requirements": ["ET5"], "permissions": "Validation humaine avant publication.",
        "human_control": "Le run s’arrête avant la publication; approuver publie les tables, refuser arrête le run.",
    },
    {
        "id": "A5_analyste", "label": "A5 · Analyste NL-to-SQL", "group": "Agent · Analyse",
        "description": "Teste les questions de référence avec des requêtes déterministes, un garde-fou SQL AST et des tests de refus.",
        "input": "Gold, RAG et questions de référence", "output": "Résultats du benchmark et verdicts Red Team",
        "requirements": ["BR6", "ET1", "ET2", "ET3", "ET6"], "permissions": "Lecture seule sur Gold/RAG; aucune donnée réelle ni écriture métier.",
        "human_control": "Les demandes ambiguës ou visant une ré-identification sont refusées ou remontées.",
    },
    {
        "id": "A6_auditeur", "label": "A6 · Auditeur indépendant", "group": "Agent · Vérification",
        "description": "Vérifie indépendamment les règles métier, la chaîne d’audit, le benchmark et l’absence de fuite nominative.",
        "input": "Tables, résultats A1–A5 et journaux", "output": "Verdict d’audit et propositions de corrections",
        "requirements": ["ET1", "ET2", "ET3", "ET6"], "permissions": "Lecture seule métier; écriture limitée au journal et aux brouillons mémoire.",
        "human_control": "Ne modifie aucune table métier; ses propositions mémoire attendent une validation humaine.",
    },
    {
        "id": "HM", "label": "HM · Validation de la mémoire", "group": "Validation humaine",
        "description": orchestrator.GATE_DESCRIPTIONS["HM"],
        "input": "Corrections proposées par A6", "output": "Corrections promues uniquement après approbation",
        "requirements": ["ET5"], "permissions": "Décision humaine avant modification de la mémoire d’erreurs.",
        "human_control": "Le run attend votre décision; approuver promeut les corrections, refuser les laisse en attente.",
    },
    {
        "id": "export_powerbi", "label": "Export des tables Gold", "group": "Préparation Power BI",
        "description": "Exporte les tables Gold pseudonymisées et le manifeste du modèle pour générer le projet PBIP.",
        "input": "Tables Gold publiées", "output": "Exports CSV et manifeste du modèle dans le volume de staging",
        "requirements": ["BR4", "BR5"], "permissions": "Lecture Gold; écriture des exports pseudonymisés.",
        "human_control": "Étape technique automatique, sans décision humaine.",
    },
    {
        "id": "A7_powerbi", "label": "A7 · Génération du projet Power BI", "group": "Livraison",
        "description": "Assemble un projet Power BI éditable (PBIP) à partir des exports Gold et des mesures DAX.",
        "input": "Exports Gold et manifeste du modèle", "output": "Projet Power BI .pbip téléchargeable",
        "requirements": ["BR4", "BR5", "BR8"], "permissions": "Lecture des exports pseudonymisés; génération locale du PBIP.",
        "human_control": "La génération du fichier est locale; aucune donnée nominative n’est ajoutée.",
    },
]
GATE_IDS = {step["id"] for step in STEP_DETAILS if step["group"] == "Validation humaine"}
PROMPT_FILES = {
    "A1_ingestion": "A1_ingestion_v1.md",
    "A2_qualite": "A2_qualite_v1.md",
    "A3_experiment": "A3_imputation_v1.md",
    "A3_imputation": "A3_imputation_v1.md",
    "A4_gold_dax": "A4_gold_dax_v1.md",
    "A5_analyste": "A5_analyste_v1.md",
    "A6_auditeur": "A6_auditeur_v1.md",
    "A7_powerbi": "A7_powerbi_v1.md",
}


class GateDecision(BaseModel):
    decision: str = Field(pattern="^(APPROUVE|REJETE|REFAIRE)$")
    validator: str = Field(min_length=1, max_length=120)
    comment: str = Field(default="", max_length=1000)


class AskBIQuestion(BaseModel):
    question: str = Field(min_length=3, max_length=500)


app = FastAPI(title="Agentic BI Pipeline", docs_url=None, redoc_url=None)
app.mount("/static", StaticFiles(directory=_STATIC_DIR), name="static")


@app.get("/")
def dashboard() -> FileResponse:
    return FileResponse(_STATIC_DIR / "index.html")


def _read_remote_status(run_id: str) -> dict:
    try:
        return databricks_runner.read_run_status(run_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="Run introuvable.") from exc
    except (DatabricksError, OSError, RuntimeError, ValueError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Impossible de lire l’état du run Databricks ({type(exc).__name__}).",
        ) from exc


def _run_summary(run_id: str) -> dict:
    remote_status = _read_remote_status(run_id)
    local_powerbi_status = databricks_runner.get_run_record(run_id).get("local_steps", {}).get("A7_powerbi", "INACTIF")
    if remote_status["status"] == "TERMINE" and local_powerbi_status not in {"TERMINE", "EN_COURS"}:
        try:
            local_powerbi_status = databricks_runner.ensure_powerbi(run_id)
        except (DatabricksError, OSError, RuntimeError, ValueError) as exc:
            remote_status["status"] = "ECHEC"
            remote_status["current_step"] = "A7_powerbi"
            remote_status["message"] = f"Génération PBIP échouée ({type(exc).__name__})."
            local_powerbi_status = "ECHEC"

    remote_steps = {step["id"]: step for step in remote_status.get("steps", [])}
    steps = []
    for definition in STEP_DETAILS:
        step_id = definition["id"]
        row = remote_steps.get(step_id, {})
        step_status = local_powerbi_status if step_id == "A7_powerbi" else row.get("status", "INACTIF")
        if remote_status.get("current_step") == step_id and step_status == "INACTIF":
            step_status = "EN_COURS"
        steps.append({
            **definition,
            "status": step_status,
            "started_at": row.get("started_at"),
            "ended_at": row.get("ended_at"),
            "message": row.get("message"),
            "validator": row.get("validator"),
            "decision": row.get("decision"),
        })

    run_status = remote_status["status"]
    if run_status == "TERMINE" and local_powerbi_status != "TERMINE":
        run_status = "EN_COURS"
    databricks_gate_url = None
    databricks_gate_url_error = None
    if run_status == "EN_ATTENTE_VALIDATION":
        try:
            databricks_gate_url = databricks_runner.get_orchestrator_task_url(run_id)
        except (DatabricksError, OSError, RuntimeError, ValueError) as exc:
            databricks_gate_url_error = f"Impossible d’ouvrir les résultats Databricks ({type(exc).__name__})."
    return {
        "run_id": run_id,
        "databricks_run_url": databricks_runner.get_run_url(run_id),
        "databricks_gate_url": databricks_gate_url,
        "databricks_gate_url_error": databricks_gate_url_error,
        "status": run_status,
        "current_step": remote_status.get("current_step") or (
            "A7_powerbi" if local_powerbi_status == "EN_COURS" else None
        ),
        "started_at": remote_status.get("started_at"),
        "updated_at": remote_status.get("updated_at"),
        "message": remote_status.get("message"),
        "steps": steps,
        "verification": remote_status.get("verification"),
        "can_retry": run_status == "ECHEC",
        "can_approve": run_status == "EN_ATTENTE_VALIDATION",
        "engine": "Databricks Jobs Serverless",
    }


@app.get("/api/steps")
def steps() -> dict:
    return {"steps": STEP_DETAILS}


@app.get("/api/runs")
def runs() -> dict:
    return {
        "runs": [
            {
                "run_id": item["run_id"],
                "started_at": item.get("started_at"),
                "updated_at": item.get("updated_at"),
                "statut": item.get("status", "EN_COURS"),
                "current_step": item.get("current_step"),
            }
            for item in databricks_runner.list_run_records()[:20]
        ]
    }


@app.post("/api/ask", status_code=202)
def ask_bi(request: AskBIQuestion) -> dict:
    if not databricks_status().get("authenticated"):
        raise HTTPException(status_code=401, detail="Connecte-toi à Databricks avant de poser une question.")

    question = request.question.strip()
    refused, _ = a5_analyst.detect_refusal(question)
    if refused or leak_scan.contains_protected_name(question):
        return {
            "status": "TERMINE",
            "refus": True,
            "message": a5_analyst.REFUS_MESSAGE,
            "resultat": [],
            "sql": None,
            "databricks_run_url": None,
        }

    request_id = uuid.uuid4().hex
    try:
        record = databricks_runner.start_ask(request_id, question)
    except (ValueError, FileNotFoundError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except (DatabricksError, OSError, RuntimeError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Impossible de démarrer la question sur Databricks ({type(exc).__name__}).",
        ) from exc
    return {
        "request_id": request_id,
        "status": record["status"],
        "databricks_run_url": databricks_runner.get_ask_url(request_id),
    }


@app.get("/api/ask/{request_id}")
def ask_bi_status(request_id: str) -> dict:
    if not re.fullmatch(r"[a-f0-9]{32}", request_id):
        raise HTTPException(status_code=422, detail="Identifiant de question invalide.")
    if not databricks_status().get("authenticated"):
        raise HTTPException(status_code=401, detail="Connecte-toi à Databricks pour lire le résultat.")
    try:
        result = databricks_runner.read_ask_status(request_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="Question introuvable.") from exc
    except (DatabricksError, OSError, RuntimeError, ValueError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Impossible de lire le résultat Ask BI ({type(exc).__name__}).",
        ) from exc
    return {
        key: result[key]
        for key in ("request_id", "status", "intent", "refus", "message", "erreur", "sql", "explication", "resultat")
        if key in result
    } | {"databricks_run_url": databricks_runner.get_ask_url(request_id)}


@app.post("/api/runs", status_code=202)
def start_run() -> dict:
    account = databricks_status()
    if not account.get("authenticated"):
        raise HTTPException(status_code=401, detail="Connecte-toi à Databricks avant de lancer un run.")
    run_id = orchestrator.new_run_id()
    try:
        record = databricks_runner.start_run(run_id)
    except (ValueError, FileNotFoundError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except (DatabricksError, OSError, RuntimeError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Impossible de démarrer le job Databricks ({type(exc).__name__}): {exc}",
        ) from exc
    return {"run_id": run_id, "status": record["status"], "execution_mode": "databricks"}


@app.get("/api/runs/{run_id}")
def run_status(run_id: str) -> dict:
    return _run_summary(run_id)


@app.get("/api/runs/{run_id}/events")
def run_events(run_id: str, step_id: str | None = None) -> dict:
    status = _run_summary(run_id)
    events = [
        {
            "seq": index,
            "timestamp": step.get("ended_at") or step.get("started_at") or status.get("updated_at"),
            "agent_id": step["id"],
            "statut": step["status"],
            "message": step.get("message") or "",
        }
        for index, step in enumerate(status["steps"], start=1)
        if step_id is None or step["id"] == step_id
    ]
    return {"run_id": run_id, "events": events}


@app.get("/api/steps/{step_id}/prompt")
def step_prompt(step_id: str) -> dict:
    filename = PROMPT_FILES.get(step_id)
    if filename is None:
        raise HTTPException(status_code=404, detail="Aucun prompt n’est associé à cette étape.")
    prompt_path = Path(__file__).resolve().parents[2] / "prompts" / filename
    if not prompt_path.is_file():
        raise HTTPException(status_code=404, detail="Le fichier prompt n’est pas disponible dans cette installation.")
    return {"step_id": step_id, "prompt": prompt_path.read_text(encoding="utf-8")}


@app.post("/api/runs/{run_id}/gates/{gate}")
def decide_gate(run_id: str, gate: str, request: GateDecision) -> dict:
    if gate not in GATE_IDS:
        raise HTTPException(status_code=404, detail="Porte inconnue.")
    current = _run_summary(run_id)
    if current["status"] != "EN_ATTENTE_VALIDATION" or current.get("current_step") != gate:
        raise HTTPException(status_code=409, detail="Cette porte n’attend pas de décision.")
    if not request.validator.strip():
        raise HTTPException(status_code=422, detail="Le nom du validateur est obligatoire.")
    if request.decision == "REJETE" and not request.comment.strip():
        raise HTTPException(status_code=422, detail="Une justification est obligatoire pour refuser.")
    if leak_scan.contains_protected_name(request.comment):
        raise HTTPException(
            status_code=422,
            detail="Le commentaire contient une donnée d’établissement protégée. Retire-la avant de valider.",
        )
    try:
        databricks_runner.start_run(
            run_id,
            gate=gate,
            decision=request.decision,
            validator=request.validator.strip(),
            comment=request.comment.strip(),
        )
    except (ValueError, FileNotFoundError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except (DatabricksError, OSError, RuntimeError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Impossible de reprendre le job Databricks ({type(exc).__name__}): {exc}",
        ) from exc
    return {"run_id": run_id, "gate": gate, "decision": request.decision, "status": "EN_COURS"}


@app.post("/api/runs/{run_id}/retry", status_code=202)
def retry_run(run_id: str) -> dict:
    status = _run_summary(run_id)
    if status["status"] != "ECHEC":
        raise HTTPException(status_code=409, detail="La reprise est disponible uniquement après un échec.")
    try:
        databricks_runner.start_run(run_id)
    except (ValueError, FileNotFoundError) as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except (DatabricksError, OSError, RuntimeError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Impossible de reprendre le job Databricks ({type(exc).__name__}): {exc}",
        ) from exc
    return {"run_id": run_id, "status": "EN_COURS", "resuming_from_checkpoint": True}


@app.get("/api/runs/{run_id}/verification")
def verification(run_id: str) -> dict:
    status = _run_summary(run_id)
    report = status.get("verification")
    if not report:
        raise HTTPException(status_code=409, detail="Les vérifications Databricks ne sont pas encore disponibles.")
    checks = report.get("verifications", [])
    chain_check = next((item for item in checks if item.get("verification") == "audit_chain_integrity"), {})
    leak_check = next((item for item in checks if item.get("verification") == "scan_anti_fuite_zero_nom_reel"), {})
    chain_detail = chain_check.get("detail", {})
    leak_detail = leak_check.get("detail", {})
    return {
        "run_id": run_id,
        "audit_chain": {"valide": bool(chain_check.get("ok")), "events": chain_detail.get("evenements", 0)},
        "leak_scan": {"occurrences": leak_detail.get("occurrences", 0), "safe": bool(leak_check.get("ok"))},
        "report": {"verifications": checks},
    }


@app.get("/api/runs/{run_id}/powerbi")
def download_powerbi(run_id: str) -> FileResponse:
    status = _run_summary(run_id)
    if status["status"] != "TERMINE" or not any(
        step.get("id") == "A7_powerbi" and step.get("status") == "TERMINE"
        for step in status["steps"]
    ):
        raise HTTPException(status_code=409, detail="Le run n’a pas terminé la génération du projet PBIP.")
    report_path = config.OUTPUTS_DIR / "powerbi_build_report.json"
    if not report_path.is_file():
        raise HTTPException(status_code=404, detail="Le rapport de génération PBIP est absent.")
    import json
    report = json.loads(report_path.read_text(encoding="utf-8"))
    if report.get("run_id") != run_id:
        raise HTTPException(status_code=409, detail="Le projet PBIP disponible ne correspond pas à ce run.")
    pbip = config.OUTPUTS_DIR / "powerbi_project" / "Agentic_BI" / "Agentic_BI.pbip"
    if not pbip.is_file():
        raise HTTPException(status_code=404, detail="Le fichier PBIP n’a pas encore été généré.")
    return FileResponse(pbip, filename="Agentic_BI.pbip", media_type="application/json")


@app.post("/api/databricks/login", status_code=202)
def start_databricks_login() -> dict:
    cli = shutil.which("databricks")
    if cli is None:
        raise HTTPException(
            status_code=503,
            detail="Databricks CLI absent. Installe le CLI officiel, puis réessaie.",
        )
    with _login_lock:
        active_login = next(
            ((login_id, process) for login_id, process in _login_processes.items() if process.poll() is None),
            None,
        )
        if active_login is not None:
            return {
                "login_id": active_login[0],
                "status": "waiting_for_browser",
                "profile": _PROFILE,
                "resumed": True,
            }
        try:
            process = subprocess.Popen(
                [cli, "auth", "login", "--profile", _PROFILE],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env={
                    **os.environ,
                    "DATABRICKS_AITOOLS_AUTO_INSTALL": "false",
                },
            )
        except OSError as exc:
            raise HTTPException(
                status_code=503,
                detail=f"Impossible de démarrer la connexion Databricks ({type(exc).__name__}).",
            ) from exc
        login_id = uuid.uuid4().hex
        _login_processes[login_id] = process
    return {"login_id": login_id, "status": "browser_login_started", "profile": _PROFILE}


@app.get("/api/databricks/login/{login_id}")
def databricks_login_status(login_id: str) -> dict:
    with _login_lock:
        process = _login_processes.get(login_id)
    if process is None:
        raise HTTPException(status_code=404, detail="Connexion introuvable.")
    if process.poll() is None:
        return {"status": "waiting_for_browser"}
    if process.returncode == 0:
        return {"status": "authenticated"}
    return {
        "status": "login_failed",
        "message": (
            f"Le CLI Databricks a échoué (code {process.returncode}). "
            "Vérifie la connexion dans le navigateur OAuth et réessaie."
        ),
    }


@app.get("/api/databricks/status")
def databricks_status(profile: str = _PROFILE) -> dict:
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", profile):
        raise HTTPException(status_code=422, detail="Nom de profil invalide.")
    from databricks.sdk import WorkspaceClient

    try:
        user = WorkspaceClient(profile=profile).current_user.me()
    except ValueError:
        return {
            "authenticated": False,
            "profile": profile,
            "message": "Profil OAuth absent ou invalide. Lance la connexion Databricks puis réessaie.",
        }
    except DatabricksError as exc:
        return {
            "authenticated": False,
            "profile": profile,
            "message": f"Databricks a refusé la vérification ({type(exc).__name__}).",
        }
    except RequestException as exc:
        return {
            "authenticated": False,
            "profile": profile,
            "message": f"Workspace Databricks inaccessible ({type(exc).__name__}).",
        }
    return {
        "authenticated": True,
        "profile": profile,
        "user_name": user.user_name,
        "display_name": user.display_name,
    }


@app.post("/api/databricks/logout")
def databricks_logout() -> dict:
    cli = shutil.which("databricks")
    if cli is None:
        raise HTTPException(status_code=503, detail="Databricks CLI absent. Impossible de fermer la session OAuth.")
    try:
        result = subprocess.run(
            [cli, "auth", "logout", _PROFILE, "--auto-approve"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=30,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise HTTPException(status_code=504, detail="La déconnexion Databricks a expiré.") from exc
    if result.returncode != 0:
        raise HTTPException(status_code=502, detail="La déconnexion Databricks a échoué. Vérifie le profil OAuth.")
    return {"authenticated": False, "profile": _PROFILE}


@app.get("/api/engine")
def engine_status() -> dict:
    account = databricks_status()
    return {
        "selected": "databricks",
        "available": account["authenticated"],
        "databricks_available": account["authenticated"],
        "message": (
            "Databricks OAuth est connecté; les permissions Serverless seront vérifiées au lancement."
            if account["authenticated"]
            else account["message"]
        ),
    }
