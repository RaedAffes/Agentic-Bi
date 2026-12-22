# Databricks notebook source
# MAGIC %md
# MAGIC # 08 — Orchestrateur déterministe (DAG, checkpoints, portes humaines)
# MAGIC
# MAGIC L'orchestrateur n'est pas un agent : il n'a aucun droit de lecture sur les
# MAGIC données métier ni sur le secret HMAC. Il pilote les tâches, enregistre les
# MAGIC checkpoints Delta (ET4) et arrête le DAG sur les portes humaines H1, H2, H3, HM.
# MAGIC
# MAGIC Déploiement conseillé : **Databricks Workflows** avec une tâche par étape
# MAGIC (notebooks 01 à 07) et des dépendances linéaires :
# MAGIC `sas -> A1 -> H1 -> A2 -> A3 simulation -> H2 -> A3 imputation`
# MAGIC `-> A4 -> H3 -> A5 -> A6 -> HM -> export`.
# MAGIC
# MAGIC Pour une exécution dans un seul notebook (démo), utiliser les fonctions ci-dessous.
# MAGIC Le miroir local testé (`src/agentic_bi/orchestrator.py`) implémente exactement
# MAGIC cette machine à états avec reprise et injection de panne.

# COMMAND ----------
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import json
import os
import re
from datetime import datetime, timezone

spark = SparkSession.builder.getOrCreate()
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema_prefix", "agentic_bi")
dbutils.widgets.text("run_id", "run_databricks")
dbutils.widgets.text("status_path", "")
dbutils.widgets.text("gate", "")
dbutils.widgets.text("decision", "")
dbutils.widgets.text("validator", "")
dbutils.widgets.text("comment", "")
dbutils.widgets.text("auto_approve", "0", "1 = auto-approbation demo (a revalider)")
catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
run_id = dbutils.widgets.get("run_id")
status_path = dbutils.widgets.get("status_path")
decision_gate = dbutils.widgets.get("gate")
decision_value = dbutils.widgets.get("decision")
decision_validator = dbutils.widgets.get("validator")
decision_comment = dbutils.widgets.get("comment")
auto_approve = dbutils.widgets.get("auto_approve") == "1"
if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", run_id):
    raise ValueError("Identifiant de run invalide.")
params = {r["cle"]: r["valeur"] for r in spark.sql(f"SELECT cle, valeur FROM {catalog}.{prefix}_meta.parametres").collect()}
schemas = json.loads(params["schemas"])
S = {k: f"{catalog}.{v}" for k, v in schemas.items()}

STEPS = ["sas", "A1_ingestion", "H1", "A2_qualite", "A3_experiment", "H2",
         "A3_imputation", "A4_gold_dax", "H3", "A5_analyste", "A6_auditeur",
         "HM", "export_powerbi"]
GATES = {"H1", "H2", "H3", "HM"}
NOTEBOOKS = {
    "sas": "01_sas_protege", "A1_ingestion": "02_bronze_a1", "A2_qualite": "03_silver_a2",
    "A3_experiment": "09_a3_experiment_preview", "A3_imputation": "04_scenario_a_a3",
    "A4_gold_dax": "05_gold_a4",
    "A5_analyste": "06_nl2sql_a5", "A6_auditeur": "07_audit_a6",
}
STEP_IDS = STEPS

def get_step_status(step: str):
    rows = spark.sql(f"SELECT statut FROM {S['meta']}.steps WHERE run_id='{run_id}' AND step='{step}'").collect()
    return rows[0]["statut"] if rows else None

def status_payload(status, current_step, message=""):
    step_rows = spark.sql(
        f"SELECT step, statut, started_at, ended_at, message FROM {S['meta']}.steps WHERE run_id='{run_id}'"
    ).collect()
    gate_rows = spark.sql(
        f"SELECT gate, statut, validateur FROM {S['meta']}.gates WHERE run_id='{run_id}'"
    ).collect()
    step_map = {row["step"]: row.asDict(recursive=True) for row in step_rows}
    gate_map = {row["gate"]: row.asDict(recursive=True) for row in gate_rows}
    steps = []
    for step in STEP_IDS:
        row = step_map.get(step, {})
        gate = gate_map.get(step, {})
        steps.append({
            "id": step,
            "status": row.get("statut", "INACTIF"),
            "started_at": str(row["started_at"]) if row.get("started_at") else None,
            "ended_at": str(row["ended_at"]) if row.get("ended_at") else None,
            "message": row.get("message"),
            "validator": gate.get("validateur"),
            "decision": gate.get("statut"),
        })
    payload = {
        "run_id": run_id,
        "status": status,
        "current_step": current_step,
        "steps": steps,
        "message": message,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    verification_path = os.path.join(os.path.dirname(status_path), "verification.json") if status_path else ""
    if verification_path and os.path.isfile(verification_path):
        with open(verification_path, encoding="utf-8") as handle:
            payload["verification"] = json.load(handle)
    return payload


def write_status(status, current_step, message=""):
    if not status_path:
        return
    directory = os.path.dirname(status_path)
    os.makedirs(directory, exist_ok=True)
    temp_path = status_path + ".tmp"
    with open(temp_path, "w", encoding="utf-8") as handle:
        json.dump(status_payload(status, current_step, message), handle, ensure_ascii=False)
    os.replace(temp_path, status_path)


def mark_run(status, current_step, message=""):
    escaped_message = message.replace("'", "''")[:500]
    current_step_value = "NULL" if current_step is None else f"'{current_step}'"
    spark.sql(
        f"DELETE FROM {S['meta']}.runs WHERE run_id='{run_id}'"
    )
    spark.sql(
        f"""INSERT INTO {S['meta']}.runs VALUES (
            '{run_id}', '{status}', {current_step_value},
            current_timestamp(), current_timestamp(), '{escaped_message}'
        )"""
    )
    write_status(status, current_step, message)


def mark_step(step: str, statut: str, message: str = ""):
    escaped_message = message.replace("'", "''")[:500]
    spark.sql(f"DELETE FROM {S['meta']}.steps WHERE run_id='{run_id}' AND step='{step}'")
    spark.sql(f"""INSERT INTO {S['meta']}.steps VALUES (
        '{run_id}', '{step}', '{statut}', current_timestamp(), current_timestamp(), '{escaped_message}'
    )""")

def gate_status(gate: str):
    rows = spark.sql(f"SELECT statut, validateur FROM {S['meta']}.gates WHERE run_id='{run_id}' AND gate='{gate}'").collect()
    return (rows[0]["statut"], rows[0]["validateur"]) if rows else (None, None)

def record_decision(gate, decision, validator, comment):
    if gate not in GATES or decision not in {"APPROUVE", "REJETE", "REFAIRE"}:
        raise ValueError("Décision de porte invalide.")
    if not validator.strip():
        raise ValueError("Le nom du validateur est obligatoire.")
    if decision == "REJETE" and not comment.strip():
        raise ValueError("Une justification est obligatoire pour refuser.")
    decision_row = [(run_id, gate, decision, validator.strip(), comment.strip())]
    spark.sql(f"DELETE FROM {S['meta']}.gates WHERE run_id='{run_id}' AND gate='{gate}'")
    spark.createDataFrame(
        decision_row, ["run_id", "gate", "statut", "validateur", "commentaire"]
    ).withColumn("timestamp", F.current_timestamp()).write.format("delta").mode("append").saveAsTable(S["meta"] + ".gates")


def run_gate(gate: str) -> bool:
    statut, validator = gate_status(gate)
    if statut == "APPROUVE":
        apply_gate(gate, validator)
        return True
    if statut == "REJETE":
        return False
    if not auto_approve:
        return False
    validator = "auto-approbation_demo (a revalider)"
    record_decision(gate, "APPROUVE", validator, "auto-approbation demo")
    apply_gate(gate, validator)
    return True


def apply_gate(gate, validator):
    if gate == "H3":
        # Publication finale Gold + RAG
        for t in [r.tableName for r in spark.sql(f"SHOW TABLES IN {S['gold_staging']}").collect()]:
            spark.sql(f"CREATE OR REPLACE TABLE {S['gold']}.{t} AS SELECT * FROM {S['gold_staging']}.{t}")
        spark.sql(f"CREATE OR REPLACE TABLE {S['rag']}.semantique AS SELECT * FROM {S['rag_staging']}.semantique")
        print("Gold et RAG publiés après H3.")
    if gate == "HM":
        safe_validator = validator.replace("'", "''")
        spark.sql(f"UPDATE {S['memory']}.erreurs SET statut='valide', validateur='{safe_validator}', date_validation=current_timestamp() WHERE statut='en_attente'")
        print("Mémoire d'erreurs promue après HM.")


if decision_gate or decision_value:
    record_decision(decision_gate, decision_value, decision_validator, decision_comment)

if decision_gate and decision_value == "REFAIRE":
    gate_index = STEPS.index(decision_gate)
    resume_step = next(step for step in reversed(STEPS[:gate_index]) if step not in GATES)
    spark.sql(
        f"DELETE FROM {S['meta']}.steps WHERE run_id='{run_id}' AND step='{resume_step}'"
    )
elif decision_gate:
    resume_step = decision_gate
else:
    resume_step = next(
        (step for step in STEPS if get_step_status(step) != "TERMINE"),
        None,
    )
mark_run("EN_COURS", resume_step, "Préparation du run Databricks.")

# Exécution séquentielle avec checkpoint (reprise au premier pas non terminé)
start_index = STEPS.index(resume_step) if resume_step is not None else len(STEPS)
for step in STEPS[start_index:]:
    if step in GATES:
        gate_state, _ = gate_status(step)
        if gate_state == "REJETE":
            mark_step(step, "REJETE", f"Porte {step} refusée.")
            mark_run("REJETE", step, f"Porte {step} refusée.")
            dbutils.notebook.exit(json.dumps(status_payload("REJETE", step, f"Porte {step} refusée.")))
        if not run_gate(step):
            mark_step(step, "EN_ATTENTE_VALIDATION", f"Porte {step} en attente de validation humaine.")
            mark_run("EN_ATTENTE_VALIDATION", step, f"Porte {step} en attente de validation humaine.")
            dbutils.notebook.exit(json.dumps(status_payload(
                "EN_ATTENTE_VALIDATION", step, f"Porte {step} en attente de validation humaine."
            )))
        mark_step(step, "TERMINE", f"Porte {step} approuvee")
        next_index = STEPS.index(step) + 1
        next_step = STEPS[next_index] if next_index < len(STEPS) else None
        mark_run("EN_COURS", next_step, f"Porte {step} approuvée.")
        continue
    if get_step_status(step) == "TERMINE":
        print(f"{step}: déjà terminé (checkpoint) — ignoré")
        continue
    if step == "export_powerbi":
        export_tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN {S['gold']}").collect()]
        for t in export_tables:
            spark.table(f"{S['gold']}.{t}").coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{params['landing_path']}/powerbi_export/{t}")
        model_path = f"{params['landing_path']}/powerbi_export/_model.json"
        with open(model_path, "w", encoding="utf-8") as handle:
            json.dump({"tables": [{"nom": table} for table in export_tables]}, handle)
        mark_step(step, "TERMINE", "export CSV gold")
        mark_run("TERMINE", None, "Workflow Databricks terminé.")
        continue
    mark_step(step, "EN_COURS")
    mark_run("EN_COURS", step)
    try:
        notebook_parameters = {"catalog": catalog, "schema_prefix": prefix, "run_id": run_id}
        if step == "A5_analyste":
            notebook_parameters["questions_path"] = f"{params['landing_path']}/benchmark_questions.json"
        notebook_result = dbutils.notebook.run(f"./{NOTEBOOKS[step]}", 3600, notebook_parameters)
        if notebook_result and step in {"A1_ingestion", "A3_experiment", "A4_gold_dax", "A6_auditeur"}:
            print(f"Contenu de validation ({step}): {notebook_result}")
        mark_step(step, "TERMINE", "OK")
        next_index = STEPS.index(step) + 1
        next_step = STEPS[next_index] if next_index < len(STEPS) else None
        mark_run("EN_COURS", next_step)
    except Exception as exc:
        mark_step(step, "ECHEC", str(exc))
        mark_run("ECHEC", step, str(exc))
        raise
write_status("TERMINE", None, "Workflow Databricks terminé.")
print("Orchestration terminée pour", run_id)
