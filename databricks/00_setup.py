# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Setup du projet Agentic BI
# MAGIC
# MAGIC Crée les schémas Unity Catalog et paramètres communs.
# MAGIC Le secret scope `agentic-bi` / clé `hmac-key` est créé par la CLI (voir README).
# MAGIC
# MAGIC **À exécuter une seule fois.**

# COMMAND ----------
# MAGIC %pip install sqlglot scikit-learn scipy pandas

# COMMAND ----------
import json
import re
from pyspark.sql import SparkSession

dbutils.widgets.text("catalog", "workspace", "Catalogue Unity Catalog")
dbutils.widgets.text("schema_prefix", "agentic_bi", "Préfixe des schémas")
dbutils.widgets.text("raw_path", "/Volumes/workspace/agentic_bi_raw/raw", "Volume sources brutes (protégé)")
dbutils.widgets.text("landing_path", "/Volumes/workspace/agentic_bi_landing/staging", "Volume staging pseudonymisé")
dbutils.widgets.text("secret_scope", "agentic-bi", "Secret scope HMAC")

catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
raw_path = dbutils.widgets.get("raw_path")
landing_path = dbutils.widgets.get("landing_path")
scope = dbutils.widgets.get("secret_scope")

spark = SparkSession.builder.getOrCreate()
identifier = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
if not identifier.fullmatch(catalog) or not identifier.fullmatch(prefix):
    raise ValueError("Catalogue ou préfixe de schéma invalide.")


def volume_parts(path):
    parts = path.strip("/").split("/")
    if len(parts) != 4 or parts[0] != "Volumes" or parts[1] != catalog:
        raise ValueError(f"Chemin de volume invalide pour le catalogue {catalog}.")
    if not all(identifier.fullmatch(value) for value in parts[1:]):
        raise ValueError("Identifiant de volume Unity Catalog invalide.")
    return parts[1], parts[2], parts[3]


for volume_path in (raw_path, landing_path):
    volume_catalog, volume_schema, volume_name = volume_parts(volume_path)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {volume_catalog}.{volume_schema}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {volume_catalog}.{volume_schema}.{volume_name}")

spark.sql(f"USE CATALOG {catalog}")

schemas = {
    "bronze": f"{prefix}_bronze",
    "silver": f"{prefix}_silver",
    "gold": f"{prefix}_gold",
    "gold_staging": f"{prefix}_gold_staging",
    "rag": f"{prefix}_rag",
    "rag_staging": f"{prefix}_rag_staging",
    "memory": f"{prefix}_memory",
    "audit": f"{prefix}_audit",
    "meta": f"{prefix}_meta",
    "protected": f"{prefix}_protected",
}
for name, real in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{real}")

# Table de suivi des étapes (checkpoints ET4) et des portes humaines (ET5)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schemas['meta']}.steps (
  run_id STRING, step STRING, statut STRING, started_at TIMESTAMP,
  ended_at TIMESTAMP, message STRING
) USING DELTA
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schemas['meta']}.runs (
  run_id STRING, statut STRING, current_step STRING,
  started_at TIMESTAMP, updated_at TIMESTAMP, message STRING
) USING DELTA
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schemas['meta']}.gates (
  run_id STRING, gate STRING, statut STRING, validateur STRING,
  commentaire STRING, timestamp TIMESTAMP
) USING DELTA
""")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{schemas['meta']}.parametres (
  cle STRING, valeur STRING
) USING DELTA
""")

parametres = {
    "raw_path": raw_path,
    "landing_path": landing_path,
    "secret_scope": scope,
    "schemas": json.dumps(schemas, ensure_ascii=False),
    "k_anonymat": "5",
    "seed": "42",
    "campagne_scores": "2018",
}
for k, v in parametres.items():
    spark.sql(f"DELETE FROM {catalog}.{schemas['meta']}.parametres WHERE cle = '{k}'")
    spark.sql(f"INSERT INTO {catalog}.{schemas['meta']}.parametres VALUES ('{k}', '{v}')")

dbutils.jobs.taskValues.set(key="schemas", value=json.dumps(schemas))
print("Setup terminé. Schémas:", list(schemas.values()))
