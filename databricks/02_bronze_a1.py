# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — A1 Agent Ingestion et Schéma (couche Bronze)
# MAGIC
# MAGIC Ingère les CSV pseudonymisés dans Delta Bronze, ajoute les métadonnées de
# MAGIC traçabilité (fichier, date, campagne, hash de ligne) et produit le rapport
# MAGIC de réconciliation (BR1). Validation humaine **H1** avant A2.

# COMMAND ----------
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema_prefix", "agentic_bi")
dbutils.widgets.text("run_id", "run_databricks")
catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
run_id = dbutils.widgets.get("run_id")

import json
params = {r["cle"]: r["valeur"] for r in spark.sql(f"SELECT cle, valeur FROM {catalog}.{prefix}_meta.parametres").collect()}
schemas = json.loads(params["schemas"])
landing_path = params["landing_path"]
S = {k: f"{catalog}.{v}" for k, v in schemas.items()}

CONN_REQUIRED = ["ecole_id", "source_ligne", "region_source", "pays_source", "annee_source",
                 "gouvernorat_source", "connexion_source", "couverture_source",
                 "qualification_source", "connectivite_ancienne_source"]
SCORE_COLUMN_RENAMES = {
    "Reformulating problem": "reformulating_problem",
    "Recursive": "recursive",
    "Abstraction and modeling": "abstraction_and_modeling",
    "Decomposition": "decomposition",
    "Evaluating": "evaluating",
    "hypothesis generation": "hypothesis_generation",
    "heuristic reasoning": "heuristic_reasoning",
    "Data management-processing": "data_processing",
    "Data management-Representation": "data_representation",
}

def ingest(csv_path: str, table: str, campagne: str, required: list[str],
           column_renames: dict[str, str] | None = None):
    df = spark.read.csv(csv_path, header=True, inferSchema=False, multiLine=True, escape='"')
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Colonnes manquantes pour {table}: {missing}")
    if column_renames:
        df = df.toDF(*[column_renames.get(column, column) for column in df.columns])
    df = df.withColumn("_source_file", F.lit(csv_path.split("/")[-1]))
    df = df.withColumn("_ingested_at", F.current_timestamp())
    df = df.withColumn("_campagne", F.lit(campagne))
    hash_cols = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in required]
    df = df.withColumn("_row_hash", F.sha2(F.concat_ws("|", *hash_cols), 256))
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"{S['bronze']}.{table}"))
    return df.count()

n_conn = ingest(f"{landing_path}/connectivite_pseudonymisee.csv", "connectivite_bronze", "CONNECTIVITE_2016_2017", CONN_REQUIRED)
n_scores = ingest(f"{landing_path}/scores_pseudonymises.csv", "scores_bronze", "BEBRAS_2018",
                  ["candidat_id", "source_ligne", "id_format_scientifique", "ecole_id"],
                  SCORE_COLUMN_RENAMES)

# Réconciliation source/cible (BR1). Read counts from the persisted pseudonymized
# CSVs so nested notebook runs and checkpoint retries do not depend on task values.
source_counts = {
    "connectivite": spark.read.csv(
        f"{landing_path}/connectivite_pseudonymisee.csv",
        header=True, inferSchema=False, multiLine=True, escape='"'
    ).count(),
    "scores": spark.read.csv(
        f"{landing_path}/scores_pseudonymises.csv",
        header=True, inferSchema=False, multiLine=True, escape='"'
    ).count(),
}
rec = [
    ("connectivite", f"{S['bronze']}.connectivite_bronze", int(source_counts.get("connectivite", n_conn) if isinstance(source_counts, dict) else n_conn), int(n_conn)),
    ("scores", f"{S['bronze']}.scores_bronze", int(source_counts.get("scores", n_scores) if isinstance(source_counts, dict) else n_scores), int(n_scores)),
]
rec_df = spark.createDataFrame(rec, ["source", "table_bronze", "lignes_source", "lignes_cibles"]) \
    .withColumn("ecart", F.col("lignes_cibles") - F.col("lignes_source")) \
    .withColumn("reconcilie", F.col("ecart") == 0) \
    .withColumn("run_id", F.lit(run_id)).withColumn("timestamp", F.current_timestamp())
(rec_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{S['bronze']}.reconciliation"))
assert rec_df.filter("ecart <> 0").count() == 0, "Écart de réconciliation détecté"

# Journal d'audit (ET3) : append-only
(spark.createDataFrame([(run_id, "A1", "A1_v1", "A1_ingestion", "OK", f"connectivite={n_conn}; scores={n_scores}")],
                       ["run_id", "agent_id", "version_prompt", "etape", "statut", "message"])
    .withColumn("timestamp", F.current_timestamp())
    .withColumn("validateur_humain", F.lit(None).cast("string"))
    .write.format("delta").mode("append").saveAsTable(f"{S['audit']}.journal"))

display(rec_df)
print("H1 requise : valider le schéma Bronze et les comptages avant A2.")
dbutils.notebook.exit(json.dumps({
    "run_id": run_id,
    "gate": "H1",
    "reconciliation": [
        row.asDict(recursive=True)
        for row in rec_df.drop("timestamp").collect()
    ],
}))
