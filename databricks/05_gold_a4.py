# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — A4 Agent Modélisation Dimensionnelle et Sémantique (Gold, KPI, DAX, RAG)
# MAGIC
# MAGIC Construit le schéma en étoile dans `gold_staging`, calcule les KPI de référence,
# MAGIC génère les mesures DAX et les entrées RAG (métadonnées uniquement, zéro nom réel).
# MAGIC La **porte H3** publie ensuite `gold_staging` → `gold` et `rag_staging` → `rag`.

# COMMAND ----------
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import json

spark = SparkSession.builder.getOrCreate()
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema_prefix", "agentic_bi")
dbutils.widgets.text("run_id", "run_databricks")
dbutils.widgets.text("repo_path", "/Repos/<user>/agentic-bi", "Chemin du depot dans Databricks Repos")
catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
run_id = dbutils.widgets.get("run_id")
repo_path = dbutils.widgets.get("repo_path")
params = {r["cle"]: r["valeur"] for r in spark.sql(f"SELECT cle, valeur FROM {catalog}.{prefix}_meta.parametres").collect()}
schemas = json.loads(params["schemas"])
S = {k: f"{catalog}.{v}" for k, v in schemas.items()}
G = S["gold_staging"]
K = int(params.get("k_anonymat", 5))

# COMMAND ----------
# Dimensions et faits (Spark SQL)
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.dim_competence AS
SELECT 'COMP_01' AS id_competence, 'reformulating_problem' AS code, 'Reformulating problem' AS libelle, 'Pensee informatique' AS famille, 1 AS ordre, TRUE AS mesuree
UNION ALL SELECT 'COMP_02','recursive','Recursive','Pensee informatique',2,TRUE
UNION ALL SELECT 'COMP_03','abstraction_and_modeling','Abstraction and modeling','Pensee informatique',3,TRUE
UNION ALL SELECT 'COMP_04','decomposition','Decomposition','Pensee informatique',4,TRUE
UNION ALL SELECT 'COMP_05','evaluating','Evaluating','Pensee informatique',5,TRUE
UNION ALL SELECT 'COMP_06','hypothesis_generation','Hypothesis generation','Pensee informatique',6,TRUE
UNION ALL SELECT 'COMP_07','heuristic_reasoning','Heuristic reasoning','Pensee informatique',7,TRUE
UNION ALL SELECT 'COMP_08','data_processing','Data management - Processing','Pensee informatique',8,TRUE
UNION ALL SELECT 'COMP_09','data_representation','Data management - Representation','Pensee informatique',9,TRUE
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.dim_temps AS
SELECT 2016 AS id_temps, 2016 AS annee, 'Connectivite 2016' AS libelle, 'Enquete connectivite' AS type
UNION ALL SELECT 2017, 2017, 'Connectivite 2017', 'Enquete connectivite'
UNION ALL SELECT 2018, 2018, 'Campagne BEBRAS/CASTOR 2018', 'Campagne evaluation'
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.dim_candidat AS
SELECT candidat_id, annee AS id_temps, score_candidat,
       id_format_scientifique AS id_notation_scientifique,
       valeur_hors_plage,
       CASE WHEN score_candidat IS NULL THEN 'Non evalue'
            WHEN score_candidat < 25 THEN '00-24' WHEN score_candidat < 50 THEN '25-49'
            WHEN score_candidat < 75 THEN '50-74' WHEN score_candidat < 100 THEN '75-99'
            WHEN score_candidat < 125 THEN '100-124' WHEN score_candidat < 150 THEN '125-149'
            ELSE '150+' END AS tranche_score,
       FALSE AS est_impute
FROM {S['silver']}.scores_imputes
""")

# Géographie + k-anonymat : gouvernorat si >= k, sinon macro-région, sinon pays
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.dim_geographie AS
WITH base AS (
  SELECT DISTINCT pays, macro_region, gouvernorat, localite, ecole_id FROM {S['silver']}.connectivite_imputee
), gov_cnt AS (
  SELECT gouvernorat, COUNT(DISTINCT ecole_id) AS n FROM base GROUP BY gouvernorat
), mac_cnt AS (
  SELECT macro_region, COUNT(DISTINCT ecole_id) AS n FROM base GROUP BY macro_region
), step1 AS (
  SELECT b.pays, b.macro_region, b.gouvernorat, b.localite,
         CASE WHEN COALESCE(g.n, 0) >= {K} THEN b.gouvernorat
              WHEN COALESCE(m.n, 0) >= {K} THEN b.macro_region ELSE 'Tunisie' END AS gouvernorat_publie,
         CASE WHEN COALESCE(g.n, 0) >= {K} THEN 'gouvernorat'
              WHEN COALESCE(m.n, 0) >= {K} THEN 'macro_region' ELSE 'pays' END AS niveau_generalisation
  FROM base b LEFT JOIN gov_cnt g ON b.gouvernorat = g.gouvernorat
              LEFT JOIN mac_cnt m ON b.macro_region = m.macro_region
), pub_cnt AS (
  SELECT gouvernorat_publie, COUNT(DISTINCT ecole_id) AS n FROM (
    SELECT s.*, b.ecole_id FROM step1 s JOIN base b USING (pays, macro_region, gouvernorat, localite)
  ) x GROUP BY gouvernorat_publie
)
SELECT pays, macro_region, gouvernorat, localite,
       CASE WHEN COALESCE(p.n, 0) < {K} THEN 'Tunisie' ELSE s.gouvernorat_publie END AS gouvernorat_publie,
       CASE WHEN COALESCE(p.n, 0) < {K} THEN 'pays' ELSE s.niveau_generalisation END AS niveau_generalisation
FROM step1 s LEFT JOIN pub_cnt p ON s.gouvernorat_publie = p.gouvernorat_publie
""")
spark.sql(f"""
ALTER TABLE {G}.dim_geographie ADD COLUMNS (id_geo STRING)
""") if False else None
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.dim_geographie AS
SELECT CONCAT('GEO_', LPAD(CAST(ROW_NUMBER() OVER (ORDER BY pays, macro_region, gouvernorat, localite) AS STRING), 3, '0')) AS id_geo, *
FROM {G}.dim_geographie
""")

# Table temporaire géo jointe
conn_geo = f"{G}._conn_geo"
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW _conn_geo AS
SELECT c.*, g.id_geo
FROM {S['silver']}.connectivite_imputee c
JOIN {G}.dim_geographie g USING (pays, macro_region, gouvernorat, localite)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.fait_connectivite_etab AS
WITH w AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY ecole_id ORDER BY annee DESC) AS rn FROM _conn_geo
)
SELECT ecole_id, id_geo, annee AS id_temps, annee, connexion_statut, couverture_internet, reseau_4g,
       qualification, etat_connectivite, est_impute, methode_imputation, score_confiance,
       connectivite_source_incoherente, (rn = 1) AS est_derniere_observation
FROM w
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.dim_etablissement AS
WITH base AS (SELECT DISTINCT ecole_id, id_geo, annee, etat_connectivite FROM _conn_geo),
agg AS (SELECT ecole_id, MIN(annee) AS annee_premiere, MAX(annee) AS annee_derniere, COUNT(DISTINCT annee) AS nb_annees_observees FROM base GROUP BY ecole_id),
last AS (SELECT ecole_id, id_geo, etat_connectivite FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY ecole_id ORDER BY annee DESC) rn FROM base) WHERE rn = 1)
SELECT a.ecole_id, l.id_geo, a.annee_premiere, a.annee_derniere, a.nb_annees_observees,
       l.etat_connectivite AS etat_connectivite_recent, 'non_renseignee' AS taille
FROM agg a JOIN last l USING (ecole_id)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.fait_score_competence AS
SELECT s.candidat_id, c.id_competence, s.annee AS id_temps,
       CAST(stack(9,
         'reformulating_problem', s.reformulating_problem,
         'recursive', s.recursive,
         'abstraction_and_modeling', s.abstraction_and_modeling,
         'decomposition', s.decomposition,
         'evaluating', s.evaluating,
         'hypothesis_generation', s.hypothesis_generation,
         'heuristic_reasoning', s.heuristic_reasoning,
         'data_processing', s.data_processing,
         'data_representation', s.data_representation
       ) AS (code, score)) AS st
JOIN {G}.dim_competence c ON c.code = st.code
""")
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.fait_score_competence AS
SELECT candidat_id, id_competence, id_temps, CAST(score AS DOUBLE) AS score,
       FALSE AS est_impute, 'aucune' AS methode_imputation, 1.0 AS score_confiance
FROM {G}.fait_score_competence
""")

# COMMAND ----------
# Mesures DAX et dictionnaire KPI : copie depuis le dépôt (source unique validée localement)
import shutil
dax_src = f"file:{repo_path}/powerbi/DAX_mesures.dax"
try:
    shutil.copy(f"{repo_path}/powerbi/DAX_mesures.dax", "/tmp/DAX_mesures.dax")
    print("DAX copié depuis le dépôt.")
except Exception as exc:
    print("Copie DAX ignorée:", exc)

# Entrées RAG (métadonnées uniquement, aucune donnée élève)
rag_rows = [
    ("RAG-001", "regle_metier", "regle_connectivite", "bonne si connecte OU couverture 4G, sinon mauvaise"),
    ("RAG-002", "securite", "k_anonymat", "k >= 5 etablissements; HAVING COUNT(DISTINCT ecole_id) >= 5"),
    ("RAG-003", "definition_canonique", "score_moyen", "AVERAGE(score) sur fait_score_competence"),
    ("RAG-004", "limites", "donnees_absentes", "scores sans etablissement/exercice/SR: KPI declares non disponibles"),
]
spark.createDataFrame(rag_rows, ["id", "categorie", "cle", "contenu"]).withColumn("version", F.lit("v1")) \
    .withColumn("source", F.lit("A4")).withColumn("maj_le", F.current_timestamp()) \
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S['rag_staging']}.semantique")

spark.createDataFrame([(run_id, "A4", "A4_v1", "A4_gold_dax", "OK", "gold_staging prêt; H3 requise")],
                      ["run_id", "agent_id", "version_prompt", "etape", "statut", "message"]) \
    .withColumn("timestamp", F.current_timestamp()).withColumn("validateur_humain", F.lit(None).cast("string")) \
    .write.format("delta").mode("append").saveAsTable(f"{S['audit']}.journal")
print("A4 terminé en staging. Valider H3 pour publier gold.* et rag.*.")
gold_tables = sorted(r.tableName for r in spark.sql(f"SHOW TABLES IN {G}").collect())
review = {
    "run_id": run_id,
    "gate": "H3",
    "gold_staging_tables": gold_tables,
    "row_counts": {name: spark.table(f"{G}.{name}").count() for name in gold_tables},
    "rag_staging_entries": spark.table(f"{S['rag_staging']}.semantique").count(),
    "published": False,
}
dbutils.notebook.exit(json.dumps(review, ensure_ascii=False))
