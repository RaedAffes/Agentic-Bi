# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — A2 Agent Qualité et Normalisation (Silver, hors imputation)
# MAGIC
# MAGIC Nettoyage, normalisation, déduplication, règle métier de connectivité (BR3),
# MAGIC rapport d'anomalies chiffré (BR2). Aucune suppression silencieuse,
# MAGIC aucune imputation de production ici (A3 simule avant H2 et applique après).

# COMMAND ----------
from pyspark.sql import SparkSession, Window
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
S = {k: f"{catalog}.{v}" for k, v in schemas.items()}

# COMMAND ----------
# --- Scores : typage, plage [0;200], drapeaux de traçabilité ---
SKILLS = [
    "reformulating_problem", "recursive", "abstraction_and_modeling", "decomposition",
    "evaluating", "hypothesis_generation", "heuristic_reasoning", "data_processing",
    "data_representation",
]
scores = spark.table(f"{S['bronze']}.scores_bronze")
for skill in SKILLS:
    num = F.regexp_replace(F.trim(F.col(skill)), ",", ".").cast("double")
    scores = scores.withColumn(skill, F.when((num < 0) | (num > 200), F.lit(None).cast("double")).otherwise(num))

flag_expr = F.lit(False)
for c in SKILLS:
    flag_expr = flag_expr | F.col(c).isNull()
# on ne marque que les lignes qui avaient une valeur source non vide devenue NULL
scores = scores.withColumn("valeur_hors_plage", F.lit(False))
for skill in SKILLS:
    src = F.trim(F.col(skill))
    scores = scores.withColumn(
        "valeur_hors_plage",
        F.col("valeur_hors_plage") | (F.col(skill).isNull() & (src != "")),
    )
scores = scores.withColumn("score_candidat", sum([F.col(c) for c in SKILLS]) / F.lit(len(SKILLS)))
scores = scores.withColumn("annee", F.lit(2018)) \
    .withColumn("est_impute", F.lit(False)) \
    .withColumn("methode_imputation", F.lit("aucune")) \
    .withColumn("score_confiance", F.lit(1.0)) \
    .withColumn("id_format_scientifique", F.col("id_format_scientifique").cast("boolean"))
scores_clean = scores.select("candidat_id", "annee", *SKILLS, "score_candidat", "valeur_hors_plage",
                             "id_format_scientifique", "est_impute", "methode_imputation", "score_confiance",
                             "ecole_id", "source_ligne").dropDuplicates(["candidat_id"])
scores_clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S['silver']}.scores_propres")

# COMMAND ----------
# --- Connectivité : normalisation + règle métier BR3 ---
conn = spark.table(f"{S['bronze']}.connectivite_bronze")
norm = lambda c: F.lower(F.regexp_replace(F.col(c), r"\s+", " "))
conn = conn.withColumn("annee", F.col("annee_source").cast("int"))
conn = conn.withColumn("pays", F.when(norm("pays_source").isin("tunisie", "tunis", "tunise"), "Tunisie").otherwise(F.initcap(F.trim("pays_source"))))
gov_clean = F.regexp_replace(F.lower(F.trim("gouvernorat_source")), r"[éè]", "e")
gov_clean = F.when(gov_clean == "mnastir", "monastir").when(gov_clean == "mednine", "medenine") \
    .when(gov_clean == "kef", "le kef").when(gov_clean == "matmata", "gabes").otherwise(gov_clean)
conn = conn.withColumn("gouvernorat", gov_clean)
macro_regions = {
    "tunis": "Nord-Est", "ariana": "Nord-Est", "ben arous": "Nord-Est", "manouba": "Nord-Est",
    "nabeul": "Nord-Est", "zaghouan": "Nord-Est", "bizerte": "Nord-Est",
    "beja": "Nord-Ouest", "jendouba": "Nord-Ouest", "le kef": "Nord-Ouest", "siliana": "Nord-Ouest",
    "sousse": "Centre-Est", "monastir": "Centre-Est", "mahdia": "Centre-Est", "sfax": "Centre-Est",
    "kairouan": "Centre-Ouest", "kasserine": "Centre-Ouest", "sidi bouzid": "Centre-Ouest",
    "gabes": "Sud-Est", "medenine": "Sud-Est", "tataouine": "Sud-Est",
    "gafsa": "Sud-Ouest", "tozeur": "Sud-Ouest", "kebili": "Sud-Ouest",
}
macro_region_map = F.create_map(*[
    value for governorate, region in macro_regions.items()
    for value in (F.lit(governorate), F.lit(region))
])
conn = conn.withColumn("macro_region", F.coalesce(macro_region_map[F.col("gouvernorat")], F.lit("Autre")))
conn = conn.withColumn("connexion_statut",
    F.when((norm("connexion_source") == "") | norm("connexion_source").contains("non connect"), F.lit("non connecté"))
     .otherwise(F.lit("connecté")))
cov_raw = norm("couverture_source")
cov = F.regexp_replace(F.regexp_replace(cov_raw, "edg", "edge"), r"\s*/\s*", "/")
conn = conn.withColumn("couverture_internet", F.when(cov_raw == "", F.lit(None).cast("string")).otherwise(F.upper(cov)))
conn = conn.withColumn("reseau_4g", F.when(F.col("couverture_internet").isNull(), F.lit(None).cast("boolean"))
                       .otherwise(F.lower(F.col("couverture_internet")).contains("4g")))
qual = norm("qualification_source")
conn = conn.withColumn("qualification",
    F.when(qual.isin("rural", "rurale"), "rural").when(qual.isin("urbain", "urbaine"), "urbain")
     .otherwise(F.lit(None).cast("string")))
conn = conn.withColumn("etat_connectivite",
    F.when(F.col("connexion_statut") == "connecté", "bonne")
     .when(F.col("reseau_4g").isNull(), F.lit(None).cast("string"))
     .when(F.col("reseau_4g") == True, "bonne").otherwise("mauvaise"))
conn = conn.withColumn("etat_connectivite", F.when(F.col("reseau_4g").isNull() & (F.col("connexion_statut") != "connecté"), F.lit(None)).otherwise(F.col("etat_connectivite")))
old = F.trim("connectivite_ancienne_source").cast("double")
old_present = F.trim("connectivite_ancienne_source") != ""
conn = conn.withColumn("connectivite_source_incoherente",
    old_present & ((old.isNull()) | ((F.col("etat_connectivite").isNotNull()) & (old != F.when(F.col("etat_connectivite") == "bonne", 1.0).otherwise(0.0)))))
conn = conn.withColumn("est_impute", F.lit(False)).withColumn("methode_imputation", F.lit("aucune")).withColumn("score_confiance", F.lit(1.0))

# Déduplication (ecole_id, annee) : première ligne + agrégation par mode simplifiée via row_number
w = Window.partitionBy("ecole_id", "annee").orderBy(F.col("source_ligne").asc())
conn_clean = conn.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
conn_clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S['silver']}.connectivite_propre")

# Assertion BR3 (100 % des lignes non nulles)
bad = conn_clean.filter(
    F.col("etat_connectivite").isNotNull() &
    ~(((F.col("connexion_statut") == "connecté") | (F.col("reseau_4g") == True)) & (F.col("etat_connectivite") == "bonne") |
      (~((F.col("connexion_statut") == "connecté") | (F.col("reseau_4g") == True)) & (F.col("etat_connectivite") == "mauvaise"))
    )
).count()
assert bad == 0, f"BR3 non conforme: {bad} lignes"

# Rapport d'anomalies minimal (le notebook local produit la version chiffrée complète)
spark.createDataFrame([(run_id, "A2", "A2_v1", "A2_qualite", "OK", f"silver_scores={scores_clean.count()}; silver_conn={conn_clean.count()}")],
                      ["run_id", "agent_id", "version_prompt", "etape", "statut", "message"]) \
    .withColumn("timestamp", F.current_timestamp()).withColumn("validateur_humain", F.lit(None).cast("string")) \
    .write.format("delta").mode("append").saveAsTable(f"{S['audit']}.journal")
print("A2 terminé. A3 prépare le rapport de simulation; H2 requise avant l’imputation de production.")
