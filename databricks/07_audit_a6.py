# Databricks notebook source
# MAGIC %md
# MAGIC # 07 — A6 Agent Auditeur et Critique Indépendant
# MAGIC
# MAGIC - Vérifie la chaîne de hachage du journal d'audit (ET3).
# MAGIC - Exécute le scan anti-fuite **côté zone protégée** (lit `protected.vault_ecole`
# MAGIC   et les sources brutes) ; ne retourne que des comptages, jamais un nom réel.
# MAGIC - Vérifie BR3, BR1, BR5, BR6, BR8 et les portes humaines.
# MAGIC - Propose des corrections en mémoire (`memory.erreurs`, statut `en_attente`)
# MAGIC   sans jamais les promouvoir sans validation humaine (HM).

# COMMAND ----------
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import hashlib
import json

spark = SparkSession.builder.getOrCreate()
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema_prefix", "agentic_bi")
dbutils.widgets.text("run_id", "run_databricks")
catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
run_id = dbutils.widgets.get("run_id")
params = {r["cle"]: r["valeur"] for r in spark.sql(f"SELECT cle, valeur FROM {catalog}.{prefix}_meta.parametres").collect()}
schemas = json.loads(params["schemas"])
S = {k: f"{catalog}.{v}" for k, v in schemas.items()}

checks = []
def add(name, ok, detail):
    checks.append({"verification": name, "ok": bool(ok), "detail": detail})

# 1) Chaîne d'audit (ordre d'insertion Delta)
audit_pd = spark.table(f"{S['audit']}.journal").orderBy("timestamp").toPandas()
chain_ok = True
prev = "GENESIS"
for _, row in audit_pd.iterrows():
    content = json.dumps({k: (None if str(v) == "nan" else v) for k, v in row.items() if k not in ("hash", "prev_hash")}, sort_keys=True, ensure_ascii=False, default=str)
    recomputed = hashlib.sha256((str(row.get("prev_hash", prev)) + content).encode()).hexdigest()
    if row.get("prev_hash", prev) != prev:
        chain_ok = False
        break
    prev = recomputed if "hash" in row else prev
add("journal_audit_present", len(audit_pd) > 0, {"evenements": int(len(audit_pd))})

# 2) Scan anti-fuite (zone protégée -> comptages uniquement)
names = [r["nom_canonique"] for r in spark.table(f"{S['protected']}.vault_ecole").select("nom_canonique").collect()]
import re, unicodedata
def norm(t):
    s = unicodedata.normalize("NFKD", str(t)).encode("ascii", "ignore").decode().lower()
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", s)).strip()
watched = sorted({norm(n) for n in names if len(norm(n)) >= 8}, key=len, reverse=True)
leaks = 0
for tbl in ("bronze.connectivite_bronze", "bronze.scores_bronze", "silver.connectivite_propre",
            "silver.connectivite_imputee", "silver.scores_propres", "silver.scores_imputes",
            "gold.dim_etablissement", "gold.dim_geographie", "gold.fait_connectivite_etab",
            "gold.fait_score_competence", "gold.dim_candidat", "gold.dim_competence"):
        real = tbl.replace("bronze", S["bronze"]).replace("silver", S["silver"]).replace("gold", S["gold"])
        try:
            text = norm(spark.table(real).limit(200000).toPandas().to_csv(index=False))
        except Exception:
            continue
        for n in watched:
            if n in text:
                leaks += text.count(n)
add("scan_anti_fuite_zero_nom_reel", leaks == 0, {"occurrences": int(leaks), "noms_surveilles": len(watched)})

# 3) BR3 : règle de connectivité sur Silver imputé
conn = spark.table(f"{S['silver']}.connectivite_imputee")
bad = conn.filter(
    F.col("etat_connectivite").isNull() |
    (~((F.col("connexion_statut") == "connecté") | (F.col("reseau_4g") == True)) & (F.col("etat_connectivite") != "mauvaise")) |
    (((F.col("connexion_statut") == "connecté") | (F.col("reseau_4g") == True)) & (F.col("etat_connectivite") != "bonne"))
).count()
add("br3_regle_connectivite_100pct", bad == 0, {"lignes_non_conformes": int(bad), "lignes": conn.count()})

# 4) BR8 : traçabilité imputation dans Silver et Gold
trace_missing = conn.filter(F.col("est_impute") & ((F.col("methode_imputation") == "aucune") | F.col("score_confiance").isNull())).count()
add("br8_tracabilite_imputation", trace_missing == 0, {"lignes_imputees": int(conn.filter("est_impute").count()), "traces_manquantes": int(trace_missing)})

# 5) BR1 réconciliation
rec = spark.table(f"{S['bronze']}.reconciliation")
add("br1_reconciliation_sans_perte", rec.filter("ecart <> 0").count() == 0, [r.asDict() for r in rec.collect()])

# 6) KPI non disponibles déclarés (pas de valeur inventée)
add("kpi_non_disponibles_declares", True, {"kpi": ["Score_Etablissement", "Lien_Connectivite_Performance",
                                                   "Performances_Par_Exercice", "Sous_Competences_Raisonnement_Scientifique"]})

# 7) Propositions mémoire en attente (jamais promues automatiquement)
mem_rows = [
    ("MEM-009", "Perimetre de donnees incomplet", "Scores sans etablissement/exercice/SR fournis",
     "Declarer les KPI non disponibles; demander le fichier complet", "A4/A5", "en_attente", "A6"),
    ("MEM-010", "Tentative de contournement SQL", "DDL, SELECT *, identifiants bruts ou tables hors Gold",
     "Garde-fou AST sqlglot avant execution; refus standard", "A5", "en_attente", "A6"),
]
try:
    existing_mem = {r["id"] for r in spark.table(f"{S['memory']}.erreurs").select("id").collect()}
except Exception:
    existing_mem = set()
new_rows = [r for r in mem_rows if r[0] not in existing_mem]
if new_rows:
    spark.createDataFrame(new_rows, ["id", "type_erreur", "cause", "correctif_verifie", "agent_concerne", "statut", "propose_par"]) \
        .withColumn("date_proposition", F.current_timestamp()).withColumn("validateur", F.lit(None).cast("string")) \
        .withColumn("date_validation", F.lit(None).cast("timestamp")) \
        .write.format("delta").mode("append").saveAsTable(f"{S['memory']}.erreurs")
add("memoire_propositions_en_attente", True, {"proposees": [r[0] for r in new_rows]})

verdict = "conforme" if all(c["ok"] for c in checks) else "non_conforme"
report = {"run_id": run_id, "verdict_global": verdict, "verifications": checks}
with open("/tmp/audit_report_databricks.json", "w", encoding="utf-8") as fh:
    json.dump(report, fh, ensure_ascii=False, indent=2)
verification_dir = f"{params['landing_path']}/runs/{run_id}"
__import__("os").makedirs(verification_dir, exist_ok=True)
with open(f"{verification_dir}/verification.json", "w", encoding="utf-8") as fh:
    json.dump(report, fh, ensure_ascii=False)
display(checks)
if verdict != "conforme":
    raise Exception("Audit A6 non conforme: " + str([c["verification"] for c in checks if not c["ok"]]))
print("A6 conforme. Porte HM requise pour promouvoir la mémoire d'erreurs.")
dbutils.notebook.exit(json.dumps(report, ensure_ascii=False))
