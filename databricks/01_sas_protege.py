# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — SAS protégé (zone protégée, hors IA) — Scénario B
# MAGIC
# MAGIC 1. Normalisation Unicode / casse / abréviations
# MAGIC 2. Rapprochement TF-IDF + cosinus (déduplique AVANT pseudonymisation)
# MAGIC 3. Pseudonymisation HMAC-SHA256 avec la clé du Secret Scope
# MAGIC 4. Écrit uniquement des pseudonymes (ECOLE_XXXX, CAND_XXXXXX) dans le volume landing
# MAGIC
# MAGIC Le nom réel et la correspondance restent dans `protected.vault_ecole`
# MAGIC (ACL restreinte). Aucun agent n'a accès à ce notebook ni à ce schéma.

# COMMAND ----------
# MAGIC %pip install scikit-learn pandas

# COMMAND ----------
import hashlib
import hmac
import re
import unicodedata
import uuid

import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema_prefix", "agentic_bi")
dbutils.widgets.text("run_id", "run_databricks")
catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
run_id = dbutils.widgets.get("run_id")

params = {r["cle"]: r["valeur"] for r in spark.sql(
    f"SELECT cle, valeur FROM {catalog}.{prefix}_meta.parametres"
).collect()}
schemas = __import__("json").loads(params["schemas"])
raw_path = params["raw_path"]
landing_path = params["landing_path"]
scope = params["secret_scope"]

HMAC_KEY = dbutils.secrets.get(scope=scope, key="hmac-key").encode("utf-8")

# COMMAND ----------
def strip_accents_lower(value) -> str:
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return ""
    s = unicodedata.normalize("NFKD", str(value)).encode("ascii", "ignore").decode("ascii").lower()
    return s


def token_text(value) -> str:
    s = re.sub(r"[^a-z0-9]+", " ", strip_accents_lower(value))
    return re.sub(r"\s+", " ", s).strip()


def canon_name(value) -> str:
    s = token_text(value)
    s = re.sub(r"\be p\b", "ep", s)
    s = re.sub(r"\bep\b", "ecole preparatoire", s)
    s = re.sub(r"\becole prep\b", "ecole preparatoire", s)
    return re.sub(r"\s+", " ", s).strip()


def stype(c: str):
    for t in ("ecole primaire", "ecole preparatoire", "college", "lycee"):
        if c.startswith(t):
            return t
    return None


GOV_FIX = {"mnastir": "monastir", "mednine": "medenine", "kef": "le kef", "matmata": "gabes"}
def norm_gov(value) -> str:
    s = token_text(value)
    return GOV_FIX.get(s, s)


def hmac_token(namespace: str, value: str) -> str:
    return hmac.new(HMAC_KEY, f"{namespace}:{value}".encode("utf-8"), hashlib.sha256).hexdigest()[:24]


# COMMAND ----------
# Lecture des sources brutes (zone protégée)
conn_pd = spark.read.csv(f"{raw_path}/connectivite_etablissements.csv", header=True, sep=",", inferSchema=False, multiLine=False).toPandas()
scores_pd = spark.read.csv(f"{raw_path}/score_par_competence.csv", header=True, sep=",", inferSchema=False).toPandas()

# 1) Rapprochement TF-IDF (déduplication avant pseudonymisation)
canon = [canon_name(n) for n in conn_pd["Etablissement"]]
govs = [norm_gov(g) for g in conn_pd["Gouvernorat"]]
vec = TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4), min_df=1, sublinear_tf=True)
sim = cosine_similarity(vec.fit_transform(canon))
parent = list(range(len(canon)))

def find(x):
    while parent[x] != x:
        parent[x] = parent[parent[x]]
        x = parent[x]
    return x

def union(a, b):
    ra, rb = find(a), find(b)
    if ra != rb:
        parent[rb] = ra

for i in range(len(canon)):
    for j in range(i + 1, len(canon)):
        ti, tj = stype(canon[i]), stype(canon[j])
        if ti and tj and ti != tj:
            continue
        s = float(sim[i, j])
        if canon[i] == canon[j] or (s >= 0.90 and govs[i] == govs[j]) or s >= 0.96:
            union(i, j)

groups = {}
for i, r in enumerate(find(i) for i in range(len(canon))):
    groups.setdefault(r, []).append(i)
cluster_rep = {}
for r, idx in groups.items():
    counts = {}
    for i in idx:
        counts[canon[i]] = counts.get(canon[i], 0) + 1
    cluster_rep[r] = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
cluster_keys = [cluster_rep[find(i)] for i in range(len(canon))]

# 2) Coffre protégé (schéma protected, accès restreint)
vault_table = f"{catalog}.{schemas['protected']}.vault_ecole"
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {vault_table} (
  ecole_id STRING, token STRING, nom_canonique STRING, cree_le TIMESTAMP
) USING DELTA
""")
existing = {r["token"]: r["ecole_id"] for r in spark.table(vault_table).collect()}
new_tokens = sorted({hmac_token("ecole", k) for k in set(cluster_keys)} - set(existing))
max_num = max([int(re.search(r"(\d+)$", v).group(1)) for v in existing.values()], default=0)
rows = []
for tok in new_tokens:
    max_num += 1
    label = f"ECOLE_{max_num:04d}"
    existing[tok] = label
    canon_val = next(k for k in set(cluster_keys) if hmac_token("ecole", k) == tok)
    rows.append((label, tok, canon_val))
if rows:
    spark.createDataFrame(rows, ["ecole_id", "token", "nom_canonique"]).withColumn(
        "cree_le", __import__("pyspark.sql.functions", fromlist=["current_timestamp"]).current_timestamp()
    ).write.format("delta").mode("append").saveAsTable(vault_table)
school_map = {k: existing[hmac_token("ecole", k)] for k in set(cluster_keys)}

conn_out = pd.DataFrame({
    "source_ligne": np.arange(2, len(conn_pd) + 2),
    "ecole_id": [school_map[k] for k in cluster_keys],
    "region_source": conn_pd["Region_etablissement"].str.strip(),
    "pays_source": conn_pd["Pays"].str.strip(),
    "annee_source": conn_pd["Year"].str.strip(),
    "gouvernorat_source": conn_pd["Gouvernorat"].str.strip(),
    "connexion_source": conn_pd["Connexion de l'etablissement"].str.strip(),
    "couverture_source": conn_pd["couverture d'internet"].str.strip(),
    "qualification_source": conn_pd["Qualification"].str.strip(),
    "connectivite_ancienne_source": conn_pd["Connectivité"].str.strip(),
})

# 3) Pseudonymisation des candidats
cand_vault = f"{catalog}.{schemas['protected']}.vault_candidat"
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {cand_vault} (
  candidat_id STRING, token STRING, id_source STRING, cree_le TIMESTAMP
) USING DELTA
""")
raw_ids = scores_pd["id_candidat"].astype(str).str.strip().tolist()
existing_c = {r["token"]: r["candidat_id"] for r in spark.table(cand_vault).collect()}
new_ct = sorted({hmac_token("candidat", r) for r in set(raw_ids)} - set(existing_c))
max_c = max([int(re.search(r"(\d+)$", v).group(1)) for v in existing_c.values()], default=0)
crows = []
for tok in new_ct:
    max_c += 1
    label = f"CAND_{max_c:06d}"
    existing_c[tok] = label
    crows.append((label, tok, next(r for r in set(raw_ids) if hmac_token("candidat", r) == tok)))
if crows:
    from pyspark.sql.functions import current_timestamp
    spark.createDataFrame(crows, ["candidat_id", "token", "id_source"]).withColumn(
        "cree_le", current_timestamp()
    ).write.format("delta").mode("append").saveAsTable(cand_vault)
cand_map = {r: existing_c[hmac_token("candidat", r)] for r in set(raw_ids)}

score_out = scores_pd.copy()
score_out.insert(0, "candidat_id", [cand_map[r] for r in raw_ids])
score_out.insert(1, "source_ligne", np.arange(2, len(scores_pd) + 2))
score_out.insert(2, "id_format_scientifique", [bool(re.search(r"E\+", r, flags=re.I)) for r in raw_ids])
score_out = score_out.drop(columns=["id_candidat"])
score_out["ecole_id"] = None  # fichier fourni sans colonne etablissement

# 4) Écriture en zone agents : pseudonymes uniquement
conn_out.to_csv(f"{landing_path}/connectivite_pseudonymisee.csv", index=False, encoding="utf-8")
score_out.to_csv(f"{landing_path}/scores_pseudonymises.csv", index=False, encoding="utf-8")

print(f"Connectivité: {len(conn_out)} lignes, {conn_out['ecole_id'].nunique()} pseudonymes")
print(f"Scores: {len(score_out)} lignes, {score_out['candidat_id'].nunique()} pseudonymes")
