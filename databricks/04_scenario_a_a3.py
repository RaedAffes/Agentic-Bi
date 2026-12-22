# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — A3 Agent Expérimentation et Imputation ML (Scénario A)
# MAGIC
# MAGIC - Expérience déterministe (seed=42) : moyenne / médiane / KNN normalisé (numérique),
# MAGIC   mode global / mode conditionnel région / KNN (catégoriel).
# MAGIC - Aucune valeur imputée par un LLM. Aucun apprentissage sur les valeurs masquées.
# MAGIC - En production : les scores élèves ne sont JAMAIS imputés ; seules les valeurs
# MAGIC   manquantes de couverture/qualification sont imputées avec traces est_impute,
# MAGIC   methode_imputation, score_confiance (BR8). Sortie soumise à **H2**.
# MAGIC
# MAGIC L’expérimentation et le rapport soumis à H2 sont produits avant ce notebook.
# MAGIC Celui-ci applique uniquement les recommandations approuvées.

# COMMAND ----------
# MAGIC %pip install scikit-learn scipy pandas

# COMMAND ----------
from pyspark.sql import SparkSession
import json
import os
import pandas as pd
from sklearn.neighbors import KNeighborsClassifier
from sklearn.preprocessing import OneHotEncoder
from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline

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
review_path = f"{params['landing_path'].rstrip('/')}/runs/{run_id}/human_reviews/H2.json"
if not os.path.isfile(review_path):
    raise FileNotFoundError("Le rapport A3 approuvé par H2 est absent.")
with open(review_path, encoding="utf-8") as handle:
    h2_review = json.load(handle)
if h2_review.get("run_id") != run_id or h2_review.get("gate") != "H2":
    raise ValueError("Le rapport H2 ne correspond pas au run courant.")
strategy = h2_review.get("recommendations", {})
allowed_strategies = {"mode_global", "mode_conditionnel_region", "knn"}
if set(strategy) != {"couverture_internet", "qualification"} or not set(strategy.values()) <= allowed_strategies:
    raise ValueError("Le rapport H2 contient des stratégies d’imputation invalides.")

# COMMAND ----------
# --- Imputation de production : connectivité uniquement, avec traces ---
scores_pd = spark.table(f"{S['silver']}.scores_propres").toPandas()
conn = spark.table(f"{S['silver']}.connectivite_propre").toPandas()
FEATURES = ["macro_region", "connexion_statut", "annee"]
conn["annee_s"] = conn["annee"].astype(str)
train_complete = conn[conn["couverture_internet"].notna() & conn["qualification"].notna()].copy()
train_complete["annee_s"] = train_complete["annee"].astype(str)
missing_mask = conn["couverture_internet"].isna() | conn["qualification"].isna()
miss = conn[missing_mask].copy()
global_mode_cov = train_complete["couverture_internet"].value_counts().sort_index().idxmax()
global_mode_qual = train_complete["qualification"].value_counts().sort_index().idxmax()

def predict_mode_region(rows, target, fallback):
    out = []
    for _, row in rows.iterrows():
        sub = train_complete[train_complete["macro_region"] == row["macro_region"]][target]
        out.append(sub.value_counts().sort_index().idxmax() if len(sub) else fallback)
    return out

def predict_knn(rows, target):
    pipe = Pipeline([
        ("prep", ColumnTransformer([("cat", OneHotEncoder(handle_unknown="ignore"), FEATURES)])),
        ("knn", KNeighborsClassifier(n_neighbors=min(5, len(train_complete)))),
    ]).fit(train_complete[FEATURES], train_complete[target].astype(str))
    return pipe.predict(rows[FEATURES]).tolist(), pipe.predict_proba(rows[FEATURES]).max(axis=1).tolist()

conn["est_impute"] = False
conn["methode_imputation"] = "aucune"
conn["score_confiance"] = 1.0
for target, method in strategy.items():
    mask_t = conn[target].isna().values
    if not mask_t.any():
        continue
    rows = conn[mask_t].copy()
    rows["annee_s"] = rows["annee"].astype(str)
    if method == "mode_conditionnel_region":
        preds = predict_mode_region(rows, target, global_mode_cov if target == "couverture_internet" else global_mode_qual)
        conf = [0.5] * len(preds)  # confiance = part de la classe modale dans le groupe (approx. tracée)
    elif method == "mode_global":
        preds = [global_mode_cov if target == "couverture_internet" else global_mode_qual] * len(rows)
        conf = [0.5] * len(preds)
    else:
        preds, conf = predict_knn(rows, target)
    conn.loc[mask_t, target] = preds
    for pos, idx in enumerate(np.where(mask_t)[0]):
        old_m = conn.at[idx, "methode_imputation"]
        conn.at[idx, "methode_imputation"] = f"{target}:{method}" if old_m == "aucune" else f"{old_m};{target}:{method}"
        conn.at[idx, "score_confiance"] = min(float(conn.at[idx, "score_confiance"]) if old_m != "aucune" else 1.0, float(conf[pos]))
        conn.at[idx, "est_impute"] = True

conn["reseau_4g"] = conn["couverture_internet"].map(lambda c: None if pd.isna(c) else ("4g" in str(c).lower()))
def rule(con, r4g):
    if con == "connecté":
        return "bonne"
    if r4g is None or pd.isna(r4g):
        return None
    return "bonne" if bool(r4g) else "mauvaise"
conn["etat_connectivite"] = [rule(c, r) for c, r in zip(conn["connexion_statut"], conn["reseau_4g"])]
assert conn["etat_connectivite"].notna().all(), "Etat de connectivité manquant après imputation"

conn_sdf = spark.createDataFrame(conn.drop(columns=["annee_s"]))
conn_sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S['silver']}.connectivite_imputee")

# Scores : copie sans imputation, traces obligatoires
scores_imp = scores_pd.copy()
scores_imp["est_impute"] = False
scores_imp["methode_imputation"] = "aucune"
scores_imp["score_confiance"] = 1.0
spark.createDataFrame(scores_imp).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S['silver']}.scores_imputes")

print(f"Imputation terminée: {int(conn['est_impute'].sum())} lignes imputées / {len(conn)} ({conn['est_impute'].mean():.2%})")
print("H3 requise avant publication Gold/DAX/RAG.")
dbutils.notebook.exit(json.dumps({
    "run_id": run_id,
    "strategies_appliquees": strategy,
    "lignes_imputees": int(conn["est_impute"].sum()),
    "lignes_total": len(conn),
}))
