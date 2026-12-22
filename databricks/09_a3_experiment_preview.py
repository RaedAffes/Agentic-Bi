# Databricks notebook source
# MAGIC %md
# MAGIC # A3 — Prévisualisation des stratégies d’imputation (porte H2)
# MAGIC
# MAGIC Évalue les stratégies sur des cellules masquées, sans écrire de valeur imputée
# MAGIC dans Silver. Le rapport est enregistré par run avant de demander l’approbation H2.

# COMMAND ----------
# MAGIC %pip install scikit-learn pandas

# COMMAND ----------
import json
import os

import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split
from sklearn.neighbors import KNeighborsClassifier
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema_prefix", "agentic_bi")
dbutils.widgets.text("run_id", "run_databricks")
catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
run_id = dbutils.widgets.get("run_id")

params = {
    row["cle"]: row["valeur"]
    for row in spark.sql(f"SELECT cle, valeur FROM {catalog}.{prefix}_meta.parametres").collect()
}
schemas = json.loads(params["schemas"])
silver = f"{catalog}.{schemas['silver']}"
seed = 42

# COMMAND ----------
# Compare numeric methods on held-out, masked competency scores; production never imputes scores.
scores = spark.table(f"{silver}.scores_propres").toPandas()
skills = [
    "reformulating_problem", "recursive", "abstraction_and_modeling", "decomposition",
    "evaluating", "hypothesis_generation", "heuristic_reasoning", "data_processing", "data_representation",
]
complete_scores = scores[scores[skills].notna().all(axis=1)].copy()
if len(complete_scores) < 10:
    raise ValueError("A3/H2: échantillon de scores complet insuffisant pour l’expérimentation.")
complete_scores = complete_scores.sort_values(by=skills, kind="mergesort").reset_index(drop=True)
values = complete_scores[skills].to_numpy(dtype=float)
train_scores, test_scores = train_test_split(values, test_size=0.30, random_state=seed)
scaler = StandardScaler().fit(train_scores)
train_scaled = scaler.transform(train_scores)
test_scaled = scaler.transform(test_scores)
numeric_results = []
for rate in (0.05, 0.15, 0.30):
    rng = np.random.default_rng(seed + int(rate * 100))
    mask = np.zeros(test_scores.shape, dtype=bool)
    mask.flat[rng.choice(mask.size, size=int(round(rate * mask.size)), replace=False)] = True
    predictions = {
        "moyenne": test_scores.copy(),
        "mediane": test_scores.copy(),
        "knn": test_scores.copy(),
    }
    rows_with_mask = np.unique(np.where(mask)[0])
    for row_index in rows_with_mask:
        missing_columns = np.where(mask[row_index])[0]
        observed_columns = np.where(~mask[row_index])[0]
        for column in missing_columns:
            predictions["moyenne"][row_index, column] = train_scores[:, column].mean()
            predictions["mediane"][row_index, column] = np.median(train_scores[:, column])
        distances = np.sum(
            (train_scaled[:, observed_columns] - test_scaled[row_index, observed_columns]) ** 2,
            axis=1,
        )
        neighbors = np.argpartition(distances, min(4, len(distances) - 1))[:min(5, len(distances))]
        predictions["knn"][row_index, missing_columns] = train_scores[neighbors][:, missing_columns].mean(axis=0)
    for method, predicted in predictions.items():
        error = predicted[mask] - test_scores[mask]
        numeric_results.append({
            "methode": method,
            "taux_masquage": rate,
            "rmse": float(np.sqrt(np.mean(error ** 2))),
            "mae": float(np.mean(np.abs(error))),
        })

# COMMAND ----------
# Compare three categorical methods on coverage and qualification; no production write here.
connectivity = spark.table(f"{silver}.connectivite_propre").toPandas()
required = {"macro_region", "connexion_statut", "annee", "couverture_internet", "qualification"}
missing_columns = sorted(required - set(connectivity.columns))
if missing_columns:
    raise ValueError(f"A3/H2: colonnes requises absentes de Silver: {missing_columns}")
connectivity["annee"] = connectivity["annee"].astype(str)
complete = connectivity[
    connectivity["couverture_internet"].notna() & connectivity["qualification"].notna()
].copy()
if len(complete) < 10:
    raise ValueError("A3/H2: échantillon de connectivité complet insuffisant pour l’expérimentation.")
complete = complete.sort_values(
    by=["pays", "gouvernorat", "localite", "annee", "connexion_statut", "couverture_internet", "qualification"],
    kind="mergesort",
    na_position="last",
).reset_index(drop=True)
train, test = train_test_split(complete, test_size=0.30, random_state=seed)
features = ["macro_region", "connexion_statut", "annee"]
categorical_results = []
for target in ("couverture_internet", "qualification"):
    y_train = train[target].astype(str)
    for rate in (0.05, 0.15, 0.30):
        rng = np.random.default_rng(seed + int(rate * 100) + (0 if target == "couverture_internet" else 7))
        indices = np.sort(rng.choice(len(test), size=max(1, int(round(rate * len(test)))), replace=False))
        rows = test.iloc[indices].copy()
        truth = rows[target].astype(str).tolist()
        global_mode = y_train.value_counts().sort_index().idxmax()
        predictions = {
            "mode_global": [global_mode] * len(rows),
            "mode_conditionnel_region": [],
        }
        for _, row in rows.iterrows():
            regional = y_train[train["macro_region"].values == row["macro_region"]]
            predictions["mode_conditionnel_region"].append(
                regional.value_counts().sort_index().idxmax() if len(regional) else global_mode
            )
        model = Pipeline([
            ("prep", ColumnTransformer([("cat", OneHotEncoder(handle_unknown="ignore"), features)])),
            ("knn", KNeighborsClassifier(n_neighbors=min(5, len(train)))),
        ]).fit(train[features], y_train)
        predictions["knn"] = model.predict(rows[features]).tolist()
        for method, predicted in predictions.items():
            categorical_results.append({
                "cible": target,
                "methode": method,
                "taux_masquage": rate,
                "exactitude": float(accuracy_score(truth, predicted)),
                "f1_macro": float(f1_score(truth, predicted, average="macro", zero_division=0)),
                "n_test": len(rows),
            })

metrics = pd.DataFrame(categorical_results)
recommendations = {}
for target in ("couverture_internet", "qualification"):
    means = (
        metrics[metrics["cible"] == target]
        .groupby("methode", as_index=False)[["exactitude", "f1_macro"]]
        .mean()
        .sort_values(["exactitude", "methode"], ascending=[False, True])
    )
    recommendations[target] = means.iloc[0]["methode"]

review = {
    "run_id": run_id,
    "gate": "H2",
    "seed": seed,
    "recommendations": recommendations,
    "numeric_results": numeric_results,
    "categorical_results": categorical_results,
    "decision": "Approuver autorise A3 à appliquer ces recommandations; refuser arrête le run.",
}
review_path = f"{params['landing_path'].rstrip('/')}/runs/{run_id}/human_reviews/H2.json"
os.makedirs(os.path.dirname(review_path), exist_ok=True)
with open(review_path, "w", encoding="utf-8") as handle:
    json.dump(review, handle, ensure_ascii=False, indent=2)

display(metrics)
print(json.dumps(review, ensure_ascii=False))
dbutils.notebook.exit(json.dumps(review, ensure_ascii=False))
