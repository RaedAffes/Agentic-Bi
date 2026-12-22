"""Scenario A — deterministic imputation experiments and traceability."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from agentic_bi import config, db, imputation
from agentic_bi.agents.a2_quality import SKILLS, connectivite_rule


def _synthetic_scores(n=600, seed=42):
    rng = np.random.default_rng(seed)
    base = rng.normal(50, 15, size=(n, 1))
    noise = rng.normal(0, 4, size=(n, 9))
    X = np.clip(base + noise, 0, 150)
    df = pd.DataFrame(X, columns=SKILLS)
    df.insert(0, "candidat_id", [f"CAND_{i:06d}" for i in range(n)])
    return df


def _synthetic_conn(n=90, seed=42):
    rng = np.random.default_rng(seed)
    regions = ["Centre-Est", "Nord-Est", "Sud-Ouest"]
    rows = []
    for i in range(n):
        reg = regions[i % 3]
        cov = ["4G", "3G", "2G/EDGE"][int(rng.integers(0, 3))]
        con = ["connecté", "non connecté"][int(rng.integers(0, 2))]
        row = {
            "ecole_id": f"ECOLE_{i:04d}", "annee": 2016 + (i % 2),
            "macro_region": reg, "connexion_statut": con,
            "couverture_internet": cov, "qualification": "urbain" if i % 2 else "rural",
            "reseau_4g": "4g" in cov.lower(),
        }
        row["etat_connectivite"] = connectivite_rule(con, row["reseau_4g"])
        rows.append(row)
    df = pd.DataFrame(rows)
    # add real missing rows for production imputation
    miss = df.head(6).copy()
    miss["ecole_id"] = [f"ECOLE_M{i}" for i in range(6)]
    miss["couverture_internet"] = np.nan
    miss["qualification"] = np.nan
    miss["reseau_4g"] = None
    miss["etat_connectivite"] = None
    return pd.concat([df, miss], ignore_index=True)


def test_numeric_experiment_is_deterministic_and_knn_beats_mean():
    df = _synthetic_scores()
    r1 = imputation.run_numeric_experiment(df)
    r2 = imputation.run_numeric_experiment(df)
    assert r1 == r2
    for rate in ("5pct", "15pct", "30pct"):
        m = r1["resultats"][rate]
        assert m["knn"]["global"]["rmse"] < m["moyenne"]["global"]["rmse"]
        assert m["moyenne"]["global"]["mae"] > 0
        assert m["knn"]["global"]["nb_cellules_masquees"] == int(round(float(rate[:-3]) / 100 * r1["parametres"]["n_test"] * 9))
    assert set(r1["strategie_par_colonne"]) == set(SKILLS)
    assert r1["strategie_production"] == "conserve_null"


def test_categorical_experiment_and_production_trace():
    conn = _synthetic_conn()
    exp = imputation.run_categorical_experiment(conn)
    assert set(exp["strategie_par_colonne"]) == {"couverture_internet", "qualification"}
    df_out, details = imputation.apply_production_imputation(conn, exp["strategie_par_colonne"])
    assert details["lignes_imputees"] == 6
    imputed = df_out[df_out["est_impute"]]
    assert len(imputed) == 6
    assert (imputed["methode_imputation"] != "aucune").all()
    assert imputed["score_confiance"].between(0, 1).all()
    assert df_out["etat_connectivite"].notna().all()
    for c, r in zip(df_out["connexion_statut"], df_out["reseau_4g"]):
        assert connectivite_rule(c, r) in ("bonne", "mauvaise")
    assert details["taux_imputation_lignes"] == round(6 / len(conn), 4)


def test_batch_checkpoint_resume(isolated_env):
    df = _synthetic_scores(n=4500)
    db_path = isolated_env["db"]
    # first run fails after lot 0
    with pytest.raises(RuntimeError):
        from agentic_bi.agents import a3_imputation
        a3_imputation.write_scores_in_batches("run_batch", df, fail_after_lot=0, db_path=db_path)
    assert db.scalar("SELECT COUNT(*) FROM silver.scores_imputes", db_path=db_path) == a3_imputation.BATCH_SIZE
    info = a3_imputation.write_scores_in_batches("run_batch", df, fail_after_lot=None, db_path=db_path)
    assert info["lignes_table"] == 4500
    assert db.scalar("SELECT COUNT(DISTINCT candidat_id) FROM silver.scores_imputes", db_path=db_path) == 4500
