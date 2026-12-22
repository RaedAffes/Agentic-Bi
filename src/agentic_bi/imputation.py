"""Scenario A — deterministic imputation experiments (no LLM computes values).

Numeric experiment (9 competency scores):
  ground truth = complete records, 70/30 train/test split, held-out cells
  masked at 5 %, 15 %, 30 %; methods = mean, median, KNN (standardised,
  neighbours learned on train only). Metrics = RMSE, MAE, KS, variance ratio,
  KPI impact (global mean score before/after).

Categorical experiment (internet coverage, qualification):
  complete records, 70/30 split, masked at 5 %, 15 %, 30 %; methods = global
  mode, regional conditional mode, KNN classifier on one-hot features.
  Metrics = accuracy, macro-F1, impact on the good-connectivity rate.
"""
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from scipy.stats import ks_2samp
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split
from sklearn.neighbors import KNeighborsClassifier
from sklearn.preprocessing import StandardScaler

from . import config
from .agents.a2_quality import SKILLS, connectivite_rule

RATES = [0.05, 0.15, 0.30]
NUM_METHODS = ["moyenne", "mediane", "knn"]
CAT_METHODS = ["mode_global", "mode_conditionnel_region", "knn"]
CAT_FEATURES = ["macro_region", "connexion_statut", "annee"]


def _r(value: Any) -> float | None:
    if value is None:
        return None
    v = float(value)
    if np.isnan(v) or np.isinf(v):
        return None
    return round(v, 6)


# ---------------------------------------------------------------------------
# Numeric experiment
# ---------------------------------------------------------------------------
def run_numeric_experiment(scores_silver: pd.DataFrame) -> dict[str, Any]:
    df = scores_silver.copy()
    valid = df[SKILLS].notna().all(axis=1)
    # Content-based deterministic order: the split must not depend on pseudonym allocation.
    ordered = df.loc[valid].sort_values(by=SKILLS, kind="mergesort")
    X = ordered[SKILLS].to_numpy(dtype=float)
    n = len(X)
    idx_train, idx_test = train_test_split(np.arange(n), test_size=0.30, random_state=config.SEED)
    X_train, X_test = X[idx_train], X[idx_test]
    scaler = StandardScaler().fit(X_train)
    X_train_s = scaler.transform(X_train)
    X_test_placeholder_s = scaler.transform(np.nan_to_num(X_test, nan=0.0))
    k = 5

    results: dict[str, Any] = {}
    for rate in RATES:
        rng = np.random.default_rng(config.SEED + int(rate * 100))
        n_cells = X_test.size
        n_mask = int(round(rate * n_cells))
        flat = rng.choice(n_cells, size=n_mask, replace=False)
        mask = np.zeros(X_test.shape, dtype=bool)
        mask.flat[flat] = True
        true_masked = X_test[mask]

        rate_res: dict[str, Any] = {}
        for method in NUM_METHODS:
            pred = X_test.copy()
            if method == "moyenne":
                fill = X_train.mean(axis=0)
                idx_r, idx_c = np.where(mask)
                pred[idx_r, idx_c] = fill[idx_c]
            elif method == "mediane":
                fill = np.median(X_train, axis=0)
                idx_r, idx_c = np.where(mask)
                pred[idx_r, idx_c] = fill[idx_c]
            elif method == "knn":
                idx_r, idx_c = np.where(mask)
                # group missing columns by row
                rows = np.unique(idx_r)
                for i in rows:
                    miss = np.where(mask[i])[0]
                    obs = np.where(~mask[i])[0]
                    if len(obs) == 0:
                        pred[i, miss] = X_train[:, miss].mean(axis=0)
                        continue
                    d = np.sum((X_train_s[:, obs] - X_test_placeholder_s[i, obs]) ** 2, axis=1)
                    nn = np.argpartition(d, k)[:k]
                    pred[i, miss] = X_train[nn][:, miss].mean(axis=0)

            pred_masked = pred[mask]
            err = pred_masked - true_masked
            rmse = float(np.sqrt(np.mean(err ** 2)))
            mae = float(np.mean(np.abs(err)))
            per_col: dict[str, Any] = {}
            full_imp = X_test.copy()
            full_imp[mask] = pred[mask]
            ks_stats, var_ratios = [], []
            for j, col in enumerate(SKILLS):
                sel = mask[:, j]
                col_res: dict[str, Any] = {"nb_masques": int(sel.sum())}
                if sel.any():
                    col_err = pred[sel, j] - X_test[sel, j]
                    col_res["rmse"] = _r(np.sqrt(np.mean(col_err ** 2)))
                    col_res["mae"] = _r(np.mean(np.abs(col_err)))
                    col_res["ks_stat"] = _r(ks_2samp(X_test[:, j], full_imp[:, j]).statistic)
                    col_res["ks_pvalue"] = _r(ks_2samp(X_test[:, j], full_imp[:, j]).pvalue)
                    var_true = float(np.var(X_test[:, j]))
                    var_after = float(np.var(full_imp[:, j]))
                    col_res["var_avant"] = _r(var_true)
                    col_res["var_apres"] = _r(var_after)
                    col_res["ratio_variance"] = _r(var_after / var_true) if var_true > 0 else None
                    ks_stats.append(ks_2samp(X_test[:, j], full_imp[:, j]).statistic)
                    if var_true > 0:
                        var_ratios.append(var_after / var_true)
                per_col[col] = col_res
            mean_before = float(X_test.mean())
            mean_after = float(full_imp.mean())
            rate_res[method] = {
                "global": {
                    "rmse": _r(rmse),
                    "mae": _r(mae),
                    "nb_cellules_masquees": int(n_mask),
                    "ks_stat_moyen": _r(np.mean(ks_stats)) if ks_stats else None,
                    "ks_stat_max": _r(np.max(ks_stats)) if ks_stats else None,
                    "ratio_variance_moyen": _r(np.mean(var_ratios)) if var_ratios else None,
                    "ratio_variance_min": _r(np.min(var_ratios)) if var_ratios else None,
                    "ks_pooled_stat": _r(ks_2samp(true_masked, pred_masked).statistic),
                    "ks_pooled_pvalue": _r(ks_2samp(true_masked, pred_masked).pvalue),
                },
                "impact_kpi": {
                    "score_moyen_avant": _r(mean_before),
                    "score_moyen_apres": _r(mean_after),
                    "ecart_vs_verite": _r(mean_after - mean_before),
                },
                "par_colonne": per_col,
            }
        results[f"{int(rate * 100)}pct"] = rate_res

    # Per-column strategy: lowest average MAE over the 3 rates.
    strategy: dict[str, str] = {}
    for col in SKILLS:
        scores = {}
        for method in NUM_METHODS:
            vals = [results[f"{int(r*100)}pct"][method]["par_colonne"][col].get("mae") for r in RATES]
            scores[method] = float(np.mean([v for v in vals if v is not None]))
        best = sorted(scores.items(), key=lambda kv: (kv[1], NUM_METHODS.index(kv[0])))[0][0]
        strategy[col] = best

    return {
        "parametres": {
            "graine": config.SEED,
            "split": "70% train / 30% test",
            "n_enregistrements_complets": int(n),
            "n_train": int(len(idx_train)),
            "n_test": int(len(idx_test)),
            "taux_masquage": RATES,
            "methodes": NUM_METHODS,
            "voisins_knn": k,
            "normalisation_knn": "StandardScaler ajuste sur train uniquement",
            "fuite": "Statistiques et voisins appris uniquement sur train; cellules masquees jamais utilisees",
        },
        "resultats": results,
        "strategie_par_colonne": strategy,
        "strategie_production": "conserve_null",
        "justification_production": (
            "En production, aucun score individuel d'eleve n'est impute : un score manquant est conserve NULL "
            "ou l'enregistrement est exclu. L'experience sert a mesurer l'impact des methodes (BR8)."
        ),
    }


# ---------------------------------------------------------------------------
# Categorical experiment
# ---------------------------------------------------------------------------
def _dummy_features(train: pd.DataFrame, test: pd.DataFrame, features: list[str]) -> tuple[np.ndarray, np.ndarray]:
    both = pd.concat([train[features], test[features]], axis=0, ignore_index=True)
    dummies = pd.get_dummies(both, columns=features, dummy_na=False).astype(float)
    n_train = len(train)
    return dummies.iloc[:n_train].to_numpy(), dummies.iloc[n_train:].to_numpy()


def _global_mode(series: pd.Series) -> tuple[str, float]:
    vc = series.value_counts()
    best = sorted(vc.items(), key=lambda kv: (-kv[1], str(kv[0])))[0][0]
    return str(best), float(vc.max() / len(series))


def _regional_mode(row: pd.Series, train: pd.DataFrame, target: str) -> tuple[str, float, str]:
    subset = train[train["macro_region"] == row["macro_region"]]
    if len(subset) == 0:
        val, conf = _global_mode(train[target])
        return val, conf, "mode_global_fallback"
    vc = subset[target].value_counts()
    best = sorted(vc.items(), key=lambda kv: (-kv[1], str(kv[0])))[0][0]
    return str(best), float(vc.max() / len(subset)), "mode_conditionnel_region"


def _knn_fit_predict(train: pd.DataFrame, test: pd.DataFrame, target: str) -> tuple[list[str], list[float]]:
    Xtr, Xte = _dummy_features(train, test, CAT_FEATURES)
    scaler = StandardScaler().fit(Xtr)
    model = KNeighborsClassifier(n_neighbors=min(5, len(train)))
    model.fit(scaler.transform(Xtr), train[target].astype(str).to_numpy())
    pred = model.predict(scaler.transform(Xte))
    if hasattr(model, "predict_proba"):
        proba = model.predict_proba(scaler.transform(Xte))
        conf = proba.max(axis=1).astype(float).tolist()
    else:
        conf = [1.0] * len(pred)
    return [str(p) for p in pred], conf


def run_categorical_experiment(conn_silver: pd.DataFrame) -> dict[str, Any]:
    targets = ["couverture_internet", "qualification"]
    df = conn_silver.copy()
    df["annee"] = df["annee"].astype(int).astype(str)
    complete = df[df[targets].notna().all(axis=1)].copy()
    # Content-based deterministic order: the split must not depend on pseudonym allocation.
    order_cols = [c for c in ["pays", "gouvernorat", "localite", "annee", "connexion_statut", "couverture_internet", "qualification"] if c in complete.columns]
    complete = complete.sort_values(by=order_cols, kind="mergesort", na_position="last").reset_index(drop=True)
    train, test = train_test_split(complete, test_size=0.30, random_state=config.SEED)
    train = train.reset_index(drop=True)
    test = test.reset_index(drop=True)

    results: dict[str, Any] = {}
    for target in targets:
        results[target] = {}
        y_train = train[target].astype(str)
        for rate in RATES:
            rng = np.random.default_rng(config.SEED + int(rate * 100) + (0 if target == "couverture_internet" else 7))
            n_mask = max(1, int(round(rate * len(test))))
            masked_idx = np.sort(rng.choice(len(test), size=n_mask, replace=False))
            test_mask = test.copy()
            masked_rows = test_mask.iloc[masked_idx].copy()
            truth = masked_rows[target].astype(str).tolist()
            rate_res: dict[str, Any] = {"nb_lignes_test": int(len(test)), "nb_masquees": int(n_mask)}
            for method in CAT_METHODS:
                if method == "mode_global":
                    val, conf = _global_mode(y_train)
                    preds = [val] * n_mask
                    confs = [conf] * n_mask
                elif method == "mode_conditionnel_region":
                    preds, confs = [], []
                    for _, row in masked_rows.iterrows():
                        val, conf, _ = _regional_mode(row, train, target)
                        preds.append(val)
                        confs.append(conf)
                else:
                    preds, confs = _knn_fit_predict(train, masked_rows, target)
                acc = float(accuracy_score(truth, preds))
                f1m = float(f1_score(truth, preds, average="macro", zero_division=0))
                impact = {"delta_taux_bonne_connectivite_pts": 0.0}
                if target == "couverture_internet":
                    before = masked_rows.copy()
                    before["reseau_4g"] = before["couverture_internet"].map(lambda c: "4g" in str(c).lower())
                    before["etat"] = [connectivite_rule(c, r) for c, r in zip(before["connexion_statut"], before["reseau_4g"])]
                    after = before.copy()
                    after["couverture_internet"] = preds
                    after["reseau_4g"] = after["couverture_internet"].map(lambda c: "4g" in str(c).lower())
                    after["etat"] = [connectivite_rule(c, r) for c, r in zip(after["connexion_statut"], after["reseau_4g"])]
                    t_before = float((before["etat"] == "bonne").mean())
                    t_after = float((after["etat"] == "bonne").mean())
                    impact = {
                        "taux_bonne_connectivite_avant": _r(t_before),
                        "taux_bonne_connectivite_apres": _r(t_after),
                        "delta_taux_bonne_connectivite_pts": _r((t_after - t_before) * 100),
                    }
                rate_res[method] = {
                    "exactitude": _r(acc),
                    "f1_macro": _r(f1m),
                    "confiance_moyenne": _r(np.mean(confs)),
                    "impact_kpi": impact,
                    "exemples_predictions": {"verite": truth[:5], "predit": [str(p) for p in preds[:5]]},
                }
            results[target][f"{int(rate * 100)}pct"] = rate_res

    strategy: dict[str, str] = {}
    for target in targets:
        scores = {}
        for method in CAT_METHODS:
            accs = [results[target][f"{int(r*100)}pct"][method]["exactitude"] for r in RATES]
            f1s = [results[target][f"{int(r*100)}pct"][method]["f1_macro"] for r in RATES]
            scores[method] = (float(np.mean(accs)), float(np.mean(f1s)))
        best = sorted(
            scores.items(),
            key=lambda kv: (-kv[1][0], -kv[1][1], CAT_METHODS.index(kv[0])),
        )[0][0]
        strategy[target] = best

    return {
        "parametres": {
            "graine": config.SEED,
            "split": "70% train / 30% test",
            "n_enregistrements_complets": int(len(complete)),
            "n_train": int(len(train)),
            "n_test": int(len(test)),
            "taux_masquage": RATES,
            "methodes": CAT_METHODS,
            "variables_explicatives": CAT_FEATURES,
            "fuite": "Modes et KNN appris uniquement sur train",
        },
        "resultats": results,
        "strategie_par_colonne": strategy,
    }


# ---------------------------------------------------------------------------
# Production imputation (categorical only, after H2)
# ---------------------------------------------------------------------------
def fit_predict_missing(conn_train: pd.DataFrame, missing: pd.DataFrame, target: str, method: str) -> tuple[list[Any], list[float], str]:
    """Predict missing categorical values using the chosen strategy."""
    df_train = conn_train.copy()
    df_train["annee"] = df_train["annee"].astype(int).astype(str)
    df_miss = missing.copy()
    df_miss["annee"] = df_miss["annee"].astype(int).astype(str)
    if method == "mode_global":
        val, conf = _global_mode(df_train[target].astype(str))
        return [val] * len(df_miss), [conf] * len(df_miss), "mode_global"
    if method == "mode_conditionnel_region":
        preds, confs = [], []
        for _, row in df_miss.iterrows():
            val, conf, _ = _regional_mode(row, df_train, target)
            preds.append(val)
            confs.append(conf)
        return preds, confs, "mode_conditionnel_region"
    if method == "knn":
        preds, confs = _knn_fit_predict(df_train, df_miss, target)
        return preds, confs, "knn"
    raise ValueError(f"Methode inconnue: {method}")


def apply_production_imputation(
    conn_silver: pd.DataFrame, strategy: dict[str, str]
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Impute only real missing coverage/qualification values, then recompute the rule."""
    df = conn_silver.copy()
    complete = df[df["couverture_internet"].notna() & df["qualification"].notna()].copy()
    df["est_impute"] = False
    df["methode_imputation"] = "aucune"
    df["score_confiance"] = 1.0

    details: dict[str, Any] = {
        "strategie_appliquee": strategy,
        "lignes_imputees": 0,
        "detail": {"couverture_internet": 0, "qualification": 0},
        "confiance_moyenne": {},
    }

    missing_mask = df["couverture_internet"].isna() | df["qualification"].isna()
    if missing_mask.any():
        miss_idx = df.index[missing_mask]
        miss = df.loc[miss_idx]
        n = len(miss_idx)
        conf_matrix = np.ones((n, 0))
        methods = [["aucune"] * n for _ in range(len(miss_idx))]
        confs = np.ones(len(miss_idx))

        for target in ["couverture_internet", "qualification"]:
            mask_t = df.loc[miss_idx, target].isna().to_numpy()
            if not mask_t.any():
                continue
            method = strategy[target]
            preds, pconfs, method_name = fit_predict_missing(complete, miss, target, method)
            for k_idx, row_idx in enumerate(miss_idx):
                if not mask_t[k_idx]:
                    continue
                df.at[row_idx, target] = preds[k_idx]
                confs[k_idx] = min(confs[k_idx], float(pconfs[k_idx]))
                if methods[k_idx][0] == "aucune":
                    methods[k_idx] = []
                methods[k_idx].append(f"{target}:{method_name}")
                df.at[row_idx, "est_impute"] = True
                details["detail"][target] += 1
        for k_idx, row_idx in enumerate(miss_idx):
            if df.at[row_idx, "est_impute"]:
                df.at[row_idx, "methode_imputation"] = ";".join(methods[k_idx])
                df.at[row_idx, "score_confiance"] = round(float(confs[k_idx]), 4)
                details["lignes_imputees"] += 1
        details["confiance_moyenne"] = {
            "couverture_internet": _r(
                df.loc[df["methode_imputation"].str.contains("couverture_internet"), "score_confiance"].mean()
            ) if df["methode_imputation"].str.contains("couverture_internet").any() else None,
            "qualification": _r(
                df.loc[df["methode_imputation"].str.contains("qualification"), "score_confiance"].mean()
            ) if df["methode_imputation"].str.contains("qualification").any() else None,
        }

    # Recompute network flag and connectivity state after imputation
    df["reseau_4g"] = [None if pd.isna(c) else ("4g" in str(c).lower()) for c in df["couverture_internet"]]
    df["etat_connectivite"] = [connectivite_rule(c, r) for c, r in zip(df["connexion_statut"], df["reseau_4g"])]

    taux_imputation_lignes = float(df["est_impute"].mean())
    details["taux_imputation_lignes"] = _r(taux_imputation_lignes)
    details["taux_imputation_couverture"] = _r(float(df["couverture_internet"].isna().mean()))
    details["lignes_total"] = int(len(df))
    details["lignes_etat_bonne"] = int((df["etat_connectivite"] == "bonne").sum())
    details["lignes_etat_mauvaise"] = int((df["etat_connectivite"] == "mauvaise").sum())

    # KPI impact on real data: before (complete cases only) vs after (all rows)
    before_comp = complete.copy()
    before_comp["reseau_4g"] = before_comp["couverture_internet"].map(lambda c: "4g" in str(c).lower())
    before_comp["etat"] = [connectivite_rule(c, r) for c, r in zip(before_comp["connexion_statut"], before_comp["reseau_4g"])]
    taux_before = float((before_comp["etat"] == "bonne").mean())
    taux_after = float((df["etat_connectivite"] == "bonne").mean())
    details["impact_reel"] = {
        "base_avant_n": int(len(before_comp)),
        "taux_bonne_connectivite_avant": _r(taux_before),
        "base_apres_n": int(len(df)),
        "taux_bonne_connectivite_apres": _r(taux_after),
        "ecart_pts": _r((taux_after - taux_before) * 100),
    }
    return df, details
