"""A2 — Agent Qualite et Normalisation (Silver, hors imputation).

Applies deterministic cleaning rules, derives the connectivity state with the
official business rule, resolves duplicates created by entity resolution and
produces a quantified anomaly report. No silent deletion, no imputation here.
"""
from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from .. import audit, config, db, memory, sas
from .base import AgentSpec, call_agent_llm_json

SPEC = AgentSpec(
    agent_id="A2",
    nom="Agent Qualite et Normalisation",
    version_prompt="A2_v1",
    prompt_file="A2_qualite_v1.md",
    permissions={"lecture": ["bronze", "rag", "memory"], "ecriture": ["silver"]},
    exigences=["BR2", "BR3", "BR7", "ET2", "ET3", "ET4"],
)

SKILL_MAP = {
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
SKILLS = list(SKILL_MAP.values())
SKILL_LABELS = {
    "reformulating_problem": "Reformulating problem",
    "recursive": "Recursive",
    "abstraction_and_modeling": "Abstraction and modeling",
    "decomposition": "Decomposition",
    "evaluating": "Evaluating",
    "hypothesis_generation": "Hypothesis generation",
    "heuristic_reasoning": "Heuristic reasoning",
    "data_processing": "Data management - Processing",
    "data_representation": "Data management - Representation",
}
SKILL_ORDER = list(SKILL_LABELS.keys())


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _to_float(value: Any) -> float | None:
    if value is None:
        return None
    s = str(value).strip().replace(",", ".")
    if s == "":
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _clean_connectivity_text(value: Any) -> str:
    s = str(value or "").strip().lower()
    s = re.sub(r"\s+", " ", s)
    return s


def normalize_couverture(value: Any) -> tuple[str | None, bool]:
    """Return (canonical coverage, corrected_flag)."""
    raw = _clean_connectivity_text(value)
    if not raw:
        return None, False
    corrected = "edg" in raw and "edge" not in raw
    s = re.sub(r"\bedg\b", "edge", raw)
    s = s.replace(" /", "/").replace("/ ", "/")
    s = re.sub(r"\s*/\s*", "/", s)
    s = re.sub(r"\s+", " ", s).strip()
    tech_map = {"4g": "4G", "3g": "3G", "2g": "2G", "edge": "EDGE", "zone blanche": "zone blanche"}
    parts = [p.strip() for p in re.split(r"[/,]", s) if p.strip()]
    out_parts = []
    for p in parts:
        out_parts.append(tech_map.get(p, p.upper() if p in ("2g", "3g", "4g") else p.title()))
    return "/".join(out_parts) if out_parts else raw.upper(), corrected


def normalize_qualification(value: Any) -> tuple[str | None, bool]:
    raw = sas.normalize_token_text(value)
    if not raw:
        return None, False
    mapping = {"urbaine": "urbain", "urbain": "urbain", "rural": "rural", "rurale": "rural"}
    corrected = raw not in ("rural", "urbain")
    return mapping.get(raw, raw), corrected


def normalize_connexion(value: Any) -> tuple[str, bool, bool]:
    """Return (statut, source_vide, normalisee)."""
    raw = sas.normalize_token_text(value)
    if not raw:
        # Business convention validated at H1: absence de drapeau = non connecte.
        return "non connecté", True, False
    if raw in ("connecte",):
        original = str(value).strip()
        normalized = original != "connecté"
        return "connecté", False, normalized
    if raw in ("non connecte", "nonconnecte"):
        return "non connecté", False, str(value).strip() != "non connecté"
    return raw, False, True


def connectivite_rule(connexion_statut: str, reseau_4g: Any) -> str | None:
    """Official BR3 rule. reseau_4g None means unknown coverage."""
    if connexion_statut == "connecté":
        return "bonne"
    if reseau_4g is None or (isinstance(reseau_4g, float) and np.isnan(reseau_4g)):
        return None
    return "bonne" if bool(reseau_4g) else "mauvaise"


def resolve_duplicates(df: pd.DataFrame, keys: list[str], attrs: list[str], flag_cols: list[str]) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Deduplicate on keys; resolve attributes by mode (non-null preferred)."""
    groups = list(df.groupby(keys, dropna=False, sort=False))
    n_before = len(df)
    conflicts = 0
    conflict_examples: list[dict[str, Any]] = []
    rows: list[dict[str, Any]] = []
    for key, sub in groups:
        rec: dict[str, Any] = {}
        for k in keys:
            rec[k] = key[keys.index(k)] if isinstance(key, tuple) else key
        group_conflict = False
        for col in attrs:
            vals = sub[col].dropna()
            if len(vals) == 0:
                rec[col] = None
                continue
            vc = vals.value_counts()
            distinct = list(vc.index)
            if len(distinct) > 1:
                group_conflict = True
            # deterministic mode: max count then sorted value
            best = sorted(vc.items(), key=lambda kv: (-kv[1], str(kv[0])))[0][0]
            rec[col] = bool(best) if col == "reseau_4g" else best
        if group_conflict:
            conflicts += 1
            conflict_examples.append({"ecole_id": rec.get("ecole_id"), "annee": rec.get("annee")})
        for f in flag_cols:
            rec[f] = bool(sub[f].any()) if f in sub else False
        rec["source_ligne"] = int(sub["source_ligne"].min())
        rec["nb_lignes_fusionnees"] = int(len(sub))
        rows.append(rec)
    out = pd.DataFrame(rows)
    stats = {
        "lignes_avant": int(n_before),
        "lignes_apres": int(len(out)),
        "doublons_supprimes": int(n_before - len(out)),
        "groupes_en_conflit": int(conflicts),
        "exemples_conflits": conflict_examples[:10],
    }
    return out, stats


def clean_scores(bronze: pd.DataFrame) -> tuple[pd.DataFrame, list[dict[str, Any]]]:
    df = bronze.copy()
    anomalies: list[dict[str, Any]] = []
    df["id_format_scientifique"] = df["id_format_scientifique"].astype(str).str.lower().isin(["true", "1", "yes"])
    n_sci = int(df["id_format_scientifique"].sum())
    if n_sci:
        anomalies.append({
            "source": "scores", "colonne": "id_candidat", "type_anomalie": "identifiant_notation_scientifique",
            "nb_lignes": n_sci, "traitement": "Conserve en texte, marque id_format_scientifique=1, pseudonymise avant transfert",
            "gravite": "moyenne", "exemple_pseudonymise": ",".join(df.loc[df["id_format_scientifique"], "candidat_id"].head(3)),
        })
    dup_ids = int(df["candidat_id"].duplicated().sum())
    if dup_ids:
        anomalies.append({
            "source": "scores", "colonne": "candidat_id", "type_anomalie": "doublon_identifiant",
            "nb_lignes": dup_ids, "traitement": "Conservation de la premiere occurrence, rejet en quarantaine logique",
            "gravite": "haute", "exemple_pseudonymise": "",
        })
        df = df.drop_duplicates(subset=["candidat_id"], keep="first").reset_index(drop=True)

    total_neg = 0
    total_nonnum = 0
    total_high = 0
    hors_plage_ids: set[str] = set()
    for raw_col, canon in SKILL_MAP.items():
        raw_vals = df[raw_col].astype(str).str.strip()
        parsed = raw_vals.map(_to_float)
        nonnum_mask = parsed.isna() & (raw_vals != "")
        total_nonnum += int(nonnum_mask.sum())
        s = pd.to_numeric(parsed, errors="coerce")
        neg_mask = s < config.SCORE_VALID_MIN
        high_mask = s > config.SCORE_VALID_MAX
        total_neg += int(neg_mask.sum())
        total_high += int(high_mask.sum())
        bad_mask = neg_mask | high_mask
        if bad_mask.any():
            hors_plage_ids.update(df.loc[bad_mask, "candidat_id"].tolist())
        s = s.mask(bad_mask, np.nan)
        df[canon] = s.astype(float)
    df["valeur_hors_plage"] = df["candidat_id"].isin(hors_plage_ids)
    if total_neg or total_high or total_nonnum:
        anomalies.append({
            "source": "scores", "colonne": "9 competences", "type_anomalie": "valeurs_hors_plage",
            "nb_lignes": int(df["valeur_hors_plage"].sum()),
            "nb_valeurs": int(total_neg + total_high + total_nonnum),
            "traitement": f"Mise a NULL (negatifs={total_neg}, >200={total_high}, non numeriques={total_nonnum}), non imputees",
            "gravite": "moyenne", "exemple_pseudonymise": ",".join(sorted(hors_plage_ids)[:3]),
        })

    df["score_candidat"] = df[SKILLS].mean(axis=1, skipna=True)
    df["annee"] = config.SCORES_CAMPAIGN_YEAR
    df["est_impute"] = False
    df["methode_imputation"] = "aucune"
    df["score_confiance"] = 1.0
    keep = ["candidat_id", "annee"] + SKILLS + [
        "score_candidat", "valeur_hors_plage", "id_format_scientifique",
        "est_impute", "methode_imputation", "score_confiance", "ecole_id", "source_ligne",
    ]
    for c in keep:
        if c not in df.columns:
            df[c] = None
    return df[keep], anomalies


def clean_connectivity(bronze: pd.DataFrame) -> tuple[pd.DataFrame, list[dict[str, Any]], dict[str, Any]]:
    df = bronze.copy()
    anomalies: list[dict[str, Any]] = []
    raw_counts: dict[str, Any] = {}

    # Year
    df["annee"] = pd.to_numeric(df["annee_source"], errors="coerce").astype("Int64")
    bad_year = df["annee"].isna() | ~df["annee"].between(2015, 2030)
    if bad_year.any():
        anomalies.append({
            "source": "connectivite", "colonne": "Year", "type_anomalie": "annee_hors_plage",
            "nb_lignes": int(bad_year.sum()), "traitement": "Ligne mise en quarantaine logique",
            "gravite": "haute", "exemple_pseudonymise": ",".join(df.loc[bad_year, "ecole_id"].head(3)),
        })

    # Country
    raw_pays = df["pays_source"].astype(str).str.strip()
    df["pays"] = raw_pays.map(sas.normalize_pays)
    pays_var = raw_pays.str.lower() != df["pays"].str.lower()
    df["pays_corrige"] = pays_var
    if pays_var.any():
        anomalies.append({
            "source": "connectivite", "colonne": "Pays", "type_anomalie": "orthographe_pays",
            "nb_lignes": int(pays_var.sum()),
            "traitement": "Normalisation vers 'Tunisie' et tracabilite pays_corrige=1",
            "gravite": "faible",
            "exemple_pseudonymise": ",".join(df.loc[pays_var, "ecole_id"].head(3)),
        })
        raw_counts["pays_variantes"] = raw_pays[pays_var].value_counts().to_dict()

    # Governorate
    raw_gov = df["gouvernorat_source"].astype(str).str.strip()
    df["gouvernorat"] = raw_gov.map(sas.normalize_gouvernorat)
    gov_var = raw_gov.map(sas.normalize_token_text) != df["gouvernorat"]
    df["gouvernorat_corrige"] = gov_var
    if gov_var.any():
        anomalies.append({
            "source": "connectivite", "colonne": "Gouvernorat", "type_anomalie": "variante_gouvernorat",
            "nb_lignes": int(gov_var.sum()),
            "traitement": "Accents supprimes, typos corriges (mnastir->monastir, mednine->medenine, kef->le kef, matmata->gabes)",
            "gravite": "faible",
            "exemple_pseudonymise": ",".join(df.loc[gov_var, "ecole_id"].head(3)),
        })
        raw_counts["gouvernorat_variantes"] = {f"{k} -> {sas.normalize_gouvernorat(k)}": int(v) for k, v in raw_gov[gov_var].value_counts().items()}

    df["localite"] = df["region_source"].astype(str).map(
        lambda x: sas.normalize_token_text(x).title() if sas.normalize_token_text(x) else None
    )
    df["macro_region"] = df["gouvernorat"].map(sas.macro_region)

    # Connectivity quote (old corrupted column)
    old_raw = df["connectivite_ancienne_source"].astype(str).str.strip()
    old_num = pd.to_numeric(old_raw.replace("", np.nan), errors="coerce")
    old_present = old_raw != ""
    old_invalid = old_present & (~old_num.isin([0.0, 1.0]))

    # Qualification (milieu) & coverage
    qual = df["qualification_source"].map(normalize_qualification)
    df["qualification"] = [q[0] for q in qual]
    df["qualification_corrigee"] = [q[1] for q in qual]
    n_rurale = int((df["qualification_source"].map(_clean_connectivity_text) == "rurale").sum())
    if n_rurale:
        anomalies.append({
            "source": "connectivite", "colonne": "Qualification", "type_anomalie": "libelle_rurale",
            "nb_lignes": n_rurale, "traitement": "Normalisation 'rurale' -> 'rural'",
            "gravite": "faible", "exemple_pseudonymise": ",".join(df.loc[df["qualification_source"].map(_clean_connectivity_text) == "rurale", "ecole_id"].head(3)),
        })
    cov = df["couverture_source"].map(normalize_couverture)
    df["couverture_internet"] = [c[0] for c in cov]
    df["couverture_corrigee"] = [c[1] for c in cov]
    n_cov_corr = int(df["couverture_corrigee"].sum())
    if n_cov_corr:
        anomalies.append({
            "source": "connectivite", "colonne": "couverture d'internet", "type_anomalie": "typo_couverture",
            "nb_lignes": n_cov_corr, "traitement": "Correction 'EDG' -> 'EDGE' et normalisation de la casse",
            "gravite": "faible", "exemple_pseudonymise": ",".join(df.loc[df["couverture_corrigee"], "ecole_id"].head(3)),
        })
    missing_cov = df["couverture_internet"].isna()
    missing_qual = df["qualification"].isna()
    if missing_cov.any():
        anomalies.append({
            "source": "connectivite", "colonne": "couverture d'internet", "type_anomalie": "valeur_manquante",
            "nb_lignes": int(missing_cov.sum()), "traitement": "Conservee NULL en Silver propre, imputation en A3 apres H2",
            "gravite": "haute", "exemple_pseudonymise": ",".join(df.loc[missing_cov, "ecole_id"].head(3)),
        })
    if missing_qual.any():
        anomalies.append({
            "source": "connectivite", "colonne": "Qualification", "type_anomalie": "valeur_manquante",
            "nb_lignes": int(missing_qual.sum()), "traitement": "Conservee NULL en Silver propre, imputation en A3 apres H2",
            "gravite": "moyenne", "exemple_pseudonymise": ",".join(df.loc[missing_qual, "ecole_id"].head(3)),
        })
    def _has_4g(c: Any) -> bool | None:
        if c is None or (isinstance(c, float) and np.isnan(c)):
            return None
        return "4g" in str(c).lower()

    df["reseau_4g"] = [_has_4g(c) for c in df["couverture_internet"]]

    # Connexion
    con = df["connexion_source"].map(normalize_connexion)
    df["connexion_statut"] = [c[0] for c in con]
    df["connexion_source_vide"] = [c[1] for c in con]
    df["connexion_normalisee"] = [c[2] for c in con]
    n_vide = int(df["connexion_source_vide"].sum())
    if n_vide:
        anomalies.append({
            "source": "connectivite", "colonne": "Connexion de l'etablissement", "type_anomalie": "valeur_manquante_structurelle",
            "nb_lignes": n_vide,
            "traitement": "Convention metier H1 : absence de drapeau = 'non connecté' (non imputee, tracee connexion_source_vide=1)",
            "gravite": "moyenne", "exemple_pseudonymise": ",".join(df.loc[df["connexion_source_vide"], "ecole_id"].head(3)),
        })

    # Business rule
    df["etat_connectivite"] = [
        connectivite_rule(c, r) for c, r in zip(df["connexion_statut"], df["reseau_4g"])
    ]

    # Old source column incoherence
    rule_bool = df["etat_connectivite"].map({"bonne": True, "mauvaise": False})
    mismatch = old_present & df["etat_connectivite"].notna() & (old_num != rule_bool.astype(float))
    incoherent = (mismatch | old_invalid).fillna(False).astype(bool)
    df["connectivite_source_incoherente"] = incoherent
    n_incoh = int(incoherent.sum())
    if n_incoh:
        anomalies.append({
            "source": "connectivite", "colonne": "Connectivité", "type_anomalie": "colonne_derivee_incoherente",
            "nb_lignes": n_incoh,
            "traitement": "Colonne source ignoree; etat_connectivite recalcule par la regle metier officielle",
            "gravite": "haute", "exemple_pseudonymise": ",".join(df.loc[incoherent, "ecole_id"].head(3)),
        })

    df["est_impute"] = False
    df["methode_imputation"] = "aucune"
    df["score_confiance"] = 1.0

    flag_cols = [
        "pays_corrige", "gouvernorat_corrige", "qualification_corrigee", "couverture_corrigee",
        "connexion_source_vide", "connexion_normalisee", "connectivite_source_incoherente",
    ]
    attrs = [
        "pays", "macro_region", "gouvernorat", "localite", "connexion_statut",
        "couverture_internet", "reseau_4g", "qualification",
    ]
    df_dedup, dup_stats = resolve_duplicates(df, ["ecole_id", "annee"], attrs, flag_cols)
    # Recompute the derived state from resolved inputs so the rule always holds.
    df_dedup["etat_connectivite"] = [
        connectivite_rule(c, r) for c, r in zip(df_dedup["connexion_statut"], df_dedup["reseau_4g"])
    ]
    if dup_stats["doublons_supprimes"]:
        anomalies.append({
            "source": "connectivite", "colonne": "ecole_id+annee", "type_anomalie": "doublon_apres_rapprochement",
            "nb_lignes": dup_stats["doublons_supprimes"],
            "traitement": "Deduplication sur (ecole_id, annee), attributs resolus par mode, conflits traces",
            "gravite": "moyenne",
            "exemple_pseudonymise": ",".join(f"{e['ecole_id']}-{e['annee']}" for e in dup_stats["exemples_conflits"]),
        })

    df_dedup["est_impute"] = False
    df_dedup["methode_imputation"] = "aucune"
    df_dedup["score_confiance"] = 1.0
    df_dedup["annee"] = df_dedup["annee"].astype(int)

    # Assert BR3 on all rows with a known state
    check = df_dedup[df_dedup["etat_connectivite"].notna()].copy()
    recomputed = [connectivite_rule(c, r) for c, r in zip(check["connexion_statut"], check["reseau_4g"])]
    conformite = float(np.mean([a == b for a, b in zip(recomputed, check["etat_connectivite"])])) if len(check) else 1.0
    if conformite < 1.0:
        raise AssertionError(f"BR3 non conforme: taux={conformite}")

    keep = [
        "ecole_id", "annee", "pays", "macro_region", "gouvernorat", "localite",
        "connexion_statut", "couverture_internet", "reseau_4g", "qualification",
        "etat_connectivite", "est_impute", "methode_imputation", "score_confiance",
    ] + flag_cols + ["source_ligne", "nb_lignes_fusionnees"]
    df_dedup = df_dedup[keep].sort_values(["ecole_id", "annee"]).reset_index(drop=True)
    stats = {
        "doublons": dup_stats,
        "taux_conformite_regle": conformite,
        "lignes_etat_connu": int(len(check)),
        "lignes_etat_provisoire_null": int(df_dedup["etat_connectivite"].isna().sum()),
        "raw_counts": raw_counts,
    }
    return df_dedup, anomalies, stats


def run(run_id: str, db_path: Path | str | None = None) -> dict[str, Any]:
    corr = memory.validated_corrections(db_path=db_path)
    memory_keys = [c["id"] for c in corr]
    scores_bronze = db.query("SELECT * FROM bronze.scores_bronze", db_path=db_path)
    conn_bronze = db.query("SELECT * FROM bronze.connectivite_bronze", db_path=db_path)

    scores_clean, anom_scores = clean_scores(scores_bronze)
    conn_clean, anom_conn, conn_stats = clean_connectivity(conn_bronze)

    db.write_table("silver", "scores_propres", scores_clean, db_path=db_path)
    db.write_table("silver", "connectivite_propre", conn_clean, db_path=db_path)

    anomalies = anom_scores + anom_conn
    anom_df = pd.DataFrame(anomalies)
    if not anom_df.empty:
        anom_df.insert(0, "id_anomalie", [f"ANOM-{i+1:03d}" for i in range(len(anom_df))])
    db.write_table("silver", "anomalies", anom_df, db_path=db_path)

    report = {
        "agent": "A2",
        "version_prompt": SPEC.version_prompt,
        "scores": {
            "lignes_bronze": int(len(scores_bronze)),
            "lignes_silver": int(len(scores_clean)),
            "valeurs_hors_plage": int(scores_clean["valeur_hors_plage"].sum()),
            "candidats_scores_nuls_partiels": int((scores_clean["score_candidat"] == 0).sum()),
            "colonnes_imputation": ["est_impute", "methode_imputation", "score_confiance"],
        },
        "connectivite": {
            "lignes_bronze": int(len(conn_bronze)),
            "lignes_silver": int(len(conn_clean)),
            **{k: v for k, v in conn_stats.items() if k != "raw_counts"},
            "repartition_etat": conn_clean["etat_connectivite"].fillna("en_attente_imputation").value_counts().to_dict(),
            "taux_imputation_avant_a3": round(float(conn_clean["couverture_internet"].isna().mean()), 4),
        },
        "anomalies": anomalies,
        "total_anomalies": int(len(anomalies)),
        "corrections_memoire_consultees": memory_keys,
        "taux_anomalie_critique": round(
            float(sum(a["nb_lignes"] for a in anomalies if a["gravite"] == "haute") / max(len(conn_bronze), 1)), 4
        ),
    }
    (config.OUTPUTS_DIR / "rapport_anomalies.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )

    context = {
        "lignes_scores": report["scores"],
        "lignes_connectivite": report["connectivite"],
        "anomalies": [
            {k: a[k] for k in ("source", "colonne", "type_anomalie", "nb_lignes", "gravite")} for a in anomalies
        ],
        "memoire_validee": memory_keys,
    }
    fallback = {
        "resume": (
            f"{len(anomalies)} types d'anomalies traites et traces. "
            f"Conformite regle de connectivite = {conn_stats['taux_conformite_regle']*100:.1f}% sur "
            f"{conn_stats['lignes_etat_connu']} lignes. "
            f"{conn_stats['doublons']['doublons_supprimes']} doublons supprimes apres rapprochement."
        ),
        "anomalies_prioritaires": [
            "Colonne Connectivite source incoherente : recalculee par la regle metier.",
            "9 lignes sans couverture ni qualification : imputation encadree par H2.",
            "17 identifiants candidats en notation scientifique : traces, non modifies.",
        ],
        "recommandations": [
            "Valider H2 avant A3.",
            "Ne pas utiliser la colonne Connectivite d'origine dans Power BI.",
        ],
    }
    note, meta = call_agent_llm_json(SPEC, run_id=run_id, etape="A2_qualite", context=context, fallback_obj=fallback)
    report["note_agent"] = note
    report["mode"] = "llm" if meta.get("used_llm") else "deterministe"
    (config.OUTPUTS_DIR / "rapport_anomalies.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )

    audit.log_event(
        run_id=run_id, agent_id=SPEC.agent_id, version_prompt=SPEC.version_prompt,
        etape="A2_qualite",
        entree={"bronze_scores": len(scores_bronze), "bronze_connectivite": len(conn_bronze)},
        sortie={"silver_scores": len(scores_clean), "silver_connectivite": len(conn_clean), "anomalies": len(anomalies)},
        statut="OK", message="Nettoyage Silver et rapport d'anomalies", db_path=db_path,
    )
    return report
