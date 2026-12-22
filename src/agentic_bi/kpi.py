"""KPI dictionary (BR5), reference computation and manual verification."""
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from . import db
from .agents.a2_quality import SKILLS

K_ANON = 5

KPI_DICTIONARY: list[dict[str, Any]] = [
    {"id": "K01", "nom": "Nb_Candidats_Evalues", "profils": ["National"],
     "definition": "Nombre de candidats distincts ayant participe a la campagne.",
     "granularite": "Campagne", "formule_sql": "COUNT(DISTINCT candidat_id) sur gold.dim_candidat",
     "statut": "disponible"},
    {"id": "K02", "nom": "Score_Moyen_Global", "profils": ["National", "Expert"],
     "definition": "Moyenne de tous les scores de competence observes (grain candidat x competence). Definition canonique unique.",
     "granularite": "Campagne / competence", "formule_sql": "AVG(score) sur gold.fait_score_competence",
     "statut": "disponible"},
    {"id": "K03", "nom": "Score_Moyen_Par_Competence", "profils": ["National", "Expert"],
     "definition": "Score moyen par competence de pensee informatique.",
     "granularite": "Competence", "formule_sql": "AVG(score) GROUP BY id_competence",
     "statut": "disponible"},
    {"id": "K04", "nom": "Meilleure_Competence", "profils": ["Expert"],
     "definition": "Competence avec le score moyen le plus eleve.",
     "granularite": "Competence", "formule_sql": "ARGMAX(AVG(score)) par competence",
     "statut": "disponible"},
    {"id": "K05", "nom": "Competence_Plus_Faible", "profils": ["Expert"],
     "definition": "Competence avec le score moyen le plus faible.",
     "granularite": "Competence", "formule_sql": "ARGMIN(AVG(score)) par competence",
     "statut": "disponible"},
    {"id": "K06", "nom": "Taux_Score_Nul_Par_Competence", "profils": ["Expert"],
     "definition": "Part des observations dont le score est exactement 0 pour une competence.",
     "granularite": "Competence", "formule_sql": "SUM(CASE WHEN score=0 THEN 1 ELSE 0 END)/COUNT(score)",
     "statut": "disponible"},
    {"id": "K07", "nom": "Distribution_Scores_Candidats", "profils": ["National"],
     "definition": "Repartition des candidats par tranche de score moyen individuel.",
     "granularite": "Tranche de score", "formule_sql": "CASE buckets sur dim_candidat.score_candidat",
     "statut": "disponible"},
    {"id": "K08", "nom": "Nb_Etablissements", "profils": ["National", "Numerique", "Directeur"],
     "definition": "Nombre d'etablissements distincts (pseudonymes ECOLE_XXXX).",
     "granularite": "Etablissement", "formule_sql": "COUNT(DISTINCT ecole_id) sur gold.dim_etablissement",
     "statut": "disponible"},
    {"id": "K09", "nom": "Nb_Etablissements_Connectes", "profils": ["Numerique"],
     "definition": "Etablissements dont le drapeau de connexion vaut 'connecté' a la derniere observation.",
     "granularite": "Etablissement (derniere annee)", "formule_sql": "COUNT(DISTINCT ecole_id) WHERE est_derniere_observation AND connexion_statut='connecté'",
     "statut": "disponible"},
    {"id": "K10", "nom": "Nb_Etablissements_Non_Connectes", "profils": ["Numerique"],
     "definition": "Etablissements non connectes a la derniere observation.",
     "granularite": "Etablissement (derniere annee)", "formule_sql": "COUNT(DISTINCT ecole_id) WHERE est_derniere_observation AND connexion_statut='non connecté'",
     "statut": "disponible"},
    {"id": "K11", "nom": "Taux_Bonne_Connectivite", "profils": ["Numerique", "National"],
     "definition": "Part des etablissements dont l'etat de connectivite (regle BR3) est 'bonne' a la derniere observation.",
     "granularite": "Etablissement (derniere annee)", "formule_sql": "AVG(CASE WHEN etat_connectivite='bonne' THEN 1 ELSE 0 END) WHERE est_derniere_observation",
     "statut": "disponible"},
    {"id": "K12", "nom": "Taux_Couverture_4G", "profils": ["Numerique"],
     "definition": "Part des etablissements dont la couverture internet contient le 4G a la derniere observation.",
     "granularite": "Etablissement (derniere annee)", "formule_sql": "AVG(CASE WHEN reseau_4g THEN 1 ELSE 0 END) WHERE est_derniere_observation",
     "statut": "disponible"},
    {"id": "K13", "nom": "Taux_Bonne_Connectivite_Par_Region", "profils": ["Numerique", "National", "Directeur"],
     "definition": "Taux de bonne connectivite par macro-region et gouvernorat publie (k >= 5).",
     "granularite": "Region / gouvernorat publie", "formule_sql": "GROUP BY macro_region, gouvernorat_publie HAVING COUNT(DISTINCT ecole_id)>=5",
     "statut": "disponible"},
    {"id": "K14", "nom": "Taux_Imputation", "profils": ["Transverse"],
     "definition": "Part des lignes du fait connectivite dont au moins une valeur a ete imputee.",
     "granularite": "Ligne de fait", "formule_sql": "AVG(CASE WHEN est_impute THEN 1 ELSE 0 END) sur gold.fait_connectivite_etab",
     "statut": "disponible"},
    {"id": "K15", "nom": "Profil_Connectivite_Etablissement", "profils": ["Directeur"],
     "definition": "Etat de connectivite le plus recent de l'etablissement de l'utilisateur (RLS).",
     "granularite": "Etablissement", "formule_sql": "WHERE ecole_id = @ecole_id AND est_derniere_observation",
     "statut": "disponible"},
    {"id": "K16", "nom": "Nb_Etablissements_Meme_Profil", "profils": ["Directeur"],
     "definition": "Nombre d'etablissements partageant le meme etat de connectivite, affiche seulement si k >= 5.",
     "granularite": "Profil de connectivite", "formule_sql": "COUNT(DISTINCT ecole_id) GROUP BY etat_connectivite HAVING COUNT(DISTINCT ecole_id)>=5",
     "statut": "disponible"},
    {"id": "K17", "nom": "Taux_Bonne_Connectivite_Par_Annee", "profils": ["National", "Numerique"],
     "definition": "Evolution du taux de bonne connectivite entre 2016 et 2017 (connectivite disponible sur deux annees).",
     "granularite": "Annee", "formule_sql": "GROUP BY annee HAVING COUNT(DISTINCT ecole_id)>=5",
     "statut": "disponible"},
    {"id": "K18", "nom": "Score_Etablissement", "profils": ["Directeur"],
     "definition": "Score moyen de l'etablissement et ecart vs etablissements similaires.",
     "granularite": "Etablissement", "statut": "non_disponible",
     "note": "Le fichier de scores fourni ne contient aucune colonne etablissement : jointure impossible sans donnee inventee."},
    {"id": "K19", "nom": "Lien_Connectivite_Performance", "profils": ["Numerique"],
     "definition": "Comparaison des performances des eleves selon l'etat de connectivite de leur etablissement.",
     "granularite": "Etablissement", "statut": "non_disponible",
     "note": "Meme cause : absence de cle etablissement dans le fichier de scores."},
    {"id": "K20", "nom": "Performances_Par_Exercice", "profils": ["Expert"],
     "definition": "Scores moyens par exercice (Task) BEBRAS.",
     "granularite": "Exercice", "statut": "non_disponible",
     "note": "Aucune colonne exercice/tache dans le fichier de scores fourni."},
    {"id": "K21", "nom": "Sous_Competences_Raisonnement_Scientifique", "profils": ["Expert"],
     "definition": "Scores par sous-competence de raisonnement scientifique.",
     "granularite": "Sous-competence", "statut": "non_disponible",
     "note": "Les libelles SR figurent dans l'entete source mais aucune colonne numerique SR n'est fournie."},
    {"id": "K22", "nom": "Evolution_Scores_Inter_Campagnes", "profils": ["National"],
     "definition": "Evolution du score moyen et du nombre de candidats entre campagnes.",
     "granularite": "Campagne", "statut": "non_disponible",
     "note": "Une seule campagne de scores est fournie (2018)."},
]

KPI_DAX = r"""// =====================================================================
// Agentic BI - Mesures DAX certifiees (BR5)
// Modele en etoile Gold - Aucune mesure ne doit etre recalculee ailleurs.
// Regle de securite : k >= 5 etablissements, sinon BLANK().
// =====================================================================

// ---------- Profil 1 : Responsable national ----------
Nb_Candidats = DISTINCTCOUNT ( Dim_Candidat[Candidat_Id] )

Nb_Observations_Scores = COUNTROWS ( Fait_Score_Competence )

Score_Moyen_Global =
AVERAGE ( Fait_Score_Competence[Score] )

Distribution_Scores_Candidats =
VAR Tranches =
    ADDCOLUMNS (
        VALUES ( Dim_Candidat[Tranche_Score] ),
        "@Nb", CALCULATE ( DISTINCTCOUNT ( Dim_Candidat[Candidat_Id] ) )
    )
RETURN
    CONCATENATEX ( FILTER ( Tranches, [@Nb] >= 5 ), [Tranche_Score] & " : " & [@Nb], " | " )

// ---------- Profil 3 : Expert pedagogique ----------
Nb_Competences = DISTINCTCOUNT ( Dim_Competence[Code] )

Score_Moyen_Competence =
AVERAGE ( Fait_Score_Competence[Score] )

Taux_Score_Nul_Par_Competence =
DIVIDE (
    CALCULATE ( COUNTROWS ( Fait_Score_Competence ), Fait_Score_Competence[Score] = 0 ),
    COUNTROWS ( Fait_Score_Competence )
)

Meilleure_Competence =
VAR T =
    ADDCOLUMNS (
        VALUES ( Dim_Competence[Libelle] ),
        "@Score", CALCULATE ( AVERAGE ( Fait_Score_Competence[Score] ) )
    )
VAR MaxScore = MAXX ( T, [@Score] )
RETURN
    CONCATENATEX ( FILTER ( T, [@Score] = MaxScore ), [Libelle], ", " )

Competence_Plus_Faible =
VAR T =
    ADDCOLUMNS (
        VALUES ( Dim_Competence[Libelle] ),
        "@Score", CALCULATE ( AVERAGE ( Fait_Score_Competence[Score] ) )
    )
VAR MinScore = MINX ( T, [@Score] )
RETURN
    CONCATENATEX ( FILTER ( T, [@Score] = MinScore ), [Libelle], ", " )

// ---------- Profil 4 : Responsable transformation numerique ----------
Nb_Etablissements = DISTINCTCOUNT ( Dim_Etablissement[Ecole_Id] )

Nb_Etablissements_Securise =
IF ( [Nb_Etablissements] < 5, BLANK (), [Nb_Etablissements] )

Nb_Etablissements_Connectes =
CALCULATE (
    DISTINCTCOUNT ( Fait_Connectivite_Etab[Ecole_Id] ),
    Fait_Connectivite_Etab[Est_Derniere_Observation] = TRUE (),
    Fait_Connectivite_Etab[Connexion_Statut] = "connecté"
)

Nb_Etablissements_Non_Connectes =
CALCULATE (
    DISTINCTCOUNT ( Fait_Connectivite_Etab[Ecole_Id] ),
    Fait_Connectivite_Etab[Est_Derniere_Observation] = TRUE (),
    Fait_Connectivite_Etab[Connexion_Statut] = "non connecté"
)

Taux_Bonne_Connectivite =
VAR Base =
    CALCULATETABLE (
        Fait_Connectivite_Etab,
        Fait_Connectivite_Etab[Est_Derniere_Observation] = TRUE ()
    )
VAR NbEtabs = DISTINCTCOUNT ( Base[Ecole_Id] )
RETURN
    IF (
        NbEtabs < 5,
        BLANK (),
        DIVIDE (
            CALCULATE ( COUNTROWS ( Base ), Base[Etat_Connectivite] = "bonne" ),
            COUNTROWS ( Base )
        )
    )

Taux_Couverture_4G =
VAR Base =
    CALCULATETABLE (
        Fait_Connectivite_Etab,
        Fait_Connectivite_Etab[Est_Derniere_Observation] = TRUE ()
    )
VAR NbEtabs = DISTINCTCOUNT ( Base[Ecole_Id] )
RETURN
    IF (
        NbEtabs < 5,
        BLANK (),
        DIVIDE (
            CALCULATE ( COUNTROWS ( Base ), Base[Reseau_4G] = TRUE () ),
            COUNTROWS ( Base )
        )
    )

// Badge de fiabilite d'imputation propage au filtre actif (BR8)
Taux_Imputation =
DIVIDE (
    CALCULATE ( COUNTROWS ( Fait_Connectivite_Etab ), Fait_Connectivite_Etab[Est_Impute] = TRUE () ),
    COUNTROWS ( Fait_Connectivite_Etab )
)

Badge_Fiabilite_Imputation =
SWITCH (
    TRUE (),
    [Taux_Imputation] < 0.05, "Vert - moins de 5 % impute",
    [Taux_Imputation] <= 0.15, "Orange - 5 a 15 % impute",
    "Alerte - plus de 15 % impute"
)

// ---------- Profil 2 : Directeur d'etablissement (RLS) ----------
Profil_Connectivite_Etablissement =
CONCATENATEX (
    FILTER (
        Fait_Connectivite_Etab,
        Fait_Connectivite_Etab[Est_Derniere_Observation] = TRUE ()
    ),
    Fait_Connectivite_Etab[Etat_Connectivite],
    ", "
)

Nb_Etablissements_Meme_Profil =
VAR Profil = SELECTEDVALUE ( Dim_Etablissement[Etat_Connectivite_Recent] )
VAR Nb =
    CALCULATE (
        DISTINCTCOUNT ( Fait_Connectivite_Etab[Ecole_Id] ),
        Fait_Connectivite_Etab[Est_Derniere_Observation] = TRUE (),
        Fait_Connectivite_Etab[Etat_Connectivite] = Profil
    )
RETURN
    IF ( Nb < 5, BLANK (), Nb )
"""


def _round(v: Any, nd: int = 4) -> Any:
    if v is None:
        return None
    if isinstance(v, (int, np.integer)):
        return int(v)
    if isinstance(v, (float, np.floating)):
        if np.isnan(v) or np.isinf(v):
            return None
        return round(float(v), nd)
    return v


def compute_reference(schema: str = "gold_staging", db_path=None) -> dict[str, Any]:
    """Compute every available KPI and run independent manual checks."""
    q = lambda sql, params=None: db.query(sql, params, db_path=db_path)
    s = lambda sql, params=None: db.scalar(sql, params, db_path=db_path)

    nb_candidats = int(s(f"SELECT COUNT(DISTINCT candidat_id) FROM {schema}.dim_candidat"))
    nb_obs = int(s(f"SELECT COUNT(*) FROM {schema}.fait_score_competence"))
    nb_scores = int(s(f"SELECT COUNT(score) FROM {schema}.fait_score_competence"))
    score_moyen = float(s(f"SELECT AVG(score) FROM {schema}.fait_score_competence"))

    par_comp = q(f"""
        SELECT c.code, c.libelle, AVG(f.score) AS score_moyen,
               COUNT(f.score) AS n_observations,
               SUM(CASE WHEN f.score = 0 THEN 1 ELSE 0 END) AS n_zero,
               ROUND(SUM(CASE WHEN f.score = 0 THEN 1 ELSE 0 END) * 1.0 / NULLIF(COUNT(f.score), 0), 4) AS taux_zero
        FROM {schema}.fait_score_competence f
        JOIN {schema}.dim_competence c ON c.id_competence = f.id_competence
        GROUP BY c.code, c.libelle
        ORDER BY score_moyen DESC
    """)
    meilleure = par_comp.iloc[0]["libelle"] if len(par_comp) else None
    plus_faible = par_comp.iloc[-1]["libelle"] if len(par_comp) else None

    cand = q(f"SELECT candidat_id, score_candidat, tranche_score FROM {schema}.dim_candidat")
    dist = cand["tranche_score"].value_counts().sort_index().to_dict()

    nb_etabs = int(s(f"SELECT COUNT(DISTINCT ecole_id) FROM {schema}.dim_etablissement"))
    latest = q(f"SELECT * FROM {schema}.fait_connectivite_etab WHERE est_derniere_observation = TRUE")
    nb_etabs_latest = int(latest["ecole_id"].nunique())
    nb_connectes = int(latest.loc[latest["connexion_statut"] == "connecté", "ecole_id"].nunique())
    nb_non_connectes = int(latest.loc[latest["connexion_statut"] == "non connecté", "ecole_id"].nunique())
    taux_bonne = float((latest["etat_connectivite"] == "bonne").mean()) if len(latest) else None
    taux_4g = float(latest["reseau_4g"].fillna(False).astype(bool).mean()) if len(latest) else None
    taux_imputation = float(s(f"SELECT AVG(CASE WHEN est_impute THEN 1.0 ELSE 0.0 END) FROM {schema}.fait_connectivite_etab")) or 0.0

    par_region = q(f"""
        SELECT g.macro_region, g.gouvernorat_publie,
               COUNT(DISTINCT f.ecole_id) AS nb_etablissements,
               ROUND(AVG(CASE WHEN f.etat_connectivite = 'bonne' THEN 1.0 ELSE 0.0 END), 4) AS taux_bonne_connectivite
        FROM {schema}.fait_connectivite_etab f
        JOIN {schema}.dim_geographie g ON g.id_geo = f.id_geo
        WHERE f.est_derniere_observation = TRUE
        GROUP BY g.macro_region, g.gouvernorat_publie
        HAVING COUNT(DISTINCT f.ecole_id) >= {K_ANON}
        ORDER BY g.macro_region, g.gouvernorat_publie
    """)
    par_annee = q(f"""
        SELECT annee, COUNT(DISTINCT ecole_id) AS nb_etablissements,
               ROUND(AVG(CASE WHEN etat_connectivite = 'bonne' THEN 1.0 ELSE 0.0 END), 4) AS taux_bonne_connectivite
        FROM {schema}.fait_connectivite_etab
        GROUP BY annee
        HAVING COUNT(DISTINCT ecole_id) >= {K_ANON}
        ORDER BY annee
    """)
    par_profil = q(f"""
        SELECT etat_connectivite, COUNT(DISTINCT ecole_id) AS nb_etablissements
        FROM {schema}.fait_connectivite_etab
        WHERE est_derniere_observation = TRUE
        GROUP BY etat_connectivite
        HAVING COUNT(DISTINCT ecole_id) >= {K_ANON}
        ORDER BY etat_connectivite
    """)

    kpis = {
        "K01_nb_candidats": nb_candidats,
        "K02_score_moyen_global": _round(score_moyen),
        "K03_score_moyen_par_competence": [
            {"code": r.code, "libelle": r.libelle, "score_moyen": _round(r.score_moyen), "n_observations": int(r.n_observations)}
            for r in par_comp.itertuples()
        ],
        "K04_meilleure_competence": meilleure,
        "K05_competence_plus_faible": plus_faible,
        "K06_taux_score_nul_par_competence": [
            {"code": r.code, "libelle": r.libelle, "taux_zero": _round(r.taux_zero)} for r in par_comp.itertuples()
        ],
        "K07_distribution_scores": {str(k): int(v) for k, v in dist.items()},
        "K08_nb_etablissements": nb_etabs,
        "K08bis_nb_etablissements_derniere_observation": nb_etabs_latest,
        "K09_nb_etablissements_connectes": nb_connectes,
        "K10_nb_etablissements_non_connectes": nb_non_connectes,
        "K11_taux_bonne_connectivite": _round(taux_bonne),
        "K12_taux_couverture_4g": _round(taux_4g),
        "K13_taux_bonne_connectivite_par_region": par_region.to_dict(orient="records"),
        "K14_taux_imputation": _round(taux_imputation),
        "K16_nb_etablissements_meme_profil": par_profil.to_dict(orient="records"),
        "K17_taux_bonne_connectivite_par_annee": par_annee.to_dict(orient="records"),
        "observations_scores": {"nb_observations": nb_obs, "nb_scores_non_nuls": nb_scores},
    }

    # ---------- Independent manual checks (BR5) ----------
    checks: list[dict[str, Any]] = []
    # Check 1: candidate count from raw silver
    raw_full = q("SELECT * FROM silver.scores_imputes")
    raw_scores = raw_full[["candidat_id", "score_candidat"] + SKILLS].copy()
    checks.append({
        "kpi": "K01_nb_candidats", "valeur_sql": nb_candidats,
        "valeur_manuelle": int(raw_scores["candidat_id"].nunique()),
        "ok": nb_candidats == int(raw_scores["candidat_id"].nunique()),
        "methode": "Comptage direct des lignes distinctes du fichier Silver",
    })
    # Check 2: global mean from raw matrix, numpy independent
    vals = raw_scores[SKILLS].to_numpy(dtype=float)
    mean_manual = float(np.nanmean(vals))
    checks.append({
        "kpi": "K02_score_moyen_global", "valeur_sql": _round(score_moyen),
        "valeur_manuelle": _round(mean_manual),
        "ok": abs(score_moyen - mean_manual) < 1e-6,
        "methode": "Moyenne numpy de la matrice 6902 x 9 (valeurs NULL ignorees)",
    })
    # Check 3: worked example on two candidates (hand-style arithmetic)
    two = raw_scores.sort_values("candidat_id").head(2)
    if len(two) == 2:
        two_scores = two[SKILLS].to_numpy(dtype=float)
        manual_two = float(np.nanmean(two_scores))
        sql_two = float(s(
            f"SELECT AVG(f.score) FROM {schema}.fait_score_competence f "
            f"JOIN {schema}.dim_candidat c ON c.candidat_id=f.candidat_id "
            f"WHERE c.candidat_id IN (?, ?)", two["candidat_id"].tolist()
        ))
        checks.append({
            "kpi": "K02_score_moyen_global (cas calcule a la main, 2 candidats)",
            "valeur_sql": _round(sql_two), "valeur_manuelle": _round(manual_two),
            "ok": abs(sql_two - manual_two) < 1e-6,
            "methode": "Somme des 18 scores / 18, compare a la requete DAX/SQL equivalente",
            "detail": {"candidats": two["candidat_id"].tolist(), "somme": _round(np.nansum(two_scores), 2), "n": int(np.isfinite(two_scores).sum())},
        })
    # Check 4: establishment count
    checks.append({
        "kpi": "K08_nb_etablissements", "valeur_sql": nb_etabs,
        "valeur_manuelle": int(raw_scores.shape[0] * 0 + q("SELECT DISTINCT ecole_id FROM silver.connectivite_imputee")["ecole_id"].nunique()),
        "ok": nb_etabs == int(q("SELECT DISTINCT ecole_id FROM silver.connectivite_imputee")["ecole_id"].nunique()),
        "methode": "Comptage des pseudonymes distincts dans Silver connectivite imputee",
    })
    # Check 5: good connectivity rate on latest observation
    raw_conn = q("SELECT * FROM silver.connectivite_imputee")
    latest_idx = raw_conn.sort_values("annee").groupby("ecole_id")["annee"].idxmax()
    raw_latest = raw_conn.loc[latest_idx]
    manual_taux = float((raw_latest["etat_connectivite"] == "bonne").mean())
    checks.append({
        "kpi": "K11_taux_bonne_connectivite", "valeur_sql": _round(taux_bonne),
        "valeur_manuelle": _round(manual_taux),
        "ok": abs(taux_bonne - manual_taux) < 1e-9,
        "methode": "Derniere observation par etablissement, part etat='bonne'",
    })
    # Check 6: imputation rate
    manual_imput = float(raw_conn["est_impute"].mean())
    checks.append({
        "kpi": "K14_taux_imputation", "valeur_sql": _round(taux_imputation),
        "valeur_manuelle": _round(manual_imput),
        "ok": abs(taux_imputation - manual_imput) < 1e-9,
        "methode": "Part des lignes avec est_impute=1 dans Silver connectivite imputee",
    })
    # Check 7: distribution sums to candidate count
    checks.append({
        "kpi": "K07_distribution_scores", "valeur_sql": sum(dist.values()),
        "valeur_manuelle": nb_candidats,
        "ok": sum(dist.values()) == nb_candidats,
        "methode": "Somme des effectifs des tranches = nombre de candidats",
    })

    return {
        "kpis": kpis,
        "verifications_manuelles": checks,
        "toutes_verifications_ok": all(c["ok"] for c in checks),
        "kpi_non_disponibles": [k for k in KPI_DICTIONARY if k["statut"] == "non_disponible"],
    }
