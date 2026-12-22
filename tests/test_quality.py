"""A2 quality rules: connectivity rule, normalisation, deduplication."""
from __future__ import annotations

import pandas as pd

from agentic_bi.agents import a2_quality as q


def test_connectivity_business_rule():
    # connecte -> bonne, whatever the coverage
    assert q.connectivite_rule("connecté", False) == "bonne"
    assert q.connectivite_rule("connecté", True) == "bonne"
    assert q.connectivite_rule("connecté", None) == "bonne"
    # non connecte + 4G -> bonne
    assert q.connectivite_rule("non connecté", True) == "bonne"
    # non connecte + other network -> mauvaise
    assert q.connectivite_rule("non connecté", False) == "mauvaise"
    # coverage unknown and not connected -> provisional NULL (to be imputed)
    assert q.connectivite_rule("non connecté", None) is None


def test_normalisation_helpers():
    assert q.normalize_couverture("4G") == ("4G", False)
    assert q.normalize_couverture("2G/EDG/zone blanche") == ("2G/EDGE/zone blanche", True)
    assert q.normalize_couverture("3g / 4g") == ("3G/4G", False)
    assert q.normalize_couverture("") == (None, False)
    assert q.normalize_qualification("rurale") == ("rural", True)
    assert q.normalize_qualification("Urbaine") == ("urbain", True)
    assert q.normalize_connexion("") == ("non connecté", True, False)
    assert q.normalize_connexion("Connecté") == ("connecté", False, True)
    assert q.normalize_connexion("non connecté") == ("non connecté", False, False)


def test_golden_scores_handling():
    bronze = pd.DataFrame({
        "candidat_id": ["CAND_000001", "CAND_000002"],
        "id_format_scientifique": ["False", "True"],
        "Reformulating problem": ["10,5", "-3"],
        "Recursive": ["20", "5"],
        "Abstraction and modeling": ["30", "5"],
        "Decomposition": ["40", "5"],
        "Evaluating": ["50", "5"],
        "hypothesis generation": ["60", "5"],
        "heuristic reasoning": ["70", "5"],
        "Data management-processing": ["80", "5"],
        "Data management-Representation": ["90", "5"],
        "source_ligne": ["2", "3"],
        "ecole_id": [None, None],
    })
    clean, anomalies = q.clean_scores(bronze)
    row = clean.set_index("candidat_id").loc["CAND_000001"]
    assert row["reformulating_problem"] == 10.5  # comma decimal accepted
    assert abs(row["score_candidat"] - (450.5 / 9)) < 1e-9
    bad = clean.set_index("candidat_id").loc["CAND_000002"]
    assert pd.isna(bad["reformulating_problem"])  # negative -> NULL, never imputed
    assert bool(bad["valeur_hors_plage"]) is True
    assert bool(bad["est_impute"]) is False
    types = {a["type_anomalie"] for a in anomalies}
    assert "valeurs_hors_plage" in types
    assert "identifiant_notation_scientifique" in types


def test_deduplication_and_conflict_trace():
    df = pd.DataFrame([
        {"ecole_id": "ECOLE_0001", "annee": 2017, "pays": "Tunisie", "valeur": "a", "flag": False, "source_ligne": 2},
        {"ecole_id": "ECOLE_0001", "annee": 2017, "pays": "Tunisie", "valeur": "b", "flag": True, "source_ligne": 3},
        {"ecole_id": "ECOLE_0002", "annee": 2016, "pays": "Tunisie", "valeur": "a", "flag": False, "source_ligne": 4},
    ])
    out, stats = q.resolve_duplicates(df, ["ecole_id", "annee"], ["pays", "valeur"], ["flag"])
    assert stats["doublons_supprimes"] == 1
    assert stats["groupes_en_conflit"] == 1
    assert len(out) == 2
    assert out.loc[out["ecole_id"] == "ECOLE_0001", "flag"].iloc[0] == True
