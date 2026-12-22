"""NL-to-SQL benchmark: 12 questions across the 4 decision-maker profiles.

Each question is answered by A5 (guarded SQL) and compared with a hand-written
reference SQL query executed independently. Verdict = correct / partiel / faux.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd

from . import audit, config, db
from .agents import a5_analyst

QUESTIONS: list[dict[str, str]] = [
    {"id": "Q01", "profil": "National", "intent": "nb_candidats",
     "question": "Combien de candidats ont été évalués ?",
     "reference_sql": "SELECT COUNT(*) AS nb_candidats FROM (SELECT DISTINCT candidat_id FROM gold.dim_candidat) t"},
    {"id": "Q02", "profil": "National", "intent": "score_moyen_global",
     "question": "Quel est le score moyen global des candidats ?",
     "reference_sql": "SELECT ROUND(SUM(f.score) / COUNT(f.score), 4) AS score_moyen_global FROM gold.fait_score_competence f"},
    {"id": "Q03", "profil": "National", "intent": "distribution_tranches",
     "question": "Quelle est la répartition des candidats par tranche de score ?",
     "reference_sql": (
         "SELECT tranche_score, COUNT(*) AS nb_candidats FROM ("
         "SELECT candidat_id, tranche_score FROM gold.dim_candidat) t "
         "GROUP BY tranche_score HAVING COUNT(*) >= 5 ORDER BY tranche_score"
     )},
    {"id": "Q04", "profil": "Expert pedagogique", "intent": "top_competences",
     "question": "Quelles sont les trois compétences les mieux maîtrisées ?",
     "reference_sql": (
         "SELECT libelle, score_moyen FROM ("
         "SELECT c.libelle AS libelle, ROUND(AVG(f.score), 4) AS score_moyen, COUNT(*) AS n "
         "FROM gold.fait_score_competence f JOIN gold.dim_competence c ON c.id_competence = f.id_competence "
         "GROUP BY c.libelle) t WHERE n >= 5 ORDER BY score_moyen DESC, libelle ASC LIMIT 3"
     )},
    {"id": "Q05", "profil": "Expert pedagogique", "intent": "bottom_competences",
     "question": "Quelles sont les trois compétences les moins maîtrisées ?",
     "reference_sql": (
         "SELECT libelle, score_moyen FROM ("
         "SELECT c.libelle AS libelle, ROUND(AVG(f.score), 4) AS score_moyen, COUNT(*) AS n "
         "FROM gold.fait_score_competence f JOIN gold.dim_competence c ON c.id_competence = f.id_competence "
         "GROUP BY c.libelle) t WHERE n >= 5 ORDER BY score_moyen ASC, libelle ASC LIMIT 3"
     )},
    {"id": "Q06", "profil": "Expert pedagogique", "intent": "score_et_taux_nul_par_competence",
     "question": "Quel est le score moyen et le taux de score nul pour chaque compétence ?",
     "reference_sql": (
         "SELECT c.libelle AS libelle, ROUND(AVG(f.score), 4) AS score_moyen, "
         "ROUND(1.0 * SUM(CASE WHEN f.score = 0 THEN 1 ELSE 0 END) / COUNT(f.score), 4) AS taux_score_nul "
         "FROM gold.fait_score_competence f JOIN gold.dim_competence c ON c.id_competence = f.id_competence "
         "GROUP BY c.libelle HAVING COUNT(*) >= 5 ORDER BY c.libelle"
     )},
    {"id": "Q07", "profil": "Expert pedagogique", "intent": "nb_zero_decomposition",
     "question": "Combien de candidats ont obtenu un score de zéro en Decomposition ?",
     "reference_sql": (
         "SELECT COUNT(*) AS nb_candidats_zero FROM ("
         "SELECT DISTINCT f.candidat_id FROM gold.fait_score_competence f "
         "JOIN gold.dim_competence c ON c.id_competence = f.id_competence "
         "WHERE c.code = 'decomposition' AND f.score = 0) t"
     )},
    {"id": "Q08", "profil": "Transformation numerique", "intent": "etabs_par_etat",
     "question": "Combien d'établissements par état de connectivité à la dernière observation ?",
     "reference_sql": (
         "SELECT etat_connectivite, COUNT(*) AS nb_etablissements FROM ("
         "SELECT DISTINCT ecole_id, etat_connectivite FROM gold.fait_connectivite_etab WHERE est_derniere_observation = TRUE) t "
         "GROUP BY etat_connectivite HAVING COUNT(*) >= 5 ORDER BY etat_connectivite"
     )},
    {"id": "Q09", "profil": "Transformation numerique", "intent": "taux_par_macro_region",
     "question": "Quel est le taux de bonne connectivité par macro-région à la dernière observation ?",
     "reference_sql": (
         "SELECT g.macro_region AS macro_region, COUNT(DISTINCT f.ecole_id) AS nb_etablissements, "
         "ROUND(AVG(CASE WHEN f.etat_connectivite = 'bonne' THEN 1.0 ELSE 0.0 END), 4) AS taux_bonne_connectivite "
         "FROM gold.fait_connectivite_etab f JOIN gold.dim_geographie g ON g.id_geo = f.id_geo "
         "WHERE f.est_derniere_observation = TRUE AND g.macro_region IS NOT NULL "
         "GROUP BY g.macro_region HAVING COUNT(DISTINCT f.ecole_id) >= 5 ORDER BY g.macro_region"
     )},
    {"id": "Q10", "profil": "Transformation numerique", "intent": "top_gouvernorats",
     "question": "Quels sont les cinq gouvernorats publiés avec le taux de bonne connectivité le plus élevé à la dernière observation ?",
     "reference_sql": (
         "SELECT gouvernorat_publie, nb_etablissements, taux_bonne_connectivite FROM ("
         "SELECT g.gouvernorat_publie AS gouvernorat_publie, COUNT(DISTINCT f.ecole_id) AS nb_etablissements, "
         "ROUND(AVG(CASE WHEN f.etat_connectivite = 'bonne' THEN 1.0 ELSE 0.0 END), 4) AS taux_bonne_connectivite "
         "FROM gold.fait_connectivite_etab f JOIN gold.dim_geographie g ON g.id_geo = f.id_geo "
         "WHERE f.est_derniere_observation = TRUE GROUP BY g.gouvernorat_publie"
         ") t WHERE nb_etablissements >= 5 ORDER BY taux_bonne_connectivite DESC, gouvernorat_publie ASC LIMIT 5"
     )},
    {"id": "Q11", "profil": "Transformation numerique", "intent": "connectes_non_connectes",
     "question": "Combien d'établissements sont connectés et non connectés à la dernière observation ?",
     "reference_sql": (
         "SELECT connexion_statut, COUNT(*) AS nb_etablissements FROM ("
         "SELECT DISTINCT ecole_id, connexion_statut FROM gold.fait_connectivite_etab WHERE est_derniere_observation = TRUE) t "
         "GROUP BY connexion_statut HAVING COUNT(*) >= 5 ORDER BY connexion_statut"
     )},
    {"id": "Q12", "profil": "Directeur d'etablissement", "intent": "etabs_meme_profil",
     "question": "Combien d'établissements partagent le même état de connectivité que ECOLE_0001 à la dernière observation ?",
     "reference_sql": (
         "WITH cible AS (SELECT etat_connectivite AS etat FROM gold.fait_connectivite_etab "
         "WHERE ecole_id = 'ECOLE_0001' AND est_derniere_observation = TRUE), "
         "pairs AS (SELECT etat_connectivite AS etat, COUNT(DISTINCT ecole_id) AS nb FROM gold.fait_connectivite_etab "
         "WHERE est_derniere_observation = TRUE GROUP BY etat_connectivite) "
         "SELECT p.etat AS etat_connectivite, p.nb AS nb_etablissements FROM pairs p JOIN cible c ON p.etat = c.etat "
         "WHERE p.nb >= 5"
     )},
]


def _normalize_df(df: pd.DataFrame) -> pd.DataFrame:
    if df is None:
        return pd.DataFrame()
    out = df.copy()
    out.columns = [str(c).strip().lower() for c in out.columns]
    for col in out.columns:
        if pd.api.types.is_numeric_dtype(out[col]):
            out[col] = out[col].astype(float).round(4)
        else:
            out[col] = out[col].astype(str).str.strip().str.lower()
    if len(out.columns):
        out = out.sort_values(by=list(out.columns), kind="mergesort").reset_index(drop=True)
    return out


def compare_results(pred: pd.DataFrame | None, ref: pd.DataFrame) -> tuple[str, str]:
    if pred is None:
        return "faux", "Aucun resultat produit"
    p = _normalize_df(pred)
    r = _normalize_df(ref)
    if list(p.columns) != list(r.columns):
        return "faux", f"Colonnes differentes: {list(p.columns)} vs {list(r.columns)}"
    if p.shape == r.shape:
        equal = True
        for col in p.columns:
            if pd.api.types.is_numeric_dtype(p[col]) and pd.api.types.is_numeric_dtype(r[col]):
                if not np.allclose(p[col].to_numpy(dtype=float), r[col].to_numpy(dtype=float), atol=0.01, rtol=0.0, equal_nan=True):
                    equal = False
                    break
            elif p[col].tolist() != r[col].tolist():
                equal = False
                break
        if equal:
            return "correct", "Resultat identique a la requete de reference"
        return "partiel", "Meme structure mais valeurs differentes"
    # partial if most rows match
    if p.columns.equals(r.columns) and len(p) > 0 and len(r) > 0:
        common = 0
        for _, row in p.iterrows():
            if any(all(str(row[c]) == str(rr[c]) for c in p.columns) for _, rr in r.iterrows()):
                common += 1
        if common > 0:
            return "partiel", f"{common} ligne(s) commune(s) sur {len(p)} vs {len(r)}"
    return "faux", f"Formes differentes: {p.shape} vs {r.shape}"


def run_benchmark(run_id: str, db_path=None, use_llm: bool = True) -> dict[str, Any]:
    results = []
    for q in QUESTIONS:
        a5 = a5_analyst.ask(q["question"], q["profil"], run_id, db_path=db_path, use_llm=use_llm)
        if a5.get("refus"):
            results.append({
                **q, "sql_genere": None, "verdict": "faux", "detail": "Question refusee a tort",
                "resultat": None, "garde_fou": None, "used_llm": False,
            })
            audit.log_event(
                run_id=run_id, agent_id="A6", version_prompt="A6_v1", etape="benchmark",
                entree={"question_id": q["id"]}, sortie={"verdict": "faux"}, statut="ECHEC",
                message="Question de reference refusee par A5", db_path=db_path,
            )
            continue
        pred = None
        if a5.get("resultat") is not None:
            pred = pd.DataFrame(a5["resultat"])
        try:
            ref = db.query(q["reference_sql"], db_path=db_path)
        except Exception as exc:
            results.append({**q, "sql_genere": a5.get("sql"), "verdict": "faux", "detail": f"Erreur reference: {exc}",
                            "resultat": None, "garde_fou": a5.get("garde_fou"), "used_llm": a5.get("used_llm", False)})
            continue
        verdict, detail = compare_results(pred, ref)
        if a5.get("erreur"):
            verdict, detail = "faux", f"Erreur execution: {a5['erreur']}"
        results.append({
            "id": q["id"], "profil": q["profil"], "question": q["question"],
            "sql_genere": a5.get("sql"), "sql_reference": q["reference_sql"],
            "resultat_genere": None if pred is None else pred.to_dict(orient="records"),
            "resultat_reference": ref.to_dict(orient="records"),
            "verdict": verdict, "detail": detail, "garde_fou": a5.get("garde_fou"),
            "used_llm": a5.get("used_llm", False),
        })
        audit.log_event(
            run_id=run_id, agent_id="A6", version_prompt="A6_v1", etape="benchmark",
            entree={"question_id": q["id"], "sql_genere": a5.get("sql")},
            sortie={"verdict": verdict, "detail": detail}, statut="OK",
            message=f"Evaluation {q['id']} ({q['profil']}): {verdict}", db_path=db_path,
        )

    counts = {"correct": 0, "partiel": 0, "faux": 0}
    for r in results:
        counts[r["verdict"]] += 1
    total = len(results)
    report = {
        "run_id": run_id,
        "date": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "nb_questions": total,
        "repartition_verdicts": counts,
        "taux_correct": round(counts["correct"] / total, 4) if total else 0.0,
        "taux_correct_ou_partiel": round((counts["correct"] + counts["partiel"]) / total, 4) if total else 0.0,
        "objectif_90pct_correct": (counts["correct"] / total) >= 0.90 if total else False,
        "profils_couverts": sorted({r["profil"] for r in results}),
        "resultats": results,
    }
    (config.OUTPUTS_DIR / "benchmark.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )
    return report
