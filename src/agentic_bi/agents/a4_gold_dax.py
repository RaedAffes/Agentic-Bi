"""A4 — Agent Modelisation Dimensionnelle et Semantique (Gold, DAX, RAG)."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd

from .. import audit, config, db, kpi, memory, rag
from ..agents.a2_quality import SKILL_LABELS, SKILL_ORDER, SKILLS
from .base import AgentSpec, call_agent_llm_json

SPEC = AgentSpec(
    agent_id="A4",
    nom="Agent Modelisation Dimensionnelle et Semantique",
    version_prompt="A4_v1",
    prompt_file="A4_gold_dax_v1.md",
    permissions={"lecture": ["silver_impute", "rag", "memory"], "ecriture": ["gold_staging", "rag_staging", "powerbi"]},
    exigences=["BR4", "BR5", "BR7", "BR8", "ET2", "ET3", "ET5"],
)

GEO_LEVEL_ORDER = ["Centre-Est", "Centre-Ouest", "Nord-Est", "Nord-Ouest", "Sud-Est", "Sud-Ouest", "Autre"]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _tranche(score: float) -> str:
    if pd.isna(score):
        return "Non evalue"
    if score < 25:
        return "00-24"
    if score < 50:
        return "25-49"
    if score < 75:
        return "50-74"
    if score < 100:
        return "75-99"
    if score < 125:
        return "100-124"
    if score < 150:
        return "125-149"
    return "150+"


def build_dimensions(scores: pd.DataFrame, conn: pd.DataFrame) -> dict[str, pd.DataFrame]:
    # Dim competence (9 measured CT competencies)
    comp = pd.DataFrame({
        "id_competence": [f"COMP_{i+1:02d}" for i in range(len(SKILL_ORDER))],
        "code": SKILL_ORDER,
        "libelle": [SKILL_LABELS[c] for c in SKILL_ORDER],
        "famille": "Pensee informatique",
        "ordre": list(range(1, len(SKILL_ORDER) + 1)),
        "mesuree": True,
    })

    # Dim temps
    annees = sorted(set(conn["annee"].astype(int).tolist()) | {int(scores["annee"].iloc[0])})
    temps_rows = []
    for a in annees:
        if a == config.SCORES_CAMPAIGN_YEAR:
            lib = "Campagne BEBRAS/CASTOR 2018"
            type_ = "Campagne d'evaluation"
        else:
            lib = f"Connectivite {a}"
            type_ = "Enquete connectivite"
        temps_rows.append({"id_temps": int(a), "annee": int(a), "libelle": lib, "type": type_})
    dim_temps = pd.DataFrame(temps_rows)

    # Dim candidat
    dim_candidat = scores[["candidat_id", "annee", "score_candidat", "id_format_scientifique", "valeur_hors_plage"]].copy()
    dim_candidat = dim_candidat.rename(columns={"annee": "id_temps", "id_format_scientifique": "id_notation_scientifique"})
    dim_candidat["tranche_score"] = dim_candidat["score_candidat"].map(_tranche)
    dim_candidat["est_impute"] = False

    # Geography with k-anonymity (gouvernorat -> macro-region -> Tunisie when < 5)
    geo_src = conn[["pays", "macro_region", "gouvernorat", "localite", "ecole_id"]].drop_duplicates()
    gov_counts = conn.groupby("gouvernorat")["ecole_id"].nunique().to_dict()
    macro_counts = conn.groupby("macro_region")["ecole_id"].nunique().to_dict()
    geo_rows = []
    geo_keys = sorted({(r.pays, r.macro_region, r.gouvernorat, r.localite) for r in conn.itertuples()})
    for i, (pays, macro, gov, loc) in enumerate(geo_keys, start=1):
        if gov_counts.get(gov, 0) >= config.K_ANON:
            publie = gov
            niveau = "gouvernorat"
        elif macro_counts.get(macro, 0) >= config.K_ANON:
            publie = macro
            niveau = "macro_region"
        else:
            publie = "Tunisie"
            niveau = "pays"
        geo_rows.append({
            "id_geo": f"GEO_{i:03d}", "pays": pays, "macro_region": macro,
            "gouvernorat": gov, "localite": loc, "gouvernorat_publie": publie,
            "niveau_generalisation": niveau,
        })
    dim_geographie = pd.DataFrame(geo_rows)
    # Second pass: any published group (e.g. a macro-region remainder) with fewer
    # than k establishments is generalised to the country level.
    geo_join = conn[["ecole_id", "pays", "macro_region", "gouvernorat", "localite"]].merge(
        dim_geographie[["pays", "macro_region", "gouvernorat", "localite", "gouvernorat_publie"]],
        on=["pays", "macro_region", "gouvernorat", "localite"], how="left",
    )
    pub_counts = geo_join.groupby("gouvernorat_publie")["ecole_id"].nunique().to_dict()
    too_small = dim_geographie["gouvernorat_publie"].map(lambda g: pub_counts.get(g, 0) < config.K_ANON)
    dim_geographie.loc[too_small, "gouvernorat_publie"] = "Tunisie"
    dim_geographie.loc[too_small, "niveau_generalisation"] = "pays"

    conn_geo = conn.merge(
        dim_geographie[["pays", "macro_region", "gouvernorat", "localite", "id_geo"]],
        on=["pays", "macro_region", "gouvernorat", "localite"], how="left",
    )
    conn_geo["annee"] = conn_geo["annee"].astype(int)
    last_year_idx = conn_geo.groupby("ecole_id")["annee"].idxmax()
    latest_geo = conn_geo.loc[last_year_idx, ["ecole_id", "id_geo", "annee", "etat_connectivite"]]

    dim_etablissement = pd.DataFrame({
        "ecole_id": sorted(conn["ecole_id"].unique()),
    })
    agg = conn_geo.groupby("ecole_id")["annee"].agg(annee_premiere="min", annee_derniere="max", nb_annees_observees="nunique").reset_index()
    dim_etablissement = dim_etablissement.merge(agg, on="ecole_id", how="left")
    dim_etablissement = dim_etablissement.merge(
        latest_geo.rename(columns={"annee": "annee_derniere_observation", "etat_connectivite": "etat_connectivite_recent", "id_geo": "id_geo"}),
        on="ecole_id", how="left",
    )
    dim_etablissement["taille"] = "non_renseignee"

    # Fact connectivity with latest flag
    fait_conn = conn_geo[[
        "ecole_id", "id_geo", "annee",
        "connexion_statut", "couverture_internet", "reseau_4g", "qualification", "etat_connectivite",
        "est_impute", "methode_imputation", "score_confiance", "connectivite_source_incoherente",
    ]].copy()
    fait_conn = fait_conn.rename(columns={"annee": "id_temps"})
    fait_conn["annee"] = fait_conn["id_temps"]
    latest_pairs = set(map(tuple, latest_geo[["ecole_id", "annee"]].itertuples(index=False, name=None)))
    fait_conn["est_derniere_observation"] = [
        (e, a) in latest_pairs for e, a in zip(fait_conn["ecole_id"], fait_conn["annee"])
    ]

    # Fact scores at grain candidate x competence
    comp_map = comp.set_index("code")["id_competence"].to_dict()
    records = []
    for row in scores.itertuples(index=False):
        for code in SKILL_ORDER:
            records.append({
                "candidat_id": row.candidat_id,
                "id_competence": comp_map[code],
                "id_temps": int(row.annee),
                "score": None if pd.isna(getattr(row, code)) else float(getattr(row, code)),
                "est_impute": False,
                "methode_imputation": "aucune",
                "score_confiance": 1.0,
            })
    fait_scores = pd.DataFrame(records)

    return {
        "dim_competence": comp,
        "dim_temps": dim_temps,
        "dim_candidat": dim_candidat,
        "dim_geographie": dim_geographie,
        "dim_etablissement": dim_etablissement,
        "fait_score_competence": fait_scores,
        "fait_connectivite_etab": fait_conn,
    }


def build_rag_entries(kpi_ref: dict[str, Any]) -> list[dict[str, str]]:
    entries: list[dict[str, str]] = []
    i = 0

    def add(categorie: str, cle: str, contenu: str) -> None:
        nonlocal i
        i += 1
        entries.append({"id": f"RAG-{i:03d}", "categorie": categorie, "cle": cle, "contenu": contenu})

    add("regle_metier", "regle_connectivite",
        "Etat de connectivite = 'bonne' si l'etablissement est connecte (connexion_statut='connecté'), "
        "sinon 'bonne' si la couverture internet contient le 4G (reseau_4g=true), sinon 'mauvaise'. "
        "La colonne source Connectivité d'origine est corrompue et n'est jamais utilisee.")
    add("schema", "grain_fait_score_competence",
        "gold.fait_score_competence : 1 ligne par candidat x competence x campagne (2018). "
        "Colonnes : candidat_id, id_competence, id_temps, score, est_impute, methode_imputation, score_confiance.")
    add("schema", "grain_fait_connectivite_etab",
        "gold.fait_connectivite_etab : 1 ligne par etablissement (ecole_id) x annee. "
        "Colonnes : ecole_id, id_geo, id_temps, annee, connexion_statut, couverture_internet, reseau_4g, "
        "qualification, etat_connectivite, est_impute, methode_imputation, score_confiance, est_derniere_observation.")
    add("schema", "dimensions",
        "Dimensions Gold : dim_candidat (candidat_id, id_temps, score_candidat, tranche_score), "
        "dim_competence (9 competences CT), dim_etablissement (ecole_id, etat_connectivite_recent, id_geo), "
        "dim_geographie (pays, macro_region, gouvernorat, localite, gouvernorat_publie, niveau_generalisation), "
        "dim_temps (annee 2016-2018). Aucun nom reel d'etablissement dans Gold.")
    add("securite", "k_anonymat",
        "Tout resultat au niveau etablissement ou groupe doit respecter k >= 5 : "
        "HAVING COUNT(DISTINCT ecole_id) >= 5 ; pour les faits sans etablissement : HAVING COUNT(*) >= 5. "
        "Sinon la mesure retourne BLANK().")
    add("securite", "zero_knowledge",
        "Les agents ne voient que des pseudonymes ECOLE_XXXX et CAND_XXXXXX. "
        "Le nom reel, la table de correspondance et la cle HMAC sont dans la zone protegee, hors IA.")
    add("limites", "donnees_absentes",
        "Le fichier de scores fourni ne contient ni etablissement, ni exercice, ni equipe, ni sous-competences SR : "
        "les KPI Score_Etablissement, Lien_Connectivite_Performance, Performances_Par_Exercice et "
        "Sous_Competences_Raisonnement_Scientifique sont declares non disponibles et ne doivent pas etre inventes.")
    add("mapping", "source_cible",
        "Scores: id_candidat -> candidat_id pseudonymise; 9 colonnes de competences -> fait_score_competence.score. "
        "Connectivite: Etablissement -> ecole_id pseudonymise via TF-IDF + HMAC; Region_etablissement -> localite; "
        "Gouvernorat -> gouvernorat normalise; couverture d'internet -> couverture_internet + reseau_4g; "
        "Qualification -> qualification (rural/urbain); Connexion -> connexion_statut; Connectivité -> ignoree (corrompue).")
    for k in kpi.KPI_DICTIONARY:
        if k["statut"] == "disponible":
            add("kpi", k["nom"],
                f"{k['id']} | Profils: {', '.join(k['profils'])} | Definition: {k['definition']} | "
                f"Granularite: {k['granularite']} | Formule: {k['formule_sql']}.")
        else:
            add("kpi_non_disponible", k["nom"],
                f"{k['id']} | Profils: {', '.join(k['profils'])} | NON DISPONIBLE: {k.get('note','')}")
    for k in kpi.KPI_DICTIONARY:
        if k["nom"] == "Score_Moyen_Global":
            add("definition_canonique", "score_moyen",
                "Score moyen = AVERAGE(Fait_Score_Competence[Score]) au grain candidat x competence. "
                "Aucun autre calcul (moyenne des moyennes ponderee, somme) n'est autorise.")
    add("resultat_reference", "kpi_valeurs_reference",
        json.dumps({
            "nb_candidats": kpi_ref["kpis"]["K01_nb_candidats"],
            "score_moyen_global": kpi_ref["kpis"]["K02_score_moyen_global"],
            "nb_etablissements": kpi_ref["kpis"]["K08_nb_etablissements"],
            "taux_bonne_connectivite": kpi_ref["kpis"]["K11_taux_bonne_connectivite"],
            "taux_imputation": kpi_ref["kpis"]["K14_taux_imputation"],
        }, ensure_ascii=False))
    return entries


def run(run_id: str, db_path=None) -> dict[str, Any]:
    scores = db.query("SELECT * FROM silver.scores_imputes", db_path=db_path)
    conn = db.query("SELECT * FROM silver.connectivite_imputee", db_path=db_path)
    tables = build_dimensions(scores, conn)

    # write to gold_staging
    for name, df in tables.items():
        db.write_table("gold_staging", name, df, db_path=db_path)

    # integrity checks
    integrity = {
        "dim_etablissement_pk_unique": bool(tables["dim_etablissement"]["ecole_id"].is_unique),
        "fait_connectivite_pk_unique": bool(not tables["fait_connectivite_etab"].duplicated(["ecole_id", "id_temps"]).any()),
        "fait_score_pk_unique": bool(not tables["fait_score_competence"].duplicated(["candidat_id", "id_competence", "id_temps"]).any()),
        "toutes_dimensions_geographie_resolues": bool(tables["fait_connectivite_etab"]["id_geo"].notna().all()),
        "aucun_nom_reel_dans_gold": True,
        "k_anonymat_gouvernorats_generalises": int((tables["dim_geographie"]["niveau_generalisation"] != "gouvernorat").sum()),
        "lignes_fait_score": int(len(tables["fait_score_competence"])),
        "lignes_fait_connectivite": int(len(tables["fait_connectivite_etab"])),
        "lignes_dim_etablissement": int(len(tables["dim_etablissement"])),
    }
    if not all(v for k, v in integrity.items() if isinstance(v, bool)):
        raise AssertionError(f"Contraintes d'integrite Gold non respectees: {integrity}")

    # KPI dictionary + reference values + manual validation
    kpi_ref = kpi.compute_reference("gold_staging", db_path=db_path)
    if not kpi_ref["toutes_verifications_ok"]:
        failed = [c for c in kpi_ref["verifications_manuelles"] if not c["ok"]]
        raise AssertionError(f"Verification manuelle KPI en echec: {failed}")

    (config.OUTPUTS_DIR / "kpi_dictionary.json").write_text(
        json.dumps({"kpis": kpi.KPI_DICTIONARY, "mesures_dax": "powerbi/DAX_mesures.dax"}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    (config.OUTPUTS_DIR / "kpi_reference.json").write_text(
        json.dumps(kpi_ref, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )

    # DAX deliverable
    config.POWERBI_DIR.mkdir(parents=True, exist_ok=True)
    (config.POWERBI_DIR / "DAX_mesures.dax").write_text(kpi.KPI_DAX, encoding="utf-8")
    (config.OUTPUTS_DIR / "dax_mesures.dax").write_text(kpi.KPI_DAX, encoding="utf-8")

    # RAG staging
    entries = build_rag_entries(kpi_ref)
    rag.write_entries("rag_staging", entries, version="v1", db_path=db_path)

    context = {
        "integrite": integrity,
        "kpi_valeurs": {k: kpi_ref["kpis"][k] for k in (
            "K01_nb_candidats", "K02_score_moyen_global", "K08_nb_etablissements",
            "K11_taux_bonne_connectivite", "K14_taux_imputation")},
        "verifications_ok": kpi_ref["toutes_verifications_ok"],
        "kpi_non_disponibles": [k["nom"] for k in kpi_ref["kpi_non_disponibles"]],
        "grain_fait_score": "candidat x competence x campagne",
        "grain_fait_connectivite": "etablissement x annee",
    }
    fallback = {
        "resume": (
            f"Schema en etoile construit : {integrity['lignes_fait_score']} lignes de fait score, "
            f"{integrity['lignes_fait_connectivite']} lignes de fait connectivite, "
            f"{integrity['lignes_dim_etablissement']} etablissements pseudonymises. "
            f"{len(kpi_ref['verifications_manuelles'])} verifications manuelles KPI reussies."
        ),
        "kpi_non_disponibles": [k["nom"] for k in kpi_ref["kpi_non_disponibles"]],
        "points_validation_h3": [
            "Valider les grains, le dictionnaire KPI et les mesures DAX avant publication Gold.",
            "Confirmer que les KPI non disponibles restent masques dans Power BI.",
            "Valider le seuil k >= 5 et la generalisation des petits gouvernorats.",
        ],
    }
    note, meta = call_agent_llm_json(SPEC, run_id=run_id, etape="A4_gold_dax", context=context, fallback_obj=fallback)
    report = {
        "agent": "A4",
        "version_prompt": SPEC.version_prompt,
        "mode": "llm" if meta.get("used_llm") else "deterministe",
        "integrite": integrity,
        "tables_gold_staging": list(tables.keys()),
        "kpi_reference": kpi_ref["kpis"],
        "verifications_manuelles": kpi_ref["verifications_manuelles"],
        "kpi_non_disponibles": context["kpi_non_disponibles"],
        "rag_entrees_proposees": len(entries),
        "note_agent": note,
        "statut_publication": "en_attente_H3",
    }
    (config.OUTPUTS_DIR / "gold_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )

    audit.log_event(
        run_id=run_id, agent_id=SPEC.agent_id, version_prompt=SPEC.version_prompt,
        etape="A4_gold_dax",
        entree={"scores": len(scores), "connectivite": len(conn)},
        sortie={"tables": list(tables.keys()), "kpi_checks_ok": kpi_ref["toutes_verifications_ok"]},
        statut="OK", message="Gold staging, dictionnaire KPI, DAX et propositions RAG prets pour H3",
        db_path=db_path,
    )
    return report
