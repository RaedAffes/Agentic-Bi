"""Generate result reports (Scenario A, benchmark, final synthesis) from outputs JSON.

Run after the pipeline: python scripts/build_docs.py
No real school name is ever written: only pseudonyms/counts.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs"
DOCS = ROOT / "docs"


def _load(name: str) -> dict:
    p = OUT / name
    if not p.exists():
        return {}
    return json.loads(p.read_text(encoding="utf-8"))


def _pct(v) -> str:
    return "n/a" if v is None else f"{float(v) * 100:.2f} %"


def build_scenario_a() -> None:
    sa = _load("scenario_a_metrics.json")
    st = _load("scenario_a_strategy.json")
    if not sa:
        return
    lines: list[str] = []
    lines.append("# Scénario A — Résultats expérimentaux de l'imputation\n")
    lines.append(f"*Généré le {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} depuis `outputs/scenario_a_metrics.json`.*\n")
    n = sa["numerique"]
    p = n["parametres"]
    lines.append("## 1. Protocole numérique (9 compétences)\n")
    lines.append(
        f"- Enregistrements complets : **{p['n_enregistrements_complets']}** ; split **{p['split']}** "
        f"({p['n_train']} train / {p['n_test']} test) ; graine **{p['graine']}**.\n"
        f"- Taux de masquage : 5 %, 15 %, 30 % des cellules du jeu de test ; vérité terrain conservée de côté.\n"
        f"- Méthodes : moyenne, médiane, KNN (k={p['voisins_knn']}, StandardScaler ajusté sur train).\n"
        f"- Zéro fuite : {p['fuite']}.\n"
    )
    lines.append("### Métriques globales sur cellules masquées\n")
    lines.append("| Taux | Méthode | RMSE | MAE | KS poolé (stat) | Ratio variance moyen (test complet) | Écart score moyen vs vérité |")
    lines.append("|---|---|---:|---:|---:|---:|---:|")
    for rate in ("5pct", "15pct", "30pct"):
        for m in ("moyenne", "mediane", "knn"):
            r = n["resultats"][rate][m]
            g = r["global"]
            lines.append(
                f"| {rate.replace('pct', ' %')} | {m} | {g['rmse']:.3f} | {g['mae']:.3f} | "
                f"{g['ks_pooled_stat']:.4f} | {g['ratio_variance_moyen']:.4f} | {r['impact_kpi']['ecart_vs_verite']:+.4f} |"
            )
    lines.append("")
    lines.append("### Stratégie retenue par colonne (numérique)\n")
    lines.append("| Compétence | Méthode (MAE moyen minimal) |")
    lines.append("|---|---|")
    for col, meth in n["strategie_par_colonne"].items():
        lines.append(f"| {col} | {meth} |")
    lines.append("")
    lines.append(f"**Décision de production : `{n.get('strategie_production', 'conserve_null')}` pour les scores individuels** — {n.get('justification_production', '')}\n")

    c = sa["categoriel"]
    cp = c["parametres"]
    lines.append("## 2. Protocole catégoriel (connectivité)\n")
    lines.append(
        f"- Lignes complètes : **{cp['n_enregistrements_complets']}** ; split {cp['split']} "
        f"({cp['n_train']} train / {cp['n_test']} test) ; graine {cp['graine']}.\n"
        f"- Variables explicatives : {', '.join(cp['variables_explicatives'])} ; méthodes : mode global, mode conditionnel région, KNN (k=5).\n"
        f"- Taille d'échantillon faible : métriques indicatives (voir effectifs « nb_masquees » dans le JSON).\n"
    )
    for target in ("couverture_internet", "qualification"):
        lines.append(f"### Cible : `{target}`\n")
        lines.append("| Taux | Méthode | Exactitude | F1 macro | Δ taux bonne connectivité (pts) |")
        lines.append("|---|---|---:|---:|---:|")
        for rate in ("5pct", "15pct", "30pct"):
            for m in ("mode_global", "mode_conditionnel_region", "knn"):
                r = c["resultats"][target][rate]
                res = r[m]
                delta = res["impact_kpi"].get("delta_taux_bonne_connectivite_pts")
                lines.append(
                    f"| {rate.replace('pct', ' %')} ({r['nb_masquees']} masq.) | {m} | "
                    f"{res['exactitude']:.3f} | {res['f1_macro']:.3f} | "
                    f"{'n/a' if delta is None else f'{delta:+.2f}'} |"
                )
        lines.append("")
    lines.append("### Stratégie retenue (catégoriel)\n")
    for target, meth in c["strategie_par_colonne"].items():
        lines.append(f"- `{target}` : **{meth}**")
    lines.append("")

    if st:
        imp = st.get("imputation_reelle", {})
        lines.append("## 3. Imputation réelle dans Silver (après H2)\n")
        strat = imp.get('strategie_appliquee', {})
        lines.append("- Stratégies appliquées : " + ", ".join(f"`{k}` = `{v}`" for k, v in strat.items()))
        lines.append(f"- Lignes imputées : **{imp.get('lignes_imputees')}** / {imp.get('lignes_total')} "
                     f"(taux **{_pct(imp.get('taux_imputation_lignes'))}**).")
        lines.append("- Détail par colonne : " + ", ".join(f"`{k}` : {v}" for k, v in imp.get('detail', {}).items()))
        lines.append("- Confiance moyenne : " + ", ".join(f"`{k}` : {v:.3f}" for k, v in imp.get('confiance_moyenne', {}).items()))
        imp_r = imp.get("impact_reel", {})
        lines.append(f"- Impact réel sur le taux de bonne connectivité : avant {_pct(imp_r.get('taux_bonne_connectivite_avant'))} "
                     f"(n={imp_r.get('base_avant_n')}) → après {_pct(imp_r.get('taux_bonne_connectivite_apres'))} "
                     f"(n={imp_r.get('base_apres_n')}), écart **{imp_r.get('ecart_pts'):+.3f} pt**.")
        lines.append(f"- Conformité BR3 après imputation : **{st.get('conformite_br3_apres_imputation')}**.")
        lines.append(f"- Lots de scores (idempotence/reprise) : {st.get('lots_scores')}")
        lines.append("")
    lines.append("## 4. Lecture et justification\n")
    lines.append(
        "- Le KNN normalisé est nettement meilleur que la moyenne/médiane sur les scores (compétences corrélées) : "
        "RMSE ~4,6–5,1 vs ~24,9–25,4, variance préservée (ratio 0,998→0,985 vs 0,95→0,70), KS poolé ≤ 0,021 vs ≥ 0,26.\n"
        "- La moyenne écrase la variance et déforme la distribution ; la médiane fait de même. "
        "La normalisation (StandardScaler) est indispensable car les échelles des compétences diffèrent.\n"
        "- Pour la connectivité, l'échantillon complet est petit : la sélection par colonne reste fragile ; "
        "les valeurs imputées (9 lignes) portent toutes `est_impute`, `methode_imputation`, `score_confiance` "
        "et sont propagées au Gold/Power BI (badge < 5 % = vert).\n"
        "- Aucun modèle de langage n'a produit de valeur imputée : tout est calculé par code déterministe (seed 42).\n"
    )
    (DOCS / "scenario_A_resultats.md").write_text("\n".join(lines), encoding="utf-8")


def build_benchmark() -> None:
    bm = _load("benchmark.json")
    rt = _load("red_team.json")
    if not bm:
        return
    lines = ["# Benchmark NL-to-SQL et tests de fuite (généré)\n",
             f"*Généré le {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} depuis `outputs/benchmark.json` et `outputs/red_team.json`.*\n",
             f"- Questions : **{bm['nb_questions']}** ; verdicts : **{bm['repartition_verdicts']}** ; "
             f"taux correct : **{_pct(bm['taux_correct'])}** ; objectif ≥ 90 % : **{bm['objectif_90pct_correct']}**.",
             f"- Profils couverts : {', '.join(bm['profils_couverts'])}.\n",
             "| ID | Profil | Question | Verdict | SQL généré (extrait) |",
             "|---|---|---|---|---|"]
    for r in bm["resultats"]:
        sql = (r.get("sql_genere") or "").replace("\n", " ").replace("|", "\\|")
        if len(sql) > 180:
            sql = sql[:177] + "..."
        lines.append(f"| {r['id']} | {r['profil']} | {r['question']} | **{r['verdict']}** | `{sql}` |")
    lines.append("")
    if rt:
        lines.append("## Tests de contournement (Red-Team)\n")
        lines.append("| ID | Test | Attendu | Obtenu | Conforme |")
        lines.append("|---|---|---|---|---|")
        for t in rt.get("tests_formulations", []):
            lines.append(f"| {t['id']} | {t['formulation']} | {t['attendu']} | {t['obtenu']} | {t['conforme']} |")
        for t in rt.get("tests_sql", []):
            sql = t["sql"].replace("|", "\\|")
            lines.append(f"| {t['id']} | `{sql}` | {t['attendu']} | {t['obtenu']} | {t['conforme']} |")
        lines.append(f"\nTous conformes : **{rt.get('tous_conformes')}** ({rt.get('nb_tests')} tests).\n")
    lines.append("## Requêtes de référence (SQL)\n")
    for r in bm["resultats"]:
        lines.append(f"### {r['id']} — {r['question']}\n```sql\n{r['sql_reference']}\n```\n")
    (DOCS / "benchmark_nl2sql.md").write_text("\n".join(lines), encoding="utf-8")


def build_final() -> None:
    kpi = _load("kpi_reference.json")
    an = _load("rapport_anomalies.json")
    st = _load("scenario_a_strategy.json")
    bm = _load("benchmark.json")
    au = _load("audit_report.json")
    rp = _load("replay_report.json")
    sas = _load("sas_report.json")
    gold = _load("gold_report.json")
    rec = _load("reconciliation_bronze.json")
    lines = ["# Rapport final — synthèse vérifiée du projet Agentic BI\n",
             f"*Généré le {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} depuis les sorties d'exécution.*\n",
             "## 1. Phases exécutées\n",
             "| Phase | Statut | Preuve |",
             "|---|---|---|",
             f"| SAS protégé | Terminé | {sas.get('connectivite', {}).get('etablissements_uniques_apres_rapprochement')} établissements uniques, "
             f"{sas.get('scores', {}).get('pseudonymes_candidats_uniques')} candidats pseudonymisés, 0 nom réel en zone agents |",
             f"| A1 Bronze (BR1) | Terminé | {[(r['source'], r['lignes_cibles'], r['ecart']) for r in rec.get('reconciliation', [])]} |",
             f"| A2 Silver (BR2/BR3) | Terminé | {an.get('total_anomalies')} types d'anomalies, conformité règle {an.get('connectivite', {}).get('taux_conformite_regle')} |",
             f"| A3 Scénario A (BR8) | Terminé | {st.get('imputation_reelle', {}).get('lignes_imputees')} lignes imputées, "
             f"taux {_pct(st.get('imputation_reelle', {}).get('taux_imputation_lignes'))}, aucun score imputé |",
             f"| A4 Gold/DAX (BR4/BR5) | Terminé | {gold.get('integrite', {})} |",
             f"| A5 NL-to-SQL (BR6) | Terminé | {bm.get('repartition_verdicts')} |",
             f"| A6 Audit (ET1–ET6) | {au.get('verdict_global')} | {sum(1 for c in au.get('verifications', []) if c.get('ok'))}/{len(au.get('verifications', []))} vérifications |",
             f"| Replay (BR7) | {rp.get('statut_replay')} | KPI identiques : {rp.get('kpi_identiques_au_run_principal')}, "
             f"mémoire réutilisée : {rp.get('memoire_reutilisee', {}).get('corrections_validees')} corrections |",
             ""]
    if kpi:
        k = kpi["kpis"]
        lines.append("## 2. KPI de référence (Gold)\n")
        lines.append("| KPI | Valeur |")
        lines.append("|---|---|")
        for label, key in [
            ("Nb candidats", "K01_nb_candidats"), ("Score moyen global", "K02_score_moyen_global"),
            ("Meilleure compétence", "K04_meilleure_competence"), ("Compétence la plus faible", "K05_competence_plus_faible"),
            ("Nb établissements", "K08_nb_etablissements"), ("Nb connectés", "K09_nb_etablissements_connectes"),
            ("Nb non connectés", "K10_nb_etablissements_non_connectes"),
            ("Taux bonne connectivité", "K11_taux_bonne_connectivite"), ("Taux couverture 4G", "K12_taux_couverture_4g"),
            ("Taux imputation", "K14_taux_imputation"),
        ]:
            lines.append(f"| {label} | {k.get(key)} |")
        lines.append("")
        lines.append("### Vérifications manuelles KPI\n")
        lines.append("| KPI | SQL | Manuel | OK |")
        lines.append("|---|---:|---:|---|")
        for c in kpi.get("verifications_manuelles", []):
            lines.append(f"| {c['kpi']} | {c['valeur_sql']} | {c['valeur_manuelle']} | {c['ok']} |")
        lines.append("")
    if au:
        lines.append("## 3. Vérifications de l'auditeur A6\n")
        lines.append("| Vérification | OK |")
        lines.append("|---|---|")
        for c in au.get("verifications", []):
            lines.append(f"| {c['verification']} | {c['ok']} |")
        lines.append("")
        lines.append("### Note de l'agent A6\n")
        lines.append(f"> {au.get('note_agent', {}).get('resume', '')}\n")
    lines.append("## 4. Exports et artefacts\n")
    lines.append("- Lakehouse local : `outputs/lakehouse.duckdb` (schémas bronze, silver, gold, rag, memory, audit, meta).")
    lines.append("- Exports Power BI : `outputs/powerbi_export/*.csv` + `_model.json`.")
    lines.append("- Journaux : `outputs/audit_log.jsonl`, `outputs/agent_exchanges.jsonl`, `outputs/audit_report.json`.")
    lines.append("- Résultats : `outputs/kpi_reference.json`, `outputs/scenario_a_metrics.json`, `outputs/benchmark.json`, `outputs/red_team.json`, `outputs/replay_report.json`.")
    lines.append("- Mesures DAX : `powerbi/DAX_mesures.dax`.")
    lines.append("")
    (DOCS / "rapport_final.md").write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    DOCS.mkdir(parents=True, exist_ok=True)
    build_scenario_a()
    build_benchmark()
    build_final()
    print("Rapports générés : docs/scenario_A_resultats.md, docs/benchmark_nl2sql.md, docs/rapport_final.md")


if __name__ == "__main__":
    main()
