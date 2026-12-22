# Activité 5 — Orchestration, gouvernance et traçabilité

## 1. Architecture d'orchestration implémentée

`src/agentic_bi/orchestrator.py` implémente un graphe LangGraph déterministe :

```
sas → A1_ingestion → H1 → A2_qualite → H2 → A3_imputation → A4_gold_dax
    → H3 → A5_analyste → export_powerbi → A7_powerbi → A6_auditeur → HM
```

- État persistant : `meta.runs`, `meta.steps`, `meta.gates`, `meta.injections`, `meta.lots`.
- Chaque étape terminée est ignorée à la reprise (checkpoint).
- A6 non conforme ⇒ échec du pipeline (la porte HM n'est pas ouverte).
- `export_powerbi` produit `outputs/powerbi_export/*.csv` + `_model.json`.
- A7 produit `outputs/powerbi_project/Agentic_BI/Agentic_BI.pbip` ; A6 vérifie sa présence et sa structure.
- La publication dans Power BI Service et l'activation de la RLS restent des actions humaines.

## 2. Exécution de bout en bout (BR7)

Commande : `python -m agentic_bi run --auto-approve --run-id run_principal`.

Résultat : 13 étapes terminées, 4 portes approuvées (H1, H2, H3, HM), audit A6
conforme après génération PBIP, benchmark 12/12, 0 fuite. Le rejeu complet (BR7) est exécuté par
`python -m agentic_bi replay` dans un lakehouse neuf (`outputs/replay/lakehouse.duckdb`) :

- les 10 corrections validées de la mémoire d'erreurs sont recopiées puis réutilisées ;
- les KPI finaux sont **identiques** au run principal (comparaison JSON canonique) ;
- le rapport est dans `outputs/replay_report.json`.

## 3. Reprise après panne (ET4)

### Panne d'étape (A2)

1. `run --run-id demo_panne --auto-approve --inject-failure A2_qualite` → étapes
   `sas`, `A1_ingestion`, `H1` terminées, `A2_qualite` en `ECHEC`.
2. `resume --run-id demo_panne --auto-approve` → `A2_qualite` et la suite s'exécutent ;
   `sas`, `A1_ingestion`, `H1` sont marquées « ignoré (checkpoint) ». Le contenu de
   `bronze.scores_bronze` et le nombre d'événements d'audit A1 sont inchangés
   (vérifié par `tests/test_pipeline.py::test_resume_after_injected_failure_does_not_restart`).

### Panne au milieu d'un lot (A3)

`A3` écrit `silver.scores_imputes` par lots idempotents de 2 000 lignes
(`meta.lots`). Avec `--inject-failure A3_mid` :

1. le lot 0 (2 000 lignes) est validé puis la panne est injectée ;
2. `resume` saute le lot 0 et écrit les lots 1, 2, 3 (2 000 + 2 000 + 902) ;
3. total : 6 902 lignes, 6 902 candidats distincts, aucun doublon.

La suppression/réécriture par lot (`DELETE` puis `INSERT`) rend chaque lot
idempotent. En Databricks, remplacer par `MERGE INTO ... ON candidat_id`.

## 4. Portes de validation humaine (ET5)

| Porte | Actions bloquées sans validation |
|---|---|
| H1 | Passage à Silver sans validation du schéma et des comptages Bronze |
| H2 | Toute imputation massive dans Silver (A3) |
| H3 | Publication finale Gold, DAX et base RAG (A5/Power BI ne voient rien avant) |
| HM | Promotion d'un correctif dans la mémoire d'erreurs |
| H4 | Ré-identification exceptionnelle (hors pipeline, admin habilité) |

Actions **jamais** exécutées sans humain : écriture finale Gold/DAX/RAG,
imputation massive, promotion mémoire, ré-identification, changement de clé HMAC,
suppression de données, publication Power BI.

## 5. Journal de traçabilité (ET3)

- Table `audit.journal` (DuckDB) + `outputs/audit_log.jsonl` : append-only.
- Champs : `seq`, `run_id`, `timestamp`, `agent_id`, `version_prompt`, `etape`,
  `hash_entree`, `hash_sortie`, `statut`, `validateur_humain`, `message`,
  `prev_hash`, `hash`.
- Chaînage : `hash = SHA256(prev_hash + JSON_canonique(événement))`.
  `python -m agentic_bi verify-audit` recalcule toute la chaîne et détecte toute
  altération (testé : tous les événements du run principal valides ; 47 au dernier contrôle).
- Journal des échanges LLM : `outputs/agent_exchanges.jsonl` (prompt système,
  contexte pseudonymisé, réponse, provider, modèle, hash, `used_llm`). En mode
  hors-ligne, la réponse est la politique déterministe et `used_llm = false`.
- Chaque agent a un prompt versionné (`prompts/A1_ingestion_v1.md` … `A7_powerbi_v1.md`).

## 6. Évaluation continue (ET6)

A6 (indépendant) exécute et journalise 14 vérifications :

1. chaîne d'audit valide ;
2. scan anti-fuite : 0 occurrence de nom réel ;
3. règle BR3 100 % conforme sur Silver imputé ;
4. réconciliation BR1 sans perte ;
5. traçabilité d'imputation BR8 complète ;
6. KPI vérifiés manuellement (7 checks SQL vs calcul indépendant) ;
7. benchmark NL-to-SQL ≥ 10 questions et ≥ 90 % corrects (12/12) ;
8. tests de fuite et de contournement (4 formulations + 8 SQL) ;
9. frontière Zero-Knowledge : aucune colonne nominative dans le lakehouse ;
10. moindre privilège déclaré par agent, y compris A7 ;
11. structure et pages du projet Power BI généré par A7 ;
12. portes humaines tracées ;
13. base RAG peuplée (32 entrées, aucune donnée élève) ;
14. propositions mémoire en attente, non auto-promues.

## 7. Mémoire d'erreurs validée par l'humain

| ID | Erreur | Correctif vérifié | Validée |
|---|---|---|---|
| MEM-001 | Identifiants en notation scientifique (17) | Texte + drapeau + pseudonymisation | H1 |
| MEM-002 | Pays `Tunis` / `Tunise` | Normaliser `Tunisie` | H1 |
| MEM-003 | Gouvernorats accentués / typos | Table de normalisation | H1 |
| MEM-004 | Colonne `Connectivité` source incohérente | Recalcul BR3, colonne ignorée | H1 |
| MEM-005 | Qualification `rurale` | Normaliser `rural` | H1 |
| MEM-006 | Scores négatifs (3) | NULL + drapeau hors plage | H1 |
| MEM-007 | Doublons après rapprochement | Déduplication (ecole_id, annee) par mode | H1 |
| MEM-008 | Ambiguïté colonne `Qualification` | Règle 4G appliquée à la couverture | H1 |
| MEM-009 | Périmètre de données incomplet | KPI non disponibles déclarés | HM |
| MEM-010 | Tentatives de contournement SQL | Garde-fou AST + refus standard | HM |

Au replay, A2 et A3 consultent les corrections validées (`corrections_memoire_consultees`).

## 8. Limites et risques connus

| Limite / risque | Conséquence | Mitigation |
|---|---|---|
| Erreurs LLM (types, encodage, SQL) | Pipeline faux ou fuite | Calculs déterministes hors LLM ; AST sqlglot ; tests ; mémoire validée |
| Ambiguïté « score moyen » | Divergences entre agents/Power BI | Définition canonique unique dans RAG + DAX certifié |
| Volume × 100 | Saturation mémoire scikit-learn, latence LLM | PySpark MLlib, clustering liquide Delta, échantillonnage stratifié, parallélisation (voir 08_questions_synthese.md) |
| Hallucination NL-to-SQL | Interprétation erronée ou fuite | Garde-fou AST pré-exécution + 12 questions de référence + refus |
| Quasi-identifiants | Ré-identification | k ≥ 5, généralisation géographique, RLS, pas de taille publiée |
| Fichier de scores incomplet | KPI Directeur/Exercice/SR indisponibles | Déclaration explicite, aucune invention ; SAS prêt si fichier complet |
