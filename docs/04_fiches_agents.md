# Livrable 4 — Fiches techniques des agents (Annexe A)

Chaque fiche suit le modèle de l'Annexe A. Les instructions complètes sont dans
`prompts/A1_ingestion_v1.md` … `prompts/A7_powerbi_v1.md` (versionnées `_v1`).
L'agent fonctionne en mode déterministe si aucune clé LLM n'est fournie ; le LLM
ne produit jamais de valeur de données : uniquement des notes d'analyse ou un
SQL candidat systématiquement contrôlé par le garde-fou AST.

---

## A1 — Agent Ingestion et Schéma (couche Bronze)

| Rubrique | Contenu |
|---|---|
| **Nom et mission** | Ingérer les sources pseudonymisées dans Delta Bronze en détectant schéma et encodage, et produire la réconciliation. |
| **Exigences couvertes** | BR1, BR7, ET2, ET3, ET4 |
| **Entrées** | CSV pseudonymisés du SAS (`data/staging/`), manifeste de campagne, mémoire d'erreurs |
| **Sorties** | Tables Delta `bronze.scores_bronze`, `bronze.connectivite_bronze`, rapport `bronze.reconciliation` |
| **Outils** | PySpark, Spark SQL, Delta Lake, Auto Loader (Databricks) |
| **Permissions** | Lecture : staging pseudonymisé, mémoire. Écriture : `bronze` uniquement. |
| **Garde-fous** | Aucun accès zone protégée/coffre/secret. Aucune modification des valeurs. Quarantaine en cas de fichier corrompu ou colonne manquante. |
| **Validation humaine** | H1 : validation du schéma détecté et des comptages avant Silver. |
| **Mesure de réussite** | Écart source/cible = 0 (196 → 196, 6 902 → 6 902), encodage UTF-8, 100 % des colonnes attendues. |
| **Mode d'échec et reprise** | Fichier en quarantaine, événement journalisé, reprise au checkpoint sans recharger les fichiers validés. |

---

## A2 — Agent Qualité et Normalisation (couche Silver, hors imputation)

| Rubrique | Contenu |
|---|---|
| **Nom et mission** | Nettoyer Bronze, appliquer la règle de connectivité et tracer les anomalies. |
| **Exigences couvertes** | BR2, BR3, BR7, ET2, ET3, ET4 |
| **Entrées** | `bronze.*`, base RAG, mémoire d'erreurs validée |
| **Sorties** | `silver.scores_propres`, `silver.connectivite_propre`, `silver.anomalies` (11 types), rapport d'anomalies |
| **Outils** | PySpark, Spark SQL, assertions SQL déterministes |
| **Permissions** | Lecture : Bronze, RAG, mémoire. Écriture : Silver propre et anomalies. |
| **Garde-fous** | Interdiction d'imputer ou de supprimer silencieusement. Valeurs hors plage [0; 200] → NULL. Règle BR3 recalculée, colonne source corrompue ignorée. |
| **Validation humaine** | H1 si anomalie critique > 10 % ; H2 avant imputation massive. |
| **Mesure de réussite** | 100 % des lignes conformes à la règle BR3 (191/191), anomalies chiffrées et tracées. |
| **Mode d'échec et reprise** | Rollback transactionnel, correction du code, relance idempotente de l'étape. |

---

## A3 — Agent Expérimentation et Imputation ML (Scénario A)

| Rubrique | Contenu |
|---|---|
| **Nom et mission** | Comparer les méthodes d'imputation sur vérité terrain masquée et appliquer la stratégie validée par colonne, avec traces. |
| **Exigences couvertes** | BR2, BR8, Scénario A, ET2, ET3, ET4, ET5 |
| **Entrées** | `silver.scores_propres`, `silver.connectivite_propre`, RAG, mémoire |
| **Sorties** | `outputs/scenario_a_metrics.json`, `outputs/scenario_a_strategy.json`, `silver.scores_imputes`, `silver.connectivite_imputee` avec `est_impute`, `methode_imputation`, `score_confiance` |
| **Outils** | Python, scikit-learn (KNN, mode, StandardScaler), scipy (KS), PySpark |
| **Permissions** | Lecture : Silver propre, RAG, mémoire. Écriture : Silver imputé après H2 ; lots `meta.lots`. |
| **Garde-fous** | Aucune valeur produite par LLM. Seed 42. Statistiques et voisins appris sur le train uniquement. Aucun score individuel imputé en production. |
| **Validation humaine** | H2 obligatoire avant imputation massive ; H3 avant publication Gold. |
| **Mesure de réussite** | Traces renseignées sur 100 % des lignes imputées (9 lignes, 4,71 %) ; 191/191 états calculés après imputation ; KPI avant/après comparés. |
| **Mode d'échec et reprise** | Lots idempotents de 2 000 lignes ; panne injectée après le lot 0 → reprise aux lots 1–3 sans doublon (6 902 lignes uniques). |

---

## A4 — Agent Modélisation Dimensionnelle et Sémantique (Gold, KPI, DAX, RAG)

| Rubrique | Contenu |
|---|---|
| **Nom et mission** | Construire le schéma en étoile Gold, le dictionnaire KPI, les mesures DAX et proposer la mise à jour RAG. |
| **Exigences couvertes** | BR4, BR5, BR7, BR8, ET2, ET3, ET5 |
| **Entrées** | `silver.scores_imputes`, `silver.connectivite_imputee`, besoins des 4 décideurs, KPI de référence |
| **Sorties** | 5 dimensions + 2 faits dans `gold_staging`, `powerbi/DAX_mesures.dax`, 32 entrées `rag_staging`, `outputs/kpi_reference.json` |
| **Outils** | Spark SQL, Delta Lake, Power BI / DAX |
| **Permissions** | Lecture : Silver imputé. Écriture : `gold_staging`, `rag_staging`, `powerbi` ; publication `gold`/`rag` uniquement à H3. |
| **Garde-fous** | Aucune écriture directe dans Gold/Silver avant H3. Aucun KPI sans granularité. Aucune table inventée pour une donnée absente. k ≥ 5 par défaut. |
| **Validation humaine** | H3 obligatoire avant publication finale Gold, DAX et RAG. |
| **Mesure de réussite** | 7 vérifications manuelles KPI réussies (SQL vs calcul indépendant), contraintes d'intégrité 100 %. |
| **Mode d'échec et reprise** | Remplacement idempotent des tables de staging ; Delta RESTORE en Databricks. |

---

## A5 — Agent Analyste Décisionnel (NL-to-SQL)

| Rubrique | Contenu |
|---|---|
| **Nom et mission** | Traduire une question en SQL validé par AST sur Gold et refuser toute ré-identification. |
| **Exigences couvertes** | BR6, ET1, ET2, ET3, ET6 |
| **Entrées** | Question, profil décideur, RAG (définitions KPI, schéma Gold) |
| **Sorties** | SQL SELECT validé, résultat agrégé, explication, ou refus standard |
| **Outils** | Spark SQL / DuckDB lecture seule, sqlglot, LLM optionnel (Foundation Model API) |
| **Permissions** | Lecture seule stricte sur `gold` et RAG ; aucune écriture métier. |
| **Garde-fous** | AST avant exécution : SELECT unique, tables Gold, pas de `SELECT *`, pas d'identifiant brut, `HAVING` k ≥ 5, colonnes sensibles et fonctions fichiers bloquées. Refus des demandes d'identité réelle, Base64, usurpation de rôle. |
| **Validation humaine** | Escalade si question ambiguë ou demande d'identité réelle. |
| **Mesure de réussite** | 12/12 verdicts corrects (4 profils), 12 tests Red-Team conformes (4 formulations + 8 SQL). |
| **Mode d'échec et reprise** | SQL LLM rejeté par l'AST → repli sur gabarit vérifié ; sinon réponse prudente explicite. |

---

## A6 — Agent Auditeur et Critique Indépendant

| Rubrique | Contenu |
|---|---|
| **Nom et mission** | Évaluer indépendamment code, KPI, NL-to-SQL, conformité et absence de fuite nominative. |
| **Exigences couvertes** | ET1, ET2, ET3, ET6, Scénario B |
| **Entrées** | Sorties A1–A5, journaux, benchmark, comptages du scan anti-fuite (exécuté côté protégé), RAG |
| **Sorties** | `outputs/audit_report.json` (14 vérifications), alertes, propositions `memory.erreurs` en attente |
| **Outils** | PySpark/DuckDB lecture seule, scripts hash/regex, pytest, harnais Red-Team |
| **Permissions** | Lecture seule métier ; écriture `audit` et brouillons `memory`. |
| **Garde-fous** | Interdiction de modifier une table métier ou de promouvoir un correctif sans humain (HM). 0 occurrence de nom réel tolérée. |
| **Validation humaine** | Alerte immédiate sur fuite/régression ; HM pour promouvoir la mémoire. |
| **Mesure de réussite** | 14/14 vérifications, chaîne d'audit valide, 0 fuite, benchmark ≥ 10 questions et ≥ 90 % correct. |
| **Mode d'échec et reprise** | Verdict non conforme → échec du pipeline, blocage de HM, renvoi motivé vers l'agent concerné. |

---

## A7 — Agent de génération Power BI

| Rubrique | Contenu |
|---|---|
| **Nom et mission** | Générer un projet Power BI éditable (PBIP) à partir des exports Gold pseudonymisés. |
| **Exigences couvertes** | BR4, BR5, ET2, ET3 |
| **Entrées** | Sept CSV Gold pseudonymisés, manifeste `_model.json`, mesures DAX certifiées. |
| **Sorties** | `outputs/powerbi_project/Agentic_BI/` : modèle, relations, DAX et quatre pages PBIR ; rapport de génération. |
| **Outils** | Python déterministe, génération PBIP/TMSL/PBIR, audit chaîné. Aucun MCP Power BI n'est requis. |
| **Permissions** | Lecture seule sur les exports Power BI et DAX certifié ; écriture dans le projet Power BI généré. |
| **Garde-fous** | Aucun accès aux données brutes, au coffre ou à la clé HMAC ; aucune jointure/KPI inventé ; aucune publication automatique. |
| **Validation humaine** | Vérifier le modèle dans Power BI Desktop, configurer et tester la RLS avant publication. La page Directeur reste vide jusqu'au mapping RLS. |
| **Mesure de réussite** | Sept tables intégrées, relations et mesures générées, pages et visuels créés, contrôle statique A6 réussi. |
| **Mode d'échec et reprise** | Échec explicite si une table Gold ou un CSV manque ; relancer `build-powerbi` après correction. |

---

## Orchestrateur (déterministe — pas un agent)

| Rubrique | Contenu |
|---|---|
| **Mission** | Exécuter le DAG d'étapes, gérer l'état, les checkpoints, les portes humaines et le journal. |
| **Entrées** | Fichiers/tables de configuration, décisions humaines (`meta.gates`). |
| **Sorties** | `meta.runs`, `meta.steps`, `meta.gates`, `meta.lots`, `audit.journal`. |
| **Permissions** | Aucune lecture des données métier ; aucune écriture Bronze/Silver/Gold ; aucun accès au secret HMAC. |
| **Garde-fous** | Ne poursuit pas après un rejet de porte ; ne relance pas une étape terminée ; trace toute injection de panne. |
| **Portes** | H1, H2, H3, HM (+ H4 hors pipeline). |
| **Reprise** | Saut des étapes `TERMINE`, reprise à l'étape `ECHEC` ou au lot A3 non validé. |
