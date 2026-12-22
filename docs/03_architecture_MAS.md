# Livrable 3 — Architecture multi-agents (MAS)

## 1. Type d'architecture retenu

**Architecture hybride Orchestrateur–Workers avec boucle Générateur–Critique indépendante.**

Justification :
- Une chaîne purement séquentielle ne résiste pas aux pannes partielles (ET4).
- Une collaboration libre sans contrôle est imprévisible et non traçable (ET3, ET6).
- L'orchestrateur local est un **graphe LangGraph déterministe (DAG)** : il n'est
  pas un agent, n'a aucun droit de lecture sur les données métier ni sur le secret HMAC.
- A6 est un critique **indépendant** : un agent ne valide jamais son propre travail.
- Les échanges sont de deux types : fichiers/tables de couche (médiatisés par
  l'orchestrateur) et messages JSON minimalistes (métadonnées, comptages, verdicts).

## 2. Schéma d'architecture

```
┌───────────────────────── ZONE PROTÉGÉE (HORS IA) ─────────────────────────┐
│ Sources brutes (noms réels) : scores BEBRAS 2018 + connectivité 2016-2017 │
│ SAS déterministe (Python) : normalisation → TF-IDF/cosinus → HMAC-SHA256  │
│ Coffre : vault (nom réel ↔ ECOLE_XXXX / CAND_XXXXXX) + clé HMAC (secret) │
│ H4 : ré-identification exceptionnelle (admin habilité, journalisée)       │
└───────────────────────────────┬───────────────────────────────────────────┘
                                │ frontière Zero-Knowledge
                                │ (ECOLE_XXXX, CAND_XXXXXX uniquement)
┌───────────────────────────────▼───────────────────────────────────────────┐
│ ZONE DES AGENTS (PSEUDONYMISÉE)                                           │
│                                                                           │
│ LANGGRAPH (DAG déterministe, checkpoints DuckDB, portes H1-H3/HM)         │
│      │                                                                    │
│      ├─ A1 Ingestion (Bronze) ──► H1                                      │
│      ├─ A2 Qualité (Silver propre + anomalies) ──► H2                    │
│      ├─ A3 Imputation ML (Scénario A + Silver imputé)                    │
│      ├─ A4 Gold + KPI + DAX + RAG (gold_staging) ──► H3 → publication    │
│      ├─ A5 Analyste NL-to-SQL (lecture Gold, garde-fou AST)              │
│      ├─ A7 Générateur Power BI (PBIP depuis Gold, sans publication)      │
│      └─ A6 Auditeur indépendant (QA, sécurité, PBIP) ──► HM              │
│                                                                           │
│ SOCLE PARTAGÉ : base sémantique RAG · mémoire d'erreurs validée ·         │
│ garde-fou SQL AST (sqlglot) · journal d'audit chaîné (ET3)               │
│                                                                           │
│ LAKEHOUSE DELTA : Bronze → Silver propre → Silver imputé → Gold           │
└─────────────────────────┬─────────────────────────────────────────────────┘
                          │
                POWER BI (RLS, k ≥ 5, badge d'imputation)
```

## 3. Rôle de l'orchestrateur et des composants partagés

- **Orchestrateur** : exécute les étapes dans l'ordre `sas → A1 → H1 → A2 → H2 → A3 → A4 → H3 → A5 → export → A7 → A6 → HM`,
  enregistre l'état par étape (`meta.steps`), les portes (`meta.gates`), les
  injections de panne (`meta.injections`) et les lots A3 (`meta.lots`). En cas
  d'échec, la reprise saute les étapes `TERMINE`.
- **Base sémantique RAG** (`rag.semantique`, 32 entrées) : dictionnaire KPI,
  définitions canoniques, schéma Gold, règle métier, mapping, règles de sécurité,
  limites. Aucune donnée élève, aucun nom réel. Alimentée en `rag_staging` par A4
  puis publiée à H3.
- **Mémoire d'erreurs validée** (`memory.erreurs`) : 8 corrections de référence
  validées à H1 + 2 propositions d'A6 promues à HM. Réutilisée au replay (BR7).
  Statuts : `en_attente` → `valide` uniquement après validation humaine.
- **Garde-fou SQL AST** (`sqlglot`) : bloque avant exécution toute requête non
  `SELECT` unique, hors `gold`, avec `SELECT *`, identifiant brut, colonne
  sensible, fonction fichier/système, ou `GROUP BY` sans `HAVING` k ≥ 5.
- **Journal d'audit** : append-only, chaîné par hash (`prev_hash` + contenu),
  avec `agent_id`, `version_prompt`, `hash_entree`, `hash_sortie`, `statut`,
  `validateur_humain`.

## 4. Les agents et leurs échanges

| Agent | Reçoit | Produit | Écrit dans |
|---|---|---|---|
| A1 Ingestion | CSV pseudonymisés + manifeste | `scores_bronze`, `connectivite_bronze`, `reconciliation` | `bronze` |
| A2 Qualité | Bronze + RAG + mémoire | `scores_propres`, `connectivite_propre`, `anomalies` | `silver` |
| A3 Imputation | Silver propre + RAG + mémoire | rapport Scénario A, `scores_imputes`, `connectivite_imputee` avec traces | `silver` après H2 |
| A4 Gold/DAX | Silver imputé | dimensions, faits, KPI, DAX, propositions RAG | `gold_staging`, `rag_staging` puis `gold`, `rag` à H3 |
| A5 Analyste | Question + profil + RAG + Gold | SQL validé AST + résultat agrégé, ou refus | aucune écriture métier (audit seulement) |
| A7 Power BI | Exports Gold pseudonymisés + DAX certifié | Projet PBIP avec modèle, mesures et pages ; pas de publication | `outputs/powerbi_project/` |
| A6 Auditeur | Sorties A1–A5 et A7, journaux, comptages du scan de fuite, benchmark | verdicts, alertes, propositions mémoire | `audit`, brouillons `memory` |

## 5. Points de validation humaine

| Porte | Moment | Décision |
|---|---|---|
| **H1** | Après A1 (Bronze) | Valider schéma, comptages, anomalies connues ; active les corrections mémoire de référence |
| **H2** | Après A2, avant A3 | Autoriser l'imputation massive des données de connectivité |
| **H3** | Après A4 (staging) | Publier Gold, DAX et RAG (`gold_staging` → `gold`) |
| **HM** | Après A6 | Promouvoir les corrections proposées dans la mémoire d'erreurs |
| **H4** | Hors pipeline | Ré-identification exceptionnelle d'un établissement (admin habilité, journalisée, jamais par un agent) |

En CLI : `run` s'arrête à la porte et affiche la commande
`approve --run-id ... --gate H1 --validateur "<nom>"`. `--auto-approve` trace
explicitement un validateur de démonstration à revalider en production.

## 6. Permissions (moindre privilège, ET2)

| Agent | Lecture | Écriture | Interdits |
|---|---|---|---|
| A1 | staging pseudonymisé, mémoire | `bronze` | zone protégée, coffre, secret |
| A2 | `bronze`, RAG, mémoire | `silver` (tables propres) | imputation, suppression silencieuse |
| A3 | `silver` propre, RAG, mémoire | `silver` imputé après H2 | LLM pour calculer, fuite de test |
| A4 | `silver` imputé | `gold_staging`, `rag_staging`, `powerbi` | modifier Silver, publier avant H3 |
| A5 | `gold` publié, RAG | aucune (journal seulement) | DDL/DML, hors Gold, ré-identification |
| A6 | sorties, journaux, RAG, comptages | `audit`, `memory` brouillon | modifier une table métier, auto-promotion |
| A7 | exports Gold pseudonymisés, DAX certifié | projet PBIP local | sources brutes, coffre, secret, publication automatique |
| Orchestrateur | état/métadonnées | `meta`, déclenchement | données métier, secret HMAC |

## 7. Justification du nombre d'agents : pourquoi 6 ?

Critères appliqués (outils, permissions, validation humaine, indépendance du contrôle) :

- **Pourquoi pas 5 (fusion A2 + A3) ?** A2 exécute des règles SQL déterministes ;
  A3 mène des expériences ML (scikit-learn, KNN, KS) avec une porte humaine H2
  intercalée. Outils, modes d'échec et permissions diffèrent → séparés.
- **Pourquoi pas 5 (suppression d'A6) ?** Sans auditeur indépendant, un agent
  validerait son propre code et ses requêtes : violation d'ET6.
- **Pourquoi pas 7 (séparer Gold et DAX) ?** Schéma en étoile, dictionnaire KPI
  et mesures DAX partagent le même contexte, les mêmes granularités et les mêmes
  droits ; les séparer créerait un risque de définitions divergentes du score moyen.
- **Pourquoi ne pas séparer la création Power BI ?** A7 consomme le modèle Gold et les DAX certifiés en lecture seule et produit le rapport ; la RLS et la publication restent validées par une personne.
- **Pourquoi pas un agent RAG dédié ?** Le RAG, la mémoire et le garde-fou AST
  sont des outils déterministes partagés en lecture/écriture contrôlée ; en faire
  des agents ajouterait de la latence sans fiabilité supplémentaire.
- **Orchestrateur ≠ agent** : graphe LangGraph déterministe, sans accès direct
  aux données métier.

## 8. Innovations intégrées

1. **Double sas Zero-Knowledge** : TF-IDF avant HMAC dans la zone protégée.
2. **Base sémantique RAG** sans données élèves : définitions uniques partagées.
3. **Mémoire d'erreurs validée par l'humain** : réutilisation au replay.
4. **Garde-fou SQL AST (sqlglot)** : validation structurelle avant exécution.
5. **Badge de fiabilité d'imputation** : taux propagé jusqu'à Power BI.
6. **k-anonymat dynamique** : généralisation gouvernorat → macro-région → pays
   et `HAVING COUNT(DISTINCT ecole_id) >= 5` imposé par l'AST.

## 9. Portage Databricks

Les notebooks `databricks/00_setup.py` à `08_orchestrateur.py` reproduisent cette
architecture avec Delta Lake, Unity Catalog, Secret Scope, Foundation Model API
et Databricks Workflows. Le générateur A7 s'exécute dans le pipeline Python
local, après téléchargement des exports Gold Databricks ; il n'est pas exécuté
par le job Databricks et ne publie pas dans Power BI Service. Voir
`databricks/README.md`.
