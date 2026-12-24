# Projet AI-Based BI — Automatisation de la chaîne BI BEBRAS 2018 par agents IA

**Projet de synthèse BI — II3-GL 2026-27**
Socle imposé : **Databricks, PySpark, Spark SQL, Delta Lake, Power BI, Power Query, DAX**.
Ce dépôt livre la version locale exécutable et testée de la chaîne (moteur DuckDB),
le miroir Databricks (notebooks Delta), les mesures DAX, la sécurité RLS et toute
la documentation de soutenance.

Le tableau de bord React/FastAPI peut également piloter le pipeline Databricks
Serverless avec le profil OAuth `agentic-bi`; il inclut **Ask BI (NLQ)** pour
interroger les tables Gold distantes sans clé LLM. 

> **Données** : scores BEBRAS 2018 (6 902 candidats × 9 compétences) et fichier de
> connectivité des établissements (196 lignes). Toutes les tables de la zone agents
> sont pseudonymisées (`ECOLE_XXXX`, `CAND_XXXXXX`). Aucun nom réel d'établissement
> n'apparaît dans les sorties, journaux, prompts ou documents.

---

## 1. Ce qui a été construit et vérifié

| Phase | Agent / composant | Résultat vérifié |
|---|---|---|
| SAS protégé | Normalisation + TF-IDF + HMAC-SHA256 | 196 lignes → 186 établissements uniques, 6 902 candidats pseudonymisés, 0 nom réel en zone agents |
| A1 Ingestion | Bronze Delta (miroir DuckDB) | 196 + 6 902 lignes, écart source/cible = 0, rapport de réconciliation |
| H1 | Porte humaine | Schéma + corrections mémoire de référence validés |
| A2 Qualité | Silver propre | 11 types d'anomalies tracés, règle de connectivité **100 % conforme**, 5 doublons résolus, 191 lignes de fait |
| H2 | Porte humaine | Imputation massive autorisée |
| A3 Scénario A | Expériences 5/15/30 %, seed 42 | KNN meilleur sur les 9 compétences ; 9 lignes connectivité imputées (4,71 %), traces complètes ; aucun score élève imputé |
| A4 Gold + DAX | Étoile + KPI + DAX + RAG | 7 tables Gold, 62 118 lignes de fait score, 186 établissements, 7 vérifications manuelles KPI réussies, 32 entrées RAG |
| H3 | Porte humaine | Publication Gold, DAX, RAG |
| A5 Analyste | NL-to-SQL + garde-fou AST | **12/12 questions correctes** (4 profils), 4 formulations de fuite refusées, 8 tests SQL conformes (7 bloqués, 1 autorisé) |
| A7 Power BI | Génération PBIP | Modèle, relations, mesures DAX et pages nationales/expertes/numériques générés depuis les CSV Gold |
| A6 Auditeur | QA indépendant | **14 vérifications**, chaîne d'audit valide, contrôle PBIP, **0 fuite de nom réel** |
| HM | Porte humaine | Mémoire d'erreurs promue (10 corrections validées) |
| BR7 Replay | Rejeu complet from scratch | **KPI identiques** au run principal, 10 corrections mémoire réutilisées |
| ET4 Reprise | Injection de panne A2 et A3 mi-lot | Reprise au checkpoint sans rejouer A1 ; lot 0 validé puis lots 1–3 → 6 902 lignes |

Tests : `pytest` (voir `tests/`).

---

## 2. Démarrage rapide (local, sans clé API)

Prérequis : Python 3.11+ (ou `uv`). Sous Windows, un venv est déjà prévu (`uv venv .venv --python 3.14`).

```bash
uv pip install --python .venv/Scripts/python.exe -r requirements.txt
$env:PYTHONPATH="src"            # PowerShell ; Git Bash : export PYTHONPATH=src

# 1) Reconstruire les CSV bruts depuis les pièces jointes (une fois)
python scripts/prepare_raw.py

# 2) Exécuter toute la chaîne (inclut export Gold et génération du projet Power BI PBIP par A7)
python -m agentic_bi run --auto-approve --run-id run_principal

# 3) Consulter l'état, approuver une porte manuellement
python -m agentic_bi status --run-id run_principal
python -m agentic_bi approve --run-id run_principal --gate H1 --validateur "Pr. Nom"

# 4) Démontrer la reprise après panne (ET4)
python -m agentic_bi run --run-id demo_panne --auto-approve --inject-failure A2_qualite
python -m agentic_bi resume --run-id demo_panne --auto-approve

# 5) Démontrer le rejeu complet (BR7)
python -m agentic_bi replay

# 6) Vérifier le journal d'audit et le scan anti-fuite
python -m agentic_bi verify-audit
python -m agentic_bi leak-scan

# 7) Ouvrir le projet Power BI généré (Power BI Desktop doit être installé)
Start-Process .\outputs\powerbi_project\Agentic_BI\Agentic_BI.pbip
```

Sans `--auto-approve`, le pipeline s'arrête à la première porte humaine (H1) et
imprime la commande d'approbation. En mode interactif (terminal), il demande le
nom du validateur.

`--auto-approve` sert uniquement à la démonstration : le validateur tracé est
`auto-approbation_demo (a revalider par un humain en production)`.

### Tableau de bord web local

Construire l’interface React une première fois, puis lancer l’API FastAPI :

```powershell
npm --prefix frontend ci
npm --prefix frontend test
npm --prefix frontend run build
$env:PYTHONPATH="src"
.\.venv\Scripts\python.exe -m agentic_bi web --port 8501
```

Ouvrir ensuite `http://127.0.0.1:8501`. Le build React est servi par FastAPI.
Le tableau de bord propose deux vues :

- **Workflow** lance le pipeline distant Databricks Jobs Serverless, affiche ses
  étapes et attend les validations humaines H1/H2/H3/HM. Le projet PBIP est
  ensuite généré localement et peut être téléchargé.
- **Ask BI (NLQ)** envoie une question au job Serverless dédié, qui lit les
  tables Gold Databricks et retourne les résultats ainsi que le SQL validé.
  Exécutez d’abord le workflow jusqu’à la publication Gold. L’interface montre
  aussi le lien vers l’exécution Databricks correspondante.

La connexion OAuth du CLI officiel utilise le profil `agentic-bi`; aucune URL
ni PAT n’est à saisir. Au premier lancement, l’application déploie les notebooks,
crée les jobs Serverless nécessaires et prépare les volumes Unity Catalog.
Ask BI utilise les gabarits SQL déterministes de A5, le garde-fou AST et le
seuil d’anonymat `k >= 5` : aucun LLM externe ou clé API n’est requis. Les
questions non reconnues ou pouvant ré-identifier un établissement sont refusées.
Ne pas exposer le serveur web local sur le réseau.

---

## 3. Structure du dépôt

```
├─ src/agentic_bi/
│  ├─ agents/             A1 ingestion, A2 qualité, A3 imputation, A4 Gold/DAX, A5 NL-to-SQL, A6 auditeur, A7 Power BI
│  ├─ orchestrator.py     graphe LangGraph, checkpoints DuckDB, portes, reprise, replay
│  ├─ databricks_mcp.py   client MCP configurable : découverte et appel explicite d'outils
│  ├─ sas.py              zone protégée : normalisation, TF-IDF, HMAC, coffre
│  ├─ imputation.py       Scénario A (métriques, zéro fuite, seed 42)
│  ├─ kpi.py              dictionnaire KPI, calculs de référence, mesures DAX
│  ├─ sql_guard.py        garde-fou SQL AST (sqlglot)
│  ├─ rag.py, memory.py   base sémantique et mémoire d'erreurs validée
│  ├─ audit.py            journal chaîné par hash (ET3)
│  ├─ leak_scan.py        scan anti-fuite côté zone protégée
│  ├─ benchmark.py        12 questions NL-to-SQL + SQL de référence
│  ├─ web.py              API locale; orchestration distante Databricks Serverless
│  ├─ web_static/         build React servi par FastAPI
│  └─ cli.py              interface en ligne de commande
├─ frontend/              interface React/Vite, graphe React Flow et tests UI
├─ prompts/               instructions versionnées des agents (A1_v1 … A7_v1)
├─ tests/                 tests pytest (SAS, qualité, AST, scénario A, e2e, dashboard, reprise, fuite, LangGraph/MCP)
├─ databricks/            notebooks Delta Lake, job NLQ et catalogue SQL approuvé
├─ powerbi/               DAX, Power Query M, RLS, thème et documentation du projet PBIP
├─ docs/                  livrables 1 à 5 + rapports générés + réponses aux questions
├─ scripts/               préparation des données, profilage, génération des rapports
├─ data/raw/              sources brutes (zone protégée, ne pas publier)
├─ data/staging/          sorties pseudonymisées du SAS
├─ data/protected/        coffre + clé HMAC (zone protégée, gitignored)
└─ outputs/               lakehouse DuckDB, journaux, JSON de résultats, exports Power BI, replay
```

---

## 4. Éléments à fournir pour passer en production

| Élément | Variable / emplacement | Obligatoire ? | Usage |
|---|---|---|---|
| Clé API LLM (compatible OpenAI) | `LLM_PROVIDER`, `LLM_API_KEY`, `LLM_MODEL`, `LLM_BASE_URL` | Non | Facultative pour les variantes LLM du moteur local; non utilisée par Ask BI |
| Jeton Databricks Foundation Model | `LLM_PROVIDER=databricks`, `LLM_API_KEY`, `LLM_BASE_URL`, `LLM_MODEL` | Non | Facultatif; Ask BI s’appuie sur les gabarits A5, sans endpoint LLM |
| Host Databricks | `DATABRICKS_HOST` | Oui pour déployer ou connecter des outils | Workspace cible |
| Profil OAuth Databricks | CLI officiel, profil `agentic-bi` | Oui pour le pipeline distant et Ask BI | Gère l’authentification; aucun PAT à inscrire dans le dépôt |
| Jeton personnel Databricks (PAT) | `DATABRICKS_TOKEN` | Non avec OAuth CLI | Utilisé seulement par les scripts/notebooks qui exigent encore un PAT ; ne pas le committer |
| Chemin HTTP du SQL Warehouse | `DATABRICKS_HTTP_PATH` | Seulement pour Power BI DirectQuery | Non utilisé par le pipeline Serverless ni Ask BI |
| Nom du catalogue / préfixe | `DATABRICKS_CATALOG`, `DATABRICKS_SCHEMA_PREFIX` | Oui pour Databricks | Schémas Unity Catalog |
| URL du serveur MCP Databricks | `DATABRICKS_MCP_URL` | Oui pour les appels MCP | Endpoint Streamable HTTP du serveur MCP configuré |
| Authentification MCP | `DATABRICKS_MCP_AUTH=browser` ou `bearer`; jeton dans `DATABRICKS_MCP_TOKEN` si bearer | Selon le serveur | OAuth navigateur recommandé ; ne jamais committer le jeton |
| Clé HMAC | Secret Scope `agentic-bi` / `hmac-key` (ou `BI_HMAC_KEY`) | Oui en production | Pseudonymisation stable inter-campagnes |
| Power BI Desktop | Poste Windows | Oui pour visualiser, actualiser et publier le PBIP généré | A7 génère le projet PBIP local ; la publication reste manuelle |
| Fichier de scores complet | CSV avec colonnes `Etablissement`, `Exercice`, `Equipe`, SR | Optionnel | Débloque les KPI Directeur/Exercice/SR aujourd'hui non disponibles |

Aucune clé LLM n'est nécessaire pour exécuter le pipeline ou générer le PBIP :
A7 est déterministe. Power BI Desktop est nécessaire pour ouvrir, actualiser,
tester la RLS et publier le rapport.

Le moteur local CLI reste disponible avec LangGraph. L’intégration MCP est
facultative et distincte du tableau de bord : définir `DATABRICKS_MCP_URL`, puis
lancer `python -m agentic_bi databricks-mcp-tools` pour inspecter les outils.

---

## 5. Limites de données (à assumer à la soutenance)

Le fichier de scores fourni contient uniquement `id_candidat` + 9 compétences de
pensée informatique. Il ne contient **ni établissement, ni exercice, ni équipe,
ni sous-compétences de raisonnement scientifique**. En conséquence :

- **Score_Etablissement**, **Lien_Connectivite_Performance**, **Performances_Par_Exercice**,
  **Sous_Competences_Raisonnement_Scientifique**, **Evolution_Scores_Inter_Campagnes**
  sont déclarés **non disponibles** dans le dictionnaire KPI, le RAG et Power BI.
- Aucune valeur ni jointure n'a été inventée. Le SAS détecte automatiquement une
  colonne `Etablissement` si elle est fournie et active la jointure TF-IDF
  (testée sur variantes d'orthographe dans `tests/test_sas.py`).
- La connectivité porte sur 2016–2017, les scores sur 2018 (campagne indiquée
  par le sujet). L'évolution 2016→2017 est descriptive (panneaux différents).

Voir `docs/10_limites_ecarts_donnees.md` et `docs/02_conception_dw.md`.

---

## 6. Documentation

| Document | Contenu |
|---|---|
| `docs/01_cahier_des_charges.md` | Contexte, décideurs, BR/ET, questions décisionnelles |
| `docs/02_conception_dw.md` | Architecture Lakehouse, étoile, grains, mapping, règles qualité |
| `docs/03_architecture_MAS.md` | Architecture multi-agents, frontière Zero-Knowledge, portes humaines, justification des agents |
| `docs/04_fiches_agents.md` | Fiches des agents (Annexe A) + fiche orchestrateur |
| `docs/05_scenario_B_securite.md` | HMAC vs jetons, TF-IDF, RLS, k-anonymat, tests de fuite, RGPD/2004-63 |
| `docs/06_gouvernance_tracabilite.md` | Audit chaîné, prompts versionnés, checkpoints, reprise, mémoire |
| `docs/07_dictionnaire_kpi.md` | Dictionnaire KPI complet, vérifications manuelles, DAX |
| `docs/08_questions_synthese.md` | Réponses à toutes les questions de réflexion des activités 1 à 5 |
| `docs/09_soutenance_recommandations.md` | Plan de soutenance, difficultés, recommandations |
| `docs/10_limites_ecarts_donnees.md` | Écarts données, limites, mitigation |
| `docs/scenario_A_resultats.md` | Rapport généré localement depuis les données du run; non versionné |
| `docs/benchmark_nl2sql.md` | Benchmark généré localement depuis les résultats du run; non versionné |
| `docs/rapport_final.md` | Synthèse et preuves générées localement; non versionnées |

Régénérer les rapports : `python scripts/build_docs.py`.
