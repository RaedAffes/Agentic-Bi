# Déploiement Databricks (Lakehouse Bronze / Silver / Gold)

Socle imposé : Databricks, PySpark, Spark SQL, Delta Lake, Power BI.
Le code local de `src/agentic_bi` est le miroir exécutable et testé de cette
implémentation. Le tableau de bord peut déployer les notebooks et créer deux
jobs Databricks Serverless : le pipeline BI et le job Ask BI (NLQ).

## LangGraph et connexion MCP

L'orchestrateur Python local utilise LangGraph pour piloter ses étapes
déterministes. Un client MCP configurable permet de découvrir et d'appeler les
outils d'un serveur MCP via `DATABRICKS_MCP_URL`; il ne devine pas les outils.
Cette intégration MCP est facultative et indépendante du runner Serverless
utilisé par le tableau de bord.

Après avoir provisionné le workspace et son serveur MCP, configurer dans
l'environnement local :

```powershell
$env:DATABRICKS_MCP_URL = "https://<mcp-server-url>/mcp"
$env:DATABRICKS_MCP_AUTH = "browser"
$env:PYTHONPATH = "src"
python -m agentic_bi databricks-mcp-tools
```

Le mode `browser` utilise l'authentification OAuth du serveur. Le mode `bearer`
lit le jeton depuis `DATABRICKS_MCP_TOKEN` ; ne jamais inscrire ce jeton dans le
dépôt ou le partager dans le chat. La commande `databricks-mcp-tools` ne fait
qu'afficher les noms, descriptions et schémas des outils disponibles.

## 1. Prérequis

- Workspace Databricks avec Unity Catalog activé.
- Workspace avec Databricks Jobs Serverless, Unity Catalog et un profil OAuth
  CLI nommé `agentic-bi`.
- Bibliothèque `sqlglot` (`%pip install sqlglot` dans le notebook 00).
- Permissions pour créer des volumes, importer des notebooks et créer/lancer
  des jobs Serverless.
- Secret Scope `agentic-bi` avec la clé `hmac-key`, requis pour la pseudonymisation.
- SQL Warehouse uniquement si Power BI doit utiliser DirectQuery; Ask BI n'en
  a pas besoin.

## 2. Secret Scope (clé HMAC, hors zone agents)

```bash
databricks secrets create-scope agentic-bi
databricks secrets put-secret agentic-bi hmac-key --string-value "<cle-aleatoire-64-octets>"
```

Règles :
- La clé n'est lue que par le notebook `01_sas_protege` et le job `A6` (scan anti-fuite).
- Aucun agent, prompt ou notebook Bronze/Silver/Gold ne lit le secret.
- Le coffre de correspondance (`protected.vault_ecole`) vit dans un schéma
  Unity Catalog à ACL restreinte (groupe `bi-admins` uniquement, `SELECT`
  interdit aux autres). Les agents n'ont aucun droit sur ce schéma.

## 3. Ordre d'exécution (job multi-tâches)

| Ordre | Tâche | Notebook | Écrit | Porte humaine |
|---|---|---|---|---|
| 1 | SAS protégé | `01_sas_protege.py` | volume landing pseudonymisé + coffre protégé | — |
| 2 | A1 Ingestion | `02_bronze_a1.py` | `bronze.*` | **H1** |
| 3 | A2 Qualité | `03_silver_a2.py` | `silver.*` propre | — |
| 4 | A3 Simulation | `09_a3_experiment_preview.py` | rapport de comparaison dans le volume du run | **H2** |
| 5 | A3 Imputation | `04_scenario_a_a3.py` | `silver.*_impute`, après accord H2 | — |
| 6 | A4 Gold + DAX | `05_gold_a4.py` | `gold_staging.*` → publication `gold.*` + RAG | **H3** |
| 7 | A5 Analyste | `06_nl2sql_a5.py` | benchmark NL-to-SQL, tests Red-Team | — |
| 8 | A6 Auditeur | `07_audit_a6.py` | `audit.*`, propositions `memory.*` | **HM** |
| 9 | Orchestrateur | `08_orchestrateur.py` | `meta.runs`, `meta.steps`, `meta.gates` | H1, H2, H3, HM |

Ask BI utilise un job séparé exécutant `10_ask_bi.py`. Le catalogue
`nlq_catalog.json` mappe les formulations prises en charge vers les gabarits
A5; seul le SQL produit par ce catalogue est exécuté après validation AST et
contrôle `k >= 5`. Une question non reconnue ou sensible n'exécute pas de SQL.
Le pipeline doit avoir publié les tables Gold au préalable. Le job NLQ ne lit
pas les sources brutes et ne réexécute pas le setup du pipeline. Les résultats
sont écrits dans un fichier JSON propre à la requête sous
`<landing_path>/runs/nlq/` puis affichés par l'interface. Aucun endpoint LLM ni
SQL Warehouse n'est utilisé.

Les portes humaines sont des arrêts du job (job parameter `gate_approvals`
ou table `meta.gates` alimentée par un responsable habilité). En démonstration,
`AUTO_APPROVE=1` trace un validateur `auto-approbation_demo` à revalider.

Le notebook Databricks exporte les tables Gold en CSV, mais ne génère pas le
projet Power BI. Pour produire le PBIP, télécharger ces exports (sept CSV et
`_model.json`) vers `outputs/powerbi_export/` sur un poste local, puis suivre
`powerbi/README_powerbi.md` avec la CLI locale.

## 4. Paramètres communs

- `catalog` : catalogue Unity Catalog (ex. `workspace`).
- `landing_path` : volume contenant les CSV pseudonymisés (`/Volumes/<catalog>/<prefix>_landing/staging`).
- `raw_path` : volume protégé contenant les sources brutes (noms réels).
- `schemas` : `bronze`, `silver`, `gold`, `gold_staging`, `rag`, `memory`, `audit`, `meta`, `protected`.

## 5. Différences assumées avec le moteur local

- DuckDB local simule Delta Lake (mêmes schémas, mêmes règles) ; les notebooks
  remplacent DuckDB par Delta Lake et Spark SQL.
- L'agent A5 local et Ask BI utilisent des gabarits déterministes, un garde-fou
  sqlglot et un refus des demandes de ré-identification; aucune clé LLM n'est
  nécessaire pour la NLQ.
- La détection d'imputation A3 s'exécute sur le driver (scikit-learn) pour
  l'expérience ; en volume ×100, porter les KNN sur PySpark MLlib (voir
  docs/08_questions_synthese.md).
