# Power BI — Requêtes Power Query (M) et modèle

Deux modes de connexion sont fournis :
1. **Mode production (recommandé)** : connecteur Databricks SQL Warehouse (DirectQuery),
   qui lit les tables Gold publiées après H3.
2. **Mode démonstration local** : import des CSV exportés dans `outputs/powerbi_export/`.

Les noms de tables Power BI sont en PascalCase ; les colonnes sont renommées
dans Power Query pour correspondre aux mesures DAX de `powerbi/DAX_mesures.dax`.

## 1. Paramètres Power Query

Créer deux paramètres (Accueil → Gérer les paramètres) :

| Paramètre | Valeur production | Valeur démo |
|---|---|---|
| `P_DatabricksServer` | `adb-<workspace>.azuredatabricks.net` | — |
| `P_DatabricksHttpPath` | `/sql/1.0/warehouses/<id>` | — |
| `P_Catalog` | `workspace` | — |
| `P_Prefix` | `agentic_bi` | — |
| `P_ExportPath` | — | `C:\BI-avancé\outputs\powerbi_export` |

> Le jeton Databricks n'est **jamais** écrit dans le fichier .pbix :
> utiliser l'authentification Azure AD (Entra ID) du connecteur Power BI,
> ou un identifiant stocké dans un coffre (Azure Key Vault) pour le service.

## 2. Modèle relationnel (étoile)

```
Dim_Temps (1) ──< Fait_Score_Competence (N) >── (1) Dim_Competence
Dim_Temps (1) ──< Fait_Score_Competence (N) >── (1) Dim_Candidat
Dim_Temps (1) ──< Fait_Connectivite_Etab (N) >── (1) Dim_Etablissement
Dim_Geographie (1) ──< Dim_Etablissement (N)
Dim_Geographie (1) ──< Fait_Connectivite_Etab (N)
Dim_Temps (1) ──< Fait_Connectivite_Etab (N)
```

Relations : `un-à-plusieurs`, sens de filtre simple (dimension → fait).
- `Dim_Temps[Annee]` → `Dim_Candidat[Annee]` / `Fait_Score_Competence[Annee]` / `Fait_Connectivite_Etab[Annee]`
- `Dim_Competence[Id_Competence]` → `Fait_Score_Competence[Id_Competence]`
- `Dim_Etablissement[Ecole_Id]` → `Fait_Connectivite_Etab[Ecole_Id]`
- `Dim_Geographie[Id_Geo]` → `Dim_Etablissement[Id_Geo]` et `Fait_Connectivite_Etab[Id_Geo]`

Aucune relation directe score ↔ connectivité n'est créée : le fichier de scores
fourni ne contient pas d'établissement. Ne pas inventer de clé.

## 3. Script M — table de fait (production Databricks)

```m
let
    Source = Databricks.Catalogs(P_DatabricksServer, P_DatabricksHttpPath,
        [Catalog = P_Catalog, Database = null, EnableAutomaticProxyDiscovery = null]),
    Catalog = Source{[Name = P_Catalog]}[Data],
    Schema  = Catalog{[Name = P_Prefix & "_gold"]}[Data],
    Table   = Schema{[Name = "fait_score_competence"]}[Data],
    Renamed = Table.RenameColumns(Table, {
        {"candidat_id", "Candidat_Id"}, {"id_competence", "Id_Competence"},
        {"id_temps", "Annee"}, {"score", "Score"}, {"est_impute", "Est_Impute"},
        {"methode_imputation", "Methode_Imputation"}, {"score_confiance", "Score_Confiance"}
    }),
    Typed = Table.TransformColumnTypes(Renamed, {
        {"Candidat_Id", type text}, {"Id_Competence", type text}, {"Annee", Int64.Type},
        {"Score", type number}, {"Est_Impute", type logical},
        {"Methode_Imputation", type text}, {"Score_Confiance", type number}
    })
in
    Typed
```

## 4. Script M — table de fait connectivité (production)

```m
let
    Source = Databricks.Catalogs(P_DatabricksServer, P_DatabricksHttpPath,
        [Catalog = P_Catalog, Database = null]),
    Catalog = Source{[Name = P_Catalog]}[Data],
    Schema  = Catalog{[Name = P_Prefix & "_gold"]}[Data],
    Table   = Schema{[Name = "fait_connectivite_etab"]}[Data],
    Renamed = Table.RenameColumns(Table, {
        {"ecole_id", "Ecole_Id"}, {"id_geo", "Id_Geo"}, {"id_temps", "Annee"},
        {"annee", "Annee"}, {"connexion_statut", "Connexion_Statut"},
        {"couverture_internet", "Couverture_Internet"}, {"reseau_4g", "Reseau_4G"},
        {"qualification", "Qualification"}, {"etat_connectivite", "Etat_Connectivite"},
        {"est_impute", "Est_Impute"}, {"methode_imputation", "Methode_Imputation"},
        {"score_confiance", "Score_Confiance"},
        {"connectivite_source_incoherente", "Connectivite_Source_Incoherente"},
        {"est_derniere_observation", "Est_Derniere_Observation"}
    }),
    Typed = Table.TransformColumnTypes(Renamed, {
        {"Ecole_Id", type text}, {"Id_Geo", type text}, {"Annee", Int64.Type},
        {"Reseau_4G", type logical}, {"Est_Impute", type logical},
        {"Est_Derniere_Observation", type logical}, {"Score_Confiance", type number}
    })
in
    Typed
```

## 5. Script M — import CSV local (démo, sans Databricks)

```m
let
    Fichier = Csv.Document(File.Contents(P_ExportPath & "\fait_score_competence.csv"),
        [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Entetes = Table.PromoteHeaders(Fichier, [PromoteAllScalars = true]),
    Renomme = Table.RenameColumns(Entetes, {
        {"candidat_id", "Candidat_Id"}, {"id_competence", "Id_Competence"},
        {"id_temps", "Annee"}, {"score", "Score"}, {"est_impute", "Est_Impute"},
        {"methode_imputation", "Methode_Imputation"}, {"score_confiance", "Score_Confiance"}
    })
in
    Renomme
```

Répéter le même schéma pour `dim_candidat`, `dim_competence`, `dim_temps`,
`dim_etablissement`, `dim_geographie` et `fait_connectivite_etab` (adapter les
noms de colonnes aux mesures DAX). Les CSV sont encodés UTF-8 (code page 65001).

## 6. Pages décisionnelles recommandées (4 profils)

| Page | Profil | Visuels clés | Filtres |
|---|---|---|---|
| Vue nationale | Responsable national | Cartes Nb_Candidats, Score_Moyen_Global, histogramme Distribution_Scores_Candidats, barres par compétence, évolution connectivité par année | Année (2018), Compétence |
| Expert pédagogique | Expert pédagogique | Score_Moyen_Competence par compétence (tri), Taux_Score_Nul_Par_Competence, Meilleure/Plus faible compétence, matrice compétence × indicateur | Compétence |
| Transformation numérique | Responsable numérique | Taux_Bonne_Connectivite par macro-région, top gouvernorats publiés, Nb connectés / non connectés, Taux_Couverture_4G, Badge_Fiabilite_Imputation | Macro-région, État |
| Mon établissement (RLS) | Directeur | Profil_Connectivite_Etablissement, Nb_Etablissements_Meme_Profil, jauge de fiabilité d'imputation | Établissement (RLS force le sien) |

Bandeau permanent : **Badge_Fiabilite_Imputation** (vert < 5 %, orange 5–15 %, alerte > 15 %)
et mention « Données pseudonymisées — k ≥ 5 — aucun nom réel ».
Masquer explicitement les KPI non disponibles (Score_Etablissement, Lien_Connectivite_Performance,
Performances_Par_Exercice, Sous_Competences_Raisonnement_Scientifique) avec une note
« donnée absente du fichier source ».
