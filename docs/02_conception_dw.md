# Livrable 2 — Conception du Data Warehouse

## 1. Architecture Lakehouse

```
SOURCES BRUTES (zone protégée, noms réels)
   ├─ score_par_competence.csv (6 902 x 10)
   └─ connectivite_etablissements.csv (196 x 9)
                │
                ▼  SAS protégé (déterministe, hors IA)
   normalisation → TF-IDF/cosinus → HMAC-SHA256 → pseudonymes
                │
                ▼
BRONZE (Delta)              scores_bronze, connectivite_bronze, reconciliation
                │ A1 (ingestion fidèle, métadonnées, hash ligne)
                ▼
SILVER PROPRE (Delta)       scores_propres, connectivite_propre, anomalies
                │ A2 (règles, normalisation, règle BR3, déduplication)
                ▼
SILVER IMPUTÉ (Delta)       scores_imputes, connectivite_imputee (+ traces)
                │ A3 (Scénario A, H2, imputation catégorielle uniquement)
                ▼
GOLD (Delta)                dimensions + faits + KPI certifiés → Power BI
                │ A4 (gold_staging puis H3)
                ▼
RAG / MÉMOIRE / AUDIT       rag.semantique, memory.erreurs, audit.journal, meta.*
```

**Justification** : le modèle en étoile est optimal pour quatre profils de
décideurs car il offre un seul point de vérité par KPI, des jointures simples
compatibles Power BI et une séparation claire entre faits mesurables et axes
d'analyse. Les dimensions sont dénormalisées et les définitions KPI sont
centralisées dans la base sémantique RAG.

## 2. Tables Gold

### Dimensions

| Table | Grain | Colonnes principales | Remarques |
|---|---|---|---|
| `dim_competence` | 1 ligne par compétence CT | `id_competence`, `code`, `libelle`, `famille`, `ordre`, `mesuree` | 9 compétences de pensée informatique |
| `dim_temps` | 1 ligne par année | `id_temps`, `annee`, `libelle`, `type` | 2016, 2017 (connectivité), 2018 (scores) |
| `dim_candidat` | 1 ligne par candidat | `candidat_id` (CAND_XXXXXX), `id_temps`, `score_candidat`, `tranche_score`, `id_notation_scientifique`, `valeur_hors_plage`, `est_impute` | Score candidat = moyenne de ses 9 compétences |
| `dim_geographie` | 1 ligne par (pays, macro-région, gouvernorat, localité) | `id_geo`, `pays`, `macro_region`, `gouvernorat`, `localite`, `gouvernorat_publie`, `niveau_generalisation` | k-anonymat : gouvernorat → macro-région → Tunisie si effectif < 5 |
| `dim_etablissement` | 1 ligne par établissement | `ecole_id` (ECOLE_XXXX), `id_geo` (dernière obs.), `annee_premiere`, `annee_derniere`, `nb_annees_observees`, `etat_connectivite_recent`, `taille` | Aucun nom réel ; taille non renseignée dans la source |

### Faits

| Table | Grain | Mesures / colonnes | Volume |
|---|---|---|---|
| `fait_score_competence` | candidat × compétence × campagne | `score`, `est_impute`, `methode_imputation`, `score_confiance` | 6 902 × 9 = **62 118** lignes (3 scores NULL) |
| `fait_connectivite_etab` | établissement × année | `connexion_statut`, `couverture_internet`, `reseau_4g`, `qualification`, `etat_connectivite`, `est_impute`, `methode_imputation`, `score_confiance`, `connectivite_source_incoherente`, `est_derniere_observation` | **191** lignes (186 établissements) |

**Non créés volontairement** : `dim_exercice`, `fait_resultat_exercice`, dimensions
équipe et sous-compétences SR — aucune donnée source correspondante.

## 3. Mapping source → cible

| Source | Colonne source | Transformation | Cible |
|---|---|---|---|
| Scores | `id_candidat` | pseudonymisation HMAC (SAS) | `candidat_id` |
| Scores | `Reformulating problem` … `Data management-Representation` | typage double, plage [0; 200], négatifs → NULL | `fait_score_competence.score` via `dim_competence.code` |
| Scores | `id_candidat` (format `E+`) | drapeau | `dim_candidat.id_notation_scientifique` |
| Scores | (absent) | non inventé | `dim_exercice` non créée |
| Connectivité | `Etablissement` | normalisation + TF-IDF + HMAC (SAS) | `ecole_id` |
| Connectivité | `Region_etablissement` | nettoyage casse | `dim_geographie.localite` |
| Connectivité | `Gouvernorat` | accents/typos (`mnastir`→`monastir`, `mednine`→`medenine`, `kef`→`le kef`, `matmata`→`gabes`) | `dim_geographie.gouvernorat` + `macro_region` |
| Connectivité | `Pays` | `Tunis`/`Tunise` → `Tunisie` | `dim_geographie.pays` |
| Connectivité | `Year` | entier | `fait_connectivite_etab.id_temps` |
| Connectivité | `Connexion de l'etablissement` | `connecté` / `non connecté` (vide = non connecté, convention H1) | `connexion_statut` |
| Connectivité | `couverture d'internet` | correction `EDG`→`EDGE`, normalisation | `couverture_internet`, `reseau_4g` (contient 4G) |
| Connectivité | `Qualification` | `rurale`→`rural`, `urbaine`→`urbain` | `qualification` |
| Connectivité | `Connectivité` (source) | ignorée (0/1 + 0.6025 incohérents), recalcul | `etat_connectivite` = règle BR3 |

## 4. Règle métier de connectivité (BR3)

```
SI connexion_statut = 'connecté'                 → etat_connectivite = 'bonne'
SINON SI couverture_internet contient '4G'       → etat_connectivite = 'bonne'
SINON                                            → etat_connectivite = 'mauvaise'
```

- Interprétation documentée : la « qualification du réseau 4G » est portée par la
  colonne `couverture d'internet` (la colonne `Qualification` contient le milieu
  rural/urbain). Les valeurs composées (`3G/4G`, `4G/2G`, `4G/3G`) sont traitées
  comme « 4G disponible ».
- L'absence de drapeau de connexion (140 lignes) est interprétée comme
  « non connecté » (convention validée à H1, tracée `connexion_source_vide = 1`).
- 9 lignes sans couverture ni qualification sont laissées NULL en Silver propre,
  puis imputées en A3 après H2 (mode global pour les deux colonnes) et l'état recalculé.
- Résultat : **191/191** lignes conformes ; 9 lignes imputées (4,71 %) ;
  dernière observation : 138 « bonne » (74,19 %) et 48 « mauvaise » (25,81 %).

## 5. Règles de qualité

| Règle | Traitement | Traçabilité |
|---|---|---|
| Identifiant candidat en notation scientifique | conservé texte, pseudonymisé | `id_notation_scientifique` |
| Score < 0 ou > 200 | mis à NULL, non imputé | `valeur_hors_plage` + anomalies |
| Pays mal orthographié | normalisé `Tunisie` | `pays_corrige` |
| Gouvernorat accentué / typo | normalisé | `gouvernorat_corrige` |
| Qualification `rurale` / `urbaine` | normalisé `rural` / `urbain` | `qualification_corrigee` |
| Couverture `EDG` | corrigé `EDGE` | `couverture_corrigee` |
| Connexion vide | convention « non connecté » | `connexion_source_vide` |
| Colonne Connectivité source incohérente | ignorée, recalcul BR3 | `connectivite_source_incoherente` |
| Doublons après rapprochement TF-IDF | dédupliqués sur (ecole_id, annee), attributs par mode | anomalies + `nb_lignes_fusionnees` |
| Couverture / qualification manquantes | imputées en A3 (mode global, stratégie retenue par l'expérience) | `est_impute`, `methode_imputation`, `score_confiance` |

Contrôles d'intégrité Gold : unicité des clés de fait, toutes les géographies
résolues, aucun nom réel, k ≥ 5 sur tous les groupes publiés.

## 6. k-anonymat et généralisation

- `dim_geographie.gouvernorat_publie` = gouvernorat si le groupe a ≥ 5 établissements ;
  sinon macro-région si ≥ 5 ; sinon `Tunisie` (deuxième passe pour les groupes
  macro-région résiduels < 5).
- `gouvernorat` brut reste dans la table Gold (accès technique restreint) mais
  l'axe publié dans Power BI est `gouvernorat_publie`. A5 ne peut pas grouper
  sur le gouvernorat brut sans `HAVING COUNT(DISTINCT ecole_id) >= 5`.
- Les mesures DAX retournent `BLANK()` si le nombre d'établissements du visuel < 5.

## 7. Dictionnaire des données (extrait)

`dim_candidat` : clé `candidat_id`, `score_candidat` DOUBLE, `tranche_score` texte
(`00-24`, `25-49`, `50-74`, `75-99`, `100-124`, `125-149`, `150+`).
`fait_connectivite_etab` : `reseau_4g` BOOLEAN, `etat_connectivite` texte
(`bonne`/`mauvaise`), `est_derniere_observation` BOOLEAN (1 ligne par établissement).
Le dictionnaire complet est dans `outputs/kpi_dictionary.json`, `docs/07_dictionnaire_kpi.md`
et la base RAG (`rag.semantique`, 32 entrées).
