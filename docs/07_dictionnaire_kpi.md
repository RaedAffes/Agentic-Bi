# Livrable — Dictionnaire des KPI et mesures DAX (BR5)

Source unique de vérité : `outputs/kpi_dictionary.json`, `outputs/kpi_reference.json`
et la base RAG (`rag.semantique`). Les mesures Power BI sont dans
`powerbi/DAX_mesures.dax`.

## 1. Définitions canoniques

- **Score moyen** = `AVERAGE(Fait_Score_Competence[Score])` au grain
  **candidat × compétence × campagne (2018)**. Aucun autre calcul n'est autorisé
  (pas de moyenne de moyennes pondérée différente).
- **Score candidat** = moyenne arithmétique des compétences observées du candidat
  (`Dim_Candidat[Score_Candidat]`).
- **Dernière observation** = ligne de `fait_connectivite_etab` avec
  `est_derniere_observation = TRUE` (une par établissement, année la plus récente).
- **Taux de bonne connectivité** = part des établissements (`COUNT(DISTINCT ecole_id)`)
  dont `etat_connectivite = 'bonne'` à la dernière observation, groupes < 5 masqués.
- **Taux d'imputation** = part des lignes de `fait_connectivite_etab` avec
  `est_impute = TRUE` (9 / 191 = 4,71 %).

## 2. KPI disponibles

| ID | KPI | Profils | Définition | Formule SQL de référence | Valeur 2018 (référence) |
|---|---|---|---|---|---|
| K01 | `Nb_Candidats_Evalues` | National | Candidats distincts | `COUNT(DISTINCT candidat_id)` sur `dim_candidat` | **6 902** |
| K02 | `Score_Moyen_Global` | National, Expert | Moyenne de tous les scores de compétence | `AVG(score)` sur `fait_score_competence` | **44,8523** |
| K03 | `Score_Moyen_Par_Competence` | National, Expert | Score moyen par compétence | `AVG(score) GROUP BY id_competence` | voir §3 |
| K04 | `Meilleure_Competence` | Expert | Compétence au score moyen maximal | `ARGMAX(AVG(score))` | **Recursive** (65,2588) |
| K05 | `Competence_Plus_Faible` | Expert | Compétence au score moyen minimal | `ARGMIN(AVG(score))` | **Decomposition** (25,9538) |
| K06 | `Taux_Score_Nul_Par_Competence` | Expert | Part des observations à score 0 | `SUM(CASE WHEN score=0 THEN 1 ELSE 0 END)/COUNT(score)` | voir §3 |
| K07 | `Distribution_Scores_Candidats` | National | Répartition des candidats par tranche de score individuel | `CASE` sur `dim_candidat.score_candidat` | 00-24 : 942 · 25-49 : 3 424 · 50-74 : 2 072 · 75-99 : 448 · 100-124 : 16 |
| K08 | `Nb_Etablissements` | National, Numérique, Directeur | Établissements distincts pseudonymisés | `COUNT(DISTINCT ecole_id)` sur `dim_etablissement` | **186** |
| K09 | `Nb_Etablissements_Connectes` | Numérique | Drapeau connexion = `connecté` (dernière obs.) | `COUNT(DISTINCT ecole_id) WHERE est_derniere_observation AND connexion_statut='connecté'` | **45** |
| K10 | `Nb_Etablissements_Non_Connectes` | Numérique | Drapeau connexion = `non connecté` (dernière obs.) | idem avec `'non connecté'` | **141** |
| K11 | `Taux_Bonne_Connectivite` | Numérique, National | Part `etat_connectivite='bonne'` (dernière obs.) | `AVG(CASE WHEN etat_connectivite='bonne' THEN 1 ELSE 0 END) WHERE est_derniere_observation` | **74,19 %** (138/186) |
| K12 | `Taux_Couverture_4G` | Numérique | Part `reseau_4g=TRUE` (dernière obs.) | `AVG(CASE WHEN reseau_4g THEN 1 ELSE 0 END)` | **63,44 %** |
| K13 | `Taux_Bonne_Connectivite_Par_Region` | Numérique, National, Directeur | Taux par macro-région / gouvernorat publié | `GROUP BY ... HAVING COUNT(DISTINCT ecole_id) >= 5` | voir `outputs/kpi_reference.json` |
| K14 | `Taux_Imputation` | Transverse (BR8) | Part des lignes imputées | `AVG(CASE WHEN est_impute THEN 1 ELSE 0 END)` | **4,71 %** (9/191) — badge vert |
| K15 | `Profil_Connectivite_Etablissement` | Directeur | État le plus récent de son établissement (RLS) | `WHERE ecole_id = @ecole_id AND est_derniere_observation` | 1 ligne (RLS) |
| K16 | `Nb_Etablissements_Meme_Profil` | Directeur | Établissements du même état, si k ≥ 5 | `GROUP BY etat_connectivite HAVING COUNT(DISTINCT ecole_id) >= 5` | bonne : 138 · mauvaise : 48 |
| K17 | `Taux_Bonne_Connectivite_Par_Annee` | National, Numérique | Évolution descriptive 2016 / 2017 | `GROUP BY annee HAVING COUNT(DISTINCT ecole_id) >= 5` | 2016 : 87,88 % (66) · 2017 : 67,20 % (125) |

## 3. Scores par compétence et taux de score nul

| Compétence | Code | Score moyen | Taux de score nul |
|---|---|---|---|
| Recursive | `recursive` | 65,2588 | 1,10 % |
| Evaluating | `evaluating` | 58,3969 | 0,68 % |
| Reformulating problem | `reformulating_problem` | 53,8646 | 5,80 % |
| Data management - Processing | `data_processing` | 53,4552 | 0,99 % |
| Hypothesis generation | `hypothesis_generation` | 49,1404 | 1,71 % |
| Data management - Representation | `data_representation` | 36,1116 | 3,01 % |
| Heuristic reasoning | `heuristic_reasoning` | 30,9554 | 1,38 % |
| Abstraction and modeling | `abstraction_and_modeling` | 30,5333 | 4,62 % |
| Decomposition | `decomposition` | 25,9538 | 8,01 % |

(3 cellules NULL issues d'un candidat hors plage, non imputées ; n = 6 901 ou 6 902 selon la compétence.)

## 4. KPI non disponibles (assumés, non inventés)

| ID | KPI | Profil | Raison |
|---|---|---|---|
| K18 | `Score_Etablissement` / écart vs pairs | Directeur | Aucune colonne établissement dans le fichier de scores fourni |
| K19 | `Lien_Connectivite_Performance` | Responsable numérique | Même cause : pas de clé établissement dans les scores |
| K20 | `Performances_Par_Exercice` | Expert | Aucune colonne exercice / tâche |
| K21 | `Sous_Competences_Raisonnement_Scientifique` | Expert | Libellés SR dans l'entête mais aucune colonne numérique SR |
| K22 | `Evolution_Scores_Inter_Campagnes` | National | Une seule campagne de scores (2018) |

Ces KPI sont déclarés « non disponibles » dans le RAG, le dictionnaire et Power BI.

## 5. Vérifications manuelles (BR5)

| Vérification | Valeur SQL | Valeur manuelle | Statut |
|---|---|---|---|
| K01 Nb candidats | 6 902 | 6 902 (comptage lignes distinctes Silver) | OK |
| K02 Score moyen global | 44,8523 | 44,8523 (moyenne numpy 6 902 × 9, NULL ignorés) | OK |
| K02 Cas calculé à la main (2 candidats) | 41,5833 | 41,5833 (somme des 18 scores / 18) | OK |
| K08 Nb établissements | 186 | 186 (pseudonymes distincts Silver) | OK |
| K11 Taux bonne connectivité | 0,7419 | 0,7419 (dernière obs. par établissement) | OK |
| K14 Taux imputation | 0,0471 | 0,0471 (9/191 lignes `est_impute`) | OK |
| K07 Distribution | 6 902 | 6 902 (somme des tranches = nb candidats) | OK |

## 6. Mesures DAX livrées (`powerbi/DAX_mesures.dax`)

`Nb_Candidats`, `Nb_Observations_Scores`, `Score_Moyen_Global`,
`Distribution_Scores_Candidats`, `Nb_Competences`, `Score_Moyen_Competence`,
`Taux_Score_Nul_Par_Competence`, `Meilleure_Competence`, `Competence_Plus_Faible`,
`Nb_Etablissements`, `Nb_Etablissements_Securise`, `Nb_Etablissements_Connectes`,
`Nb_Etablissements_Non_Connectes`, `Taux_Bonne_Connectivite`, `Taux_Couverture_4G`,
`Taux_Imputation`, `Badge_Fiabilite_Imputation`, `Profil_Connectivite_Etablissement`,
`Nb_Etablissements_Meme_Profil`.

Chaque mesure au niveau établissement retourne `BLANK()` si le nombre
d'établissements du visuel est < 5.
