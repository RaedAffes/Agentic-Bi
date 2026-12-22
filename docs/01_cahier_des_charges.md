# Livrable 1 — Cahier des charges décisionnel

## 1. Contexte et problématique

Une institution éducative participe à la campagne d'évaluation BEBRAS / CASTOR 2018.
Les données sont dispersées dans deux sources hétérogènes :

1. **Scores par compétence** (`score_par_competence.csv`) : 6 902 candidats, 9 compétences
   de pensée informatique, identifiants candidats (dont 17 en notation scientifique —
   anomalie tracée).
2. **Connectivité des établissements** (`connectivite_etablissements.csv`) : 196 lignes,
   196 libellés bruts, 186 établissements uniques après rapprochement, années 2016–2017,
   région, pays, gouvernorat, connexion, couverture Internet, qualification (milieu),
   colonne « Connectivité » source corrompue.

**Problématique** : construire une chaîne décisionnelle fiable, gouvernée et traçable
qui transforme ces sources en un modèle dimensionnel unique, réponde aux besoins de
quatre profils de décideurs, et automatise chaque étape avec des agents IA **sans
laisser l'IA décider seule** (humain en boucle, aucune donnée nominative exposée).

**Contrainte de données majeure** : le fichier de scores fourni ne contient aucune
colonne établissement, exercice, équipe ni sous-compétence de raisonnement scientifique.
Les KPI qui en dépendent sont déclarés non disponibles ; aucune jointure ni valeur
n'est inventée.

## 2. Décideurs et besoins informationnels

| Profil | Besoins principaux | KPI / vues livrés | Limite assumée |
|---|---|---|---|
| **Responsable national de l'éducation** | Performance globale, comparaison des régions, établissements à accompagner, évolution inter-campagnes | Nb candidats, score moyen global, distribution des scores, scores par compétence, taux de bonne connectivité par région et par année | Évolution des scores inter-campagnes non disponible (une seule campagne 2018) ; pas de classement nominatif (pseudonymes + k ≥ 5) |
| **Directeur d'établissement** | Se comparer à des établissements similaires, repérer les compétences à améliorer | Profil de connectivité de son établissement (RLS), nombre d'établissements du même profil (k ≥ 5), compétences nationales de référence | Score de l'établissement et écart vs pairs non disponibles (pas de clé établissement dans les scores) |
| **Expert pédagogique** | Performance par exercice, par compétence de pensée informatique, par sous-compétence de raisonnement scientifique | 9 compétences CT : score moyen, taux de score nul, meilleure/plus faible compétence | Exercices et sous-compétences SR non disponibles (colonnes absentes) |
| **Responsable de la transformation numérique** | Connectivité des établissements et lien avec les performances | Nb connectés / non connectés, taux de bonne connectivité (règle BR3), taux de couverture 4G, taux par macro-région / gouvernorat publié, taux d'imputation | Lien connectivité–performance non disponible (pas de clé établissement dans les scores) |

## 3. Business Requirements (rappel et couverture)

| ID | Exigence métier | Preuve livrée |
|---|---|---|
| BR1 | Intégrer deux sources hétérogènes sans perte ni doublon | Réconciliation Bronze : 196 → 196 et 6 902 → 6 902, écart 0 ; 5 doublons d'établissement résolus en Silver |
| BR2 | Données fiables : manquants, doublons, hors plage, orthographes | 11 types d'anomalies chiffrés, colonnes de traçabilité (`*_corrige`, `valeur_hors_plage`, `est_impute`, `methode_imputation`, `score_confiance`) |
| BR3 | Dériver l'état de connectivité (bonne / mauvaise) | Règle métier codée et testée, **100 %** des 191 lignes conformes |
| BR4 | Modèle dimensionnel pour les 4 décideurs | Étoile Gold : 5 dimensions + 2 faits, grains documentés |
| BR5 | KPI uniques et cohérents | Dictionnaire KPI + définitions canoniques dans le RAG + 7 vérifications manuelles SQL/calcul indépendant |
| BR6 | Questions en langage naturel sur le Gold | 12 questions, 4 profils, **12/12 correctes**, garde-fou AST |
| BR7 | Rejouer la chaîne sur nouvelle campagne | `python -m agentic_bi replay` : KPI identiques, 10 corrections mémoire réutilisées |
| BR8 | Mesurer l'impact des données imputées | Scénario A (5/15/30 %, 3 méthodes) + colonnes de trace + badge Power BI |

## 4. Exigences transverses

| ID | Exigence | Réponse apportée |
|---|---|---|
| ET1 | Anonymisation / pseudonymisation | Frontière Zero-Knowledge : SAS protégé (noms réels) → zone agents (ECOLE_XXXX, CAND_XXXXXX). 0 fuite au scan. |
| ET2 | Moindre privilège | Permissions déclarées et cloisonnées par agent ; A5 lecture seule Gold/RAG, A6 lecture seule métier et A7 lecture seule sur les exports. |
| ET3 | Traçabilité | Journal d'audit append-only chaîné par hash : `agent_id`, `version_prompt`, hashes entrée/sortie, validateur humain. |
| ET4 | Reprise sur erreur | Checkpoints par étape + lots idempotents A3 ; pannes injectées A2 et A3 mi-lot vérifiées. |
| ET5 | Validation humaine | Portes H1 (schéma), H2 (imputation), H3 (publication Gold/DAX/RAG), HM (mémoire d'erreurs), H4 (ré-identification exceptionnelle). |
| ET6 | Évaluation continue | A6 auditeur indépendant : 14 vérifications, benchmark NL-to-SQL, scan de fuite, Red-Team et contrôle PBIP. |

## 5. Questions décisionnelles

1. Combien de candidats ont été évalués et quel est le score moyen global ?
2. Quelles compétences sont les mieux / les moins maîtrisées ?
3. Quelle est la distribution des scores des candidats ?
4. Combien d'établissements par état de connectivité (dernière observation) ?
5. Quels gouvernorats publiés ont le taux de bonne connectivité le plus élevé ?
6. Comment évolue le taux de bonne connectivité entre 2016 et 2017 ?
7. Quelle part des données de connectivité repose sur des valeurs imputées ?
8. Un établissement donné partage-t-il son profil de connectivité avec au moins 5 autres établissements ?

## 6. Périmètre et choix de modélisation

- **Modèle retenu** : schéma en étoile (faits + dimensions dénormalisées), justifié par
  la simplicité des requêtes analytiques, la compatibilité Power BI et l'unicité des
  définitions KPI (voir Livrable 2).
- **Unité de fait score** : candidat × compétence × campagne (2018).
- **Unité de fait connectivité** : établissement pseudonymisé × année.
- **Sécurité** : toutes les données de la zone agents sont pseudonymisées ; seuil
  k ≥ 5 appliqué dans la dimension géographie, les mesures DAX et le garde-fou SQL.
- **Données non disponibles** : assumées et affichées comme telles (pas de valeur inventée).
