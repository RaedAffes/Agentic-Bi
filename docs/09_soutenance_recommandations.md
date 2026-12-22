# Livrable 5 — Soutenance, difficultés et recommandations

## 1. Plan de soutenance suggéré (15–20 min)

1. **Contexte et problématique** (2 min) : deux sources hétérogènes, 4 décideurs,
   exigence d'automatisation par agents avec humain en boucle.
2. **Architecture MAS** (3 min) : schéma de `docs/03_architecture_MAS.md` ;
   7 agents + orchestrateur déterministe ; frontière Zero-Knowledge ; 3 composants
   partagés (RAG, mémoire validée, garde-fou AST) ; portes H1–H4/HM.
3. **Chaîne Lakehouse** (3 min) : Bronze → Silver → Gold ; règle BR3 recalculée
   (colonne source corrompue) ; k-anonymat ; dictionnaire KPI unique.
4. **Démonstration** (4 min) :
   - `python -m agentic_bi run --auto-approve` (ou `status`) ;
   - reprise après panne (`--inject-failure A2_qualite` puis `resume`) ;
   - benchmark NL-to-SQL 12/12 et refus « vrai nom de ECOLE_0042 » ;
   - scan anti-fuite 0 occurrence et chaîne d'audit valide.
5. **Scénario A** (2 min) : KNN vs moyenne/médiane (RMSE, variance, KS), décision
   de ne jamais imputer un score individuel, badge 4,71 %.
6. **Scénario B** (2 min) : TF-IDF avant HMAC, HMAC vs jetons, RLS, k ≥ 5,
   tests de contournement.
7. **Résultats et recommandations** (2 min).
8. **Limites et réponses aux questions** (2 min).

## 2. Résultats clés à afficher

### Scores (campagne 2018)
- **6 902 candidats**, **44,8523** de score moyen global (échelle pondérée observée 0–171).
- Compétences les mieux maîtrisées : **Recursive (65,26)**, Evaluating (58,40),
  Reformulating problem (53,86).
- Compétences les plus faibles : **Decomposition (25,95)**, Abstraction and modeling
  (30,53), Heuristic reasoning (30,96).
- Taux de scores nuls le plus élevé : Decomposition (8,01 %).
- Distribution : 50 % des candidats entre 25 et 49 ; 942 entre 0 et 24 ; 16 seulement ≥ 100.

### Connectivité (dernière observation, 186 établissements)
- **138 « bonne » (74,19 %)** vs 48 « mauvaise » (25,81 %).
- 45 établissements avec drapeau « connecté », 141 non connectés ;
  **63,44 %** ont une couverture 4G.
- Taux de bonne connectivité le plus élevé (groupes k ≥ 5) : Sousse 100 %,
  Ben Arous 100 %, Tunis 92,31 %, Sfax 89,66 %, Monastir 84 %.
- Les plus faibles : Sud-Ouest (groupe généralisé) 20 %, Sud-Est 37,5 %,
  Sidi Bouzid 50 %, Bizerte 50 %.
- Évolution descriptive : 87,88 % en 2016 (66 établissements) vs 67,20 % en 2017
  (125 établissements) — panneaux différents, à interpréter avec prudence.
- Imputation : 9 lignes sur 191 (4,71 %), badge vert ; impact +1,27 point sur le
  taux de bonne connectivité (mode global retenu pour couverture et qualification).

## 3. Difficultés rencontrées (à raconter honnêtement)

1. **Données réelles sales** : identifiants en notation scientifique, pays et
   gouvernorats mal orthographiés, `rurale`, `EDG`, colonne `Connectivité`
   incohérente (0/1 + 0,6025), doublons après rapprochement.
2. **Ambiguïté « qualification du réseau 4G »** : la colonne `Qualification`
   contient le milieu rural/urbain ; le 4G est dans la couverture. Choix
   documenté et validé à H1.
3. **Absence de clé établissement dans les scores** : KPI Directeur/Exercice/SR
   non calculables. Choix : ne rien inventer, déclarer les KPI non disponibles,
   préparer le SAS pour un fichier complet.
4. **k-anonymat** : la généralisation naïve gouvernorat → macro-région laissait
   un groupe résiduel de 4 établissements ; corrigé par une deuxième passe vers
   « Tunisie » et vérifié par test.
5. **Sécurité opérationnelle** : un exemple de noms réels s'était glissé dans une
   note de mémoire ; le scan anti-fuite l'a détecté et la note a été reformulée.
   C'est la démonstration que le contrôle fonctionne.
6. **Robustesse du benchmark** : une formulation a d'abord été mal classée par
   A5 (mot-clé trop général) ; corrigé, 12/12.

## 4. Recommandations aux décideurs

- **Expert pédagogique** : prioriser **Decomposition**, **Abstraction and
  modeling** et **Heuristic reasoning**, qui cumulent les scores moyens les plus
  faibles et les taux de zéros élevés. Décomposer ces compétences en activités
  courtes et évaluer leur progression lors d'une prochaine campagne.
- **Responsable de la transformation numérique** : cibler les régions
  **Sud-Ouest / Sud-Est** et les établissements sans 4G ni drapeau de connexion ;
  mettre à jour la couverture réseau avant la prochaine campagne pour réduire les
  9 imputations et améliorer la fiabilité des KPI.
- **Responsable national** : suivre de façon permanente le score moyen par
  compétence et la distribution (pic 25–49) ; demander le fichier complet des
  scores (établissement, exercice, équipe, sous-compétences SR) pour débloquer
  le classement des établissements et l'analyse connectivité-performance.
- **Gouvernance** : garder les portes humaines H1/H2/H3/HM, revoir la mémoire
  d'erreurs à chaque campagne, vérifier le badge d'imputation dans Power BI,
  conserver k ≥ 5 et la pseudonymisation (RGPD / loi 2004-63 à vérifier).
- **Power BI** : ouvrir le PBIP produit par A7 dans Power BI Desktop, vérifier
  les KPI, configurer/tester la RLS et publier manuellement ; ne pas afficher
  les KPI non disponibles.

## 5. Ce qui reste à faire côté équipe (après remise des clés)

1. Exécuter les notebooks Databricks dans le workspace (Secret Scope + job).
2. Ouvrir le PBIP généré par A7 dans Power BI Desktop, tester « Afficher
   comme » (RLS), puis publier manuellement.
3. Revalider les portes avec les vrais validateurs humains (retirer
   `--auto-approve`) et, si demandé, activer un LLM via `.env` pour les notes et
   A5 (le garde-fou AST et les tests restent identiques).
4. Fournir le fichier complet des scores pour activer les KPI verrouillés.
