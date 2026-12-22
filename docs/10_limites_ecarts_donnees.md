# Limites connues et écarts de données

## 1. Écarts entre le plan et la réalité des données fournies

| Élément du plan | Réalité du fichier fourni | Décision tracée |
|---|---|---|
| Jointure scores ↔ connectivité par établissement | `score_par_competence.csv` = `id_candidat` + 9 compétences uniquement | Aucune jointure inventée ; statut SAS `jointure_score_connectivite_non_executable` ; SAS prêt si colonne `Etablissement` ; test TF-IDF sur variantes |
| `Fait_Resultat_Exercice` / `Dim_Exercice` | Aucune colonne exercice / tâche | Non créées ; KPI `Performances_Par_Exercice` non disponible |
| Sous-compétences de raisonnement scientifique | Libellés présents dans 2 lignes d'entête, aucune colonne numérique SR | KPI SR non disponible ; dimension compétence limitée aux 9 compétences CT mesurées |
| Équipes / candidats | Aucun identifiant d'équipe | `Nb_Equipes` non calculé ; `dim_candidat` au grain candidat |
| Taille / effectif des établissements | Non fournie | `dim_etablissement.taille = 'non_renseignee'` ; pas de comparaison « établissements similaires » par taille |
| Campagnes de scores multiples | Une seule campagne (2018, indiquée par le sujet) | KPI évolution des scores non disponible ; connectivité 2016–2017 seulement |
| « Qualification du réseau 4G » | Colonne `Qualification` = rural/urbain ; le 4G est dans `couverture d'internet` | Règle BR3 appliquée à la couverture contenant 4G ; validée H1 |
| `Dim_Geographie` région / gouvernorat | `Region_etablissement` = localité/délégation (64 valeurs), `Gouvernorat` = région (26 valeurs brutes) | `localite` = Region_etablissement normalisée ; `gouvernorat` = Gouvernorat normalisé ; `macro_region` ajoutée ; k ≥ 5 sur `gouvernorat_publie` |

## 2. Anomalies de données traitées (chiffrées)

| Source | Colonne | Anomalie | Lignes | Traitement |
|---|---|---|---|---|
| Scores | `id_candidat` | notation scientifique (`E+`) | 17 | texte + drapeau, pseudonymisé |
| Scores | 9 compétences | 3 valeurs négatives (1 candidat) | 3 valeurs | NULL, `valeur_hors_plage`, non imputé |
| Connectivité | `Pays` | `Tunis` / `Tunise` | 5 | normalisé `Tunisie` |
| Connectivité | `Gouvernorat` | accents / typos | 6 après dédup (valeurs brutes : `béja`, `mnastir`, `mednine`, `kef`, `matmata`, `kébili`, `gabès`) | normalisation |
| Connectivité | `Qualification` | `rurale` | 9 | `rural` |
| Connectivité | `couverture d'internet` | `EDG` | 6 | `EDGE` |
| Connectivité | `couverture d'internet` | manquante | 9 | NULL en Silver propre, imputée en A3 (mode global) |
| Connectivité | `Qualification` | manquante | 9 | NULL en Silver propre, imputée en A3 (mode global) |
| Connectivité | `Connexion…` | vide | 140 | convention H1 : « non connecté », tracée |
| Connectivité | `Connectivité` (source) | incohérente vs règle (18 lignes, dont une valeur 0,6025) | 18 | colonne ignorée, état recalculé |
| Connectivité | `ecole_id + annee` | doublons après rapprochement | 5 | dédupliqués par mode, conflits tracés |

Réconciliation : connectivité 196 → 196 en Bronze → 191 en Silver (5 doublons
résolus) ; scores 6 902 → 6 902 à chaque couche.

## 3. Limites méthodologiques

1. **Échantillon catégoriel petit** (182 lignes complètes, test 55 lignes) : les
   métriques d'imputation catégorielle (exactitude/F1) sont bruitées ; la
   stratégie retenue (mode global pour la couverture et la qualification) est un
   choix parmi des écarts faibles, à revalider avec plus de données. Le rapport
   Scénario A affiche les effectifs réels.
2. **Scores pondérés** : les valeurs dépassent 100 (max observé 171,1) ; la plage
   valide [0 ; 200] est une règle de plausibilité validée à H1, pas une échelle
   officielle documentée dans la source.
3. **Évolution 2016→2017** : les panneaux d'établissements diffèrent (66 vs 125) ;
   l'évolution est descriptive et ne démontre pas une tendance longitudinale.
4. **Absence de test de significativité** sur les écarts de performance : les
   recommandations sont descriptives.
5. **Mode hors-ligne par défaut** : les notes des agents et A5 sont produits par
   des gabarits déterministes ; avec une clé LLM, les prompts sont envoyés
   pseudonymisés et le SQL candidat reste soumis au garde-fou AST. Aucun run LLM
   réel n'a été exécuté faute de clé (voir README §4).
6. **Notebooks Databricks** : fournis comme miroir de déploiement, compilés
   syntaxiquement (`py_compile`) mais non exécutés dans un workspace Databricks
   faute d'accès ; la logique équivalente est exécutée et testée localement.
7. **Power BI** : A7 génère un projet PBIP depuis les exports Gold. Il n'a pas
   été ouvert/actualisé dans Power BI Desktop dans cet environnement ; le
   `.pbix`, la validation visuelle, le test RLS et la publication Service ne
   sont donc pas vérifiés et restent manuels. Les notebooks Databricks
   nécessitent le téléchargement local des CSV avant A7.

## 4. Risques résiduels et mitigation

| Risque | Mitigation en place |
|---|---|
| Ré-identification d'un petit groupe | k ≥ 5 (dimension, DAX, AST), généralisation géographique, RLS |
| Fuite de nom réel dans une sortie | Scan anti-fuite côté protégé, 0 toléré, test de détection |
| SQL malveillant ou hors périmètre | Garde-fou AST avant exécution, tests 8 requêtes |
| Corruption silencieuse des données | Anomalies chiffrées, flags de traçabilité, réconciliation |
| Panne en cours de chaîne | Checkpoints, lots idempotents, reprise testée |
| Dérive entre campagnes | Mémoire d'erreurs validée réutilisée au replay ; agent Data Drift recommandé |
| Secret HMAC exposé | Secret Scope / coffre gitignored, rotation documentée |
