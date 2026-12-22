# Réponses aux questions de réflexion (Activités 1 à 5)

## Activité 1 — Conception du MAS

**Un orchestrateur est-il un agent comme les autres ? Quelles sont ses permissions ?**
Non : c'est un graphe LangGraph déterministe (DAG). Il lit uniquement les
métadonnées d'état et les décisions humaines ; il n'a aucun droit de lecture sur
les données métier (Bronze/Silver/Gold) ni sur le coffre ou la clé HMAC. Ses
permissions : écrire `meta.*` (étapes, portes, injections, lots) et déclencher
les étapes. Il ne décide pas, il exécute l'ordre et s'arrête aux portes.

**Qui contrôle la qualité du travail de chaque agent ? Comment éviter l'auto-validation ?**
A6, agent auditeur indépendant, contrôle les sorties d'A1–A5 et A7 (14 vérifications,
benchmark, scan de fuite, Red-Team). Aucun agent ne valide son propre résultat :
A1–A4 sont contrôlés par A6, A5 par le garde-fou AST + le benchmark + A6, A6 par
des tests déterministes (chaîne d'audit recalculée, scan exécuté côté protégé) et
par l'humain (HM). Un échec d'A6 fait échouer le pipeline.

**L'imputation des valeurs manquantes relève-t-elle de l'agent qualité ou d'un agent à part ?**
D'un agent à part (A3), selon les critères : A2 utilise des règles SQL déterministes,
A3 lance des expériences ML (scikit-learn, KNN, KS) avec des modes d'échec et des
outils différents ; une validation humaine H2 doit s'intercaler entre A2 et A3 ;
les permissions diffèrent (A3 écrit le Silver imputé avec traces). Fusionner
ajouterait un contexte contradictoire (règles vs expériences) et supprimerait la
porte H2 utile.

**L'anonymisation doit-elle se faire avant ou après le nettoyage ? Que se passe-t-il pour les jointures si deux orthographes reçoivent deux pseudonymes ?**
Dans notre architecture, la normalisation et le rapprochement TF-IDF se font
**avant** la pseudonymisation, dans le SAS protégé (zone hors IA) : c'est le seul
moyen de rapprocher deux orthographes. Si deux orthographes recevaient deux
pseudonymes, la même école compterait deux fois (faux doublons) et la jointure
serait perdue. Le rapprochement crée une grappe → un pseudonyme unique ; les
attributs divergents sont résolus par mode et tracés.

**Qu'est-ce qui change si le volume est multiplié par 100 ?**
SAS : TF-IDF par blocs avec blocking (gouvernorat + type) et index approximatif,
au lieu d'une matrice 196×196. A1/A2/A4 : PySpark et Delta restent adaptés
(partitionnement par année, Liquid Clustering). A3 : scikit-learn sur driver
devient le goulot → PySpark MLlib (KNN/approx KNN, imputers distribués) ou
échantillonnage stratifié pour l'expérience, cache du train. A5 : cache des
définitions RAG, limitation des tokens, exécution sur SQL Warehouse. Power BI :
agrégats précalculés (tables d'agrégats Gold) et DirectQuery. L'audit et le scan
de fuite doivent être distribués (jointure par hash côté protégé) et le coût
LLM plafonné (réponses mises en cache, pas d'appel LLM pour les calculs).

## Activité 2 — Mise en œuvre

**Quelles erreurs vos agents ont-ils commises (types, encodage, noms de colonnes, règle de connectivité) et comment les avez-vous détectées ?**
- 17 identifiants candidats en notation scientifique (`E+`) : détectés par profilage et test regex, conservés texte + drapeau.
- Colonnes avec espaces / casse hétérogène (`Decomposition `, `hypothesis generation`, `Data management-Representation`) : mapping canonique explicite ; détection par comparaison entêtes source/cible.
- Pays `Tunis` / `Tunise`, gouvernorats accentués ou mal orthographiés (`mnastir`, `mednine`, `kef`, `matmata`) : détectés par comptage des valeurs distinctes.
- Qualification `rurale`, couverture `EDG` : normalisés et tracés.
- Colonne `Connectivité` source incohérente (18 conflits + valeur 0,6025) : détectée par comparaison règle vs colonne source ; recalcul BR3.
- Ambiguïté « qualification du réseau 4G » vs colonne `Qualification` (milieu rural/urbain) : tranchée par les données, documentée à H1.
- 3 scores négatifs chez un candidat : détectés par contrôle de plage, mis à NULL sans imputation.
- 5 doublons (établissement, année) après rapprochement TF-IDF : détectés par contrôle d'unicité, résolus par mode avec traçage des conflits.
- SQL Q12 : un mot-clé trop général (« état de connectivité ») captait l'intention avant la formulation spécifique ; corrigé par choix du mot-clé le plus long. Détecté par le benchmark (1 verdict partiel → 12/12 après correction).
- Chaîne d'audit : `NULL` devenu `NaN` dans DuckDB faussait le hash au premier événement ; corrigé par normalisation `NaN → None` (détecté par `verify-audit`).
- Fuite : un exemple de noms réels figurait dans une note de mémoire d'erreurs ; détecté par le scan anti-fuite (2 occurrences), reformulé en description générique → 0.

**Quelles informations de contexte ont manqué aux agents pour réussir du premier coup ?**
Le dictionnaire de colonnes source et les règles de normalisation (pays,
gouvernorats, qualification), la définition exacte de « 4G » et du vide de
connexion, la présence de la colonne `Connectivité` corrompue, l'absence de
colonnes établissement/exercice/SR dans les scores, le format `E+` des
identifiants. Ces éléments ont été ajoutés à la base RAG et à la mémoire d'erreurs
validée (MEM-001 à MEM-008) pour le replay.

**Comment prouver qu'une mesure DAX générée est correcte ? Quel risque si deux agents calculent différemment le « score moyen » ?**
Preuve : (1) définition canonique unique dans le RAG et le dictionnaire KPI ;
(2) requête SQL de référence et calcul indépendant (numpy/manuel) comparés avec
tolérance (7 vérifications réussies, dont un cas calculé à la main sur 2 candidats) ;
(3) tests d'intégrité Gold ; (4) un seul calcul autorisé (`AVERAGE(score)` sur le
fait score). Si deux agents calculaient différemment (moyenne des scores candidats
vs moyenne pondérée par compétence, ou en incluant/excluant les NULL), les
tableaux de bord nationaux, experts et directeurs afficheraient des chiffres
incohérents, la confiance des décideurs serait perdue et les comparaisons
seraient fausses. Ici les deux calculs coïncident car chaque candidat a ses 9
compétences (3 NULL marginaux documentés).

## Activité 3 — Scénario A (données manquantes)

Résultats détaillés : `docs/scenario_A_resultats.md`.

**Imputer des scores d'élèves est-il légitime ? Dans quels cas mieux vaut-il exclure ou conserver la valeur manquante ?**
Imputer un score **individuel** est discutable : un score mesure une performance
réelle ; une valeur inventée fausse l'évaluation de l'élève. En production, nous
conservons NULL ou excluons l'enregistrement (les 3 valeurs négatives hors plage
sont NULL, non imputées). L'imputation peut se justifier pour des variables
d'environnement (couverture, qualification) ou des analyses agrégées exploratoires,
avec trace et badge. Pour les scores, l'expérience sert à **mesurer l'impact**
(BR8), pas à fabriquer des notes.

**Quel effet la moyenne a-t-elle sur la variance et les corrélations ? Le KNN corrige-t-il ce défaut ?**
La moyenne (et la médiane) remplace les valeurs manquantes par une constante :
la variance diminue mécaniquement (ratio moyen de variance 0,95 à 5 %, 0,85 à
15 %, 0,70 à 30 %) et les corrélations sont atténuées. Le KNN exploite les
compétences observées de l'élève pour prédire la compétence manquante : il
préserve beaucoup mieux la variance (ratio 0,998 / 0,993 / 0,985) et la
distribution (KS poolé 0,018 / 0,018 / 0,021 contre 0,312 / 0,309 / 0,319 pour
la moyenne), avec un RMSE ~4,6–5,1 contre ~24,9–25,4. Oui, le KNN corrige
largement ce défaut, à condition d'être normalisé et sans fuite.

**Pourquoi normaliser les variables avant l'imputation ? Que se passe-t-il avec les variables catégorielles ?**
Les compétences ont des échelles et des dispersions différentes (max observés
~90 à ~171). Sans normalisation (StandardScaler), les variables à grande variance
dominent la distance euclidienne et les voisins ne sont plus pertinents. Pour les
variables catégorielles, la distance de KNN numérique n'a pas de sens : on
encode en one-hot (KNN classifieur) ou on utilise le mode global / conditionnel
par région ; on évite les fausses relations d'ordre entre catégories.

**Est-ce que toutes les techniques peuvent imputer tout type de valeur ?**
Non. Moyenne/médiane/KNN numérique s'appliquent aux variables numériques ; le
mode et le KNN classifieur aux catégorielles ; TF-IDF/cosinus sert au
rapprochement de noms (chaînes), pas à imputer des nombres. Un modèle numérique
ne peut pas prédire une catégorie sans encodage, et imputer un nom textuel
relève du rapprochement d'entités, pas de la moyenne.

**Risque de fuite de données : sur quelles données apprendre les voisins/statistiques ?**
Uniquement sur les données d'entraînement non masquées (split 70/30, seed 42).
Le StandardScaler, les moyennes/médianes, les modes et les voisins KNN sont
appris sur le train ; les cellules masquées du test ne sont jamais utilisées pour
le calcul (évaluation sur ces cellules uniquement). En production, la stratégie
est réapprise sur les lignes complètes avant prédiction des seules valeurs
manquantes.

**Un décideur doit-il savoir qu'un KPI repose sur des données imputées ? Comment le lui montrer ?**
Oui. Chaque ligne porte `est_impute`, `methode_imputation`, `score_confiance` ;
le taux d'imputation est propagé au Gold et affiché dans Power BI par un badge
(vert < 5 %, orange 5–15 %, alerte > 15 %). Ici : 9 / 191 = 4,71 % → badge vert.
L'impact réel sur le taux de bonne connectivité est faible (+1,27 point : 73,08 %
sur les 182 lignes complètes vs 74,35 % sur les 191 lignes après imputation, mode
global retenu pour les deux colonnes) et documenté.

## Activité 4 — Scénario B (sécurité)

Voir `docs/05_scenario_B_securite.md` §8 pour les réponses détaillées
(pseudonymisation vs anonymisation, hachage sans secret, stabilité du pseudonyme,
détenteurs du secret, quasi-identifiants, cadre réglementaire).

**Conflit TF-IDF vs confidentialité** : le rapprochement se fait dans le SAS
protégé (zone hors IA), avant HMAC ; les agents ne voient que les pseudonymes.
Le SAS est déterministe, audité, et n'est pas un agent.

## Activité 5 — Orchestration et gouvernance

**La chaîne est-elle reprenable si l'agent d'ingestion échoue ? Si l'agent d'imputation échoue au milieu d'un lot ?**
Oui. A1 : checkpoint par étape ; un fichier illisible part en quarantaine sans
arrêter l'autre source, et la reprise saute les étapes validées. Vérifié par
injection de panne à A2 : `sas`, `A1`, `H1` non rejoués, Bronze identique.
A3 : lots de 2 000 lignes idempotents avec `meta.lots` ; panne injectée après le
lot 0, reprise des lots 1–3, total 6 902 lignes uniques.

**Quelles actions ne doivent jamais être exécutées sans validation humaine ?**
Validation du schéma/anomalies fortes (H1), imputation massive (H2), publication
finale Gold/DAX/RAG (H3), promotion d'un correctif mémoire (HM), ré-identification
réelle (H4), rotation de la clé HMAC, suppression de données, publication Power BI.

**Avec le recul, quel agent supprimeriez-vous ? Lequel ajouteriez-vous ?**
Si le volume reste modeste et les schémas stables, A1 et A2 pourraient être
fusionnés en un agent de préparation (moins de latence), sans changer les règles
ni les portes. En production multi-campagnes, j'ajouterais un **agent de
surveillance de dérive (Data Drift)** comparant distributions, taux d'imputation
et connectivité d'une campagne à l'autre, avec alerte et proposition mémoire
(validation humaine requise). Je ne supprimerais pas A6 (indépendance du contrôle).

**Erreurs et limites à assumer** : voir `docs/10_limites_ecarts_donnees.md`.
