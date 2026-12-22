# Power BI — Sécurité au niveau des lignes (RLS) et k-anonymat

## 1. Principe

- Power BI ne contient **que des pseudonymes** (`ECOLE_XXXX`) dans les tables Gold.
- Le nom réel d'un établissement n'est **jamais** publié dans le modèle de rapport.
- Le directeur d'établissement ne voit que les lignes de son propre établissement.
- Le niveau national voit les pseudonymes et les agrégats (k ≥ 5).
- La ré-identification exceptionnelle (H4) se fait hors Power BI, dans la zone
  protégée, par un administrateur habilité et journalisé.

## 2. Table de correspondance utilisateur → établissement (accès restreint)

Créer un dataset **séparé** (workspace restreint, RLS activée), alimenté depuis
le coffre protégé par un script contrôlé (hors agents) :

| Table | Colonnes |
|---|---|
| `Securite_Utilisateur` | `Utilisateur` (UPN), `Ecole_Id` (`ECOLE_XXXX`), `Profil` (`Directeur`, `National`, `Expert`, `Numerique`) |

Ne jamais exposer le nom réel dans cette table : le directeur voit son école
par pseudonyme et par les visuels de son périmètre. Si le nom réel doit être
affiché au directeur, le faire via une mesure qui interroge un dataset protégé
séparé avec RLS et journalisation H4.

Relations : `Securite_Utilisateur[Ecole_Id]` → `Dim_Etablissement[Ecole_Id]`
(un-à-plusieurs, filtre simple). `Utilisateur` = `USERPRINCIPALNAME()`.

## 3. Rôles RLS (Gérer les rôles → Gérer les rôles dans Power BI Desktop)

### Rôle `Directeur`
Filtre DAX sur `Dim_Etablissement` :
```dax
[Ecole_Id] IN
CALCULATETABLE (
    VALUES ( Securite_Utilisateur[Ecole_Id] ),
    Securite_Utilisateur[Utilisateur] = USERPRINCIPALNAME (),
    Securite_Utilisateur[Profil] = "Directeur"
)
```
Filtre DAX sur `Fait_Connectivite_Etab` :
```dax
[Ecole_Id] IN
CALCULATETABLE (
    VALUES ( Securite_Utilisateur[Ecole_Id] ),
    Securite_Utilisateur[Utilisateur] = USERPRINCIPALNAME (),
    Securite_Utilisateur[Profil] = "Directeur"
)
```

### Rôle `National`
Aucun filtre ligne : accès aux agrégats pseudonymisés. Les mesures appliquent
`BLANK()` si le nombre d'établissements du visuel est inférieur à 5.

### Rôle `Expert`
Aucun filtre sur les scores (données candidats pseudonymisés, agrégats).
Filtre sur `Fait_Connectivite_Etab` si l'accès aux établissements n'est pas
nécessaire : `[Ecole_Id] = "AUCUN"` ou retirer la page du périmètre.

### Rôle `Numerique`
Aucun filtre ligne ; accès aux agrégats de connectivité par région/gouvernorat
publié. Les groupes < 5 sont déjà généralisés dans `Dim_Geographie` et filtrés
par les mesures.

## 4. k-anonymat : double barrière

1. **Barrière données** : `Dim_Geographie[Gouvernorat_Publie]` remplace le
   gouvernorat par la macro-région puis « Tunisie » dès que l'effectif est < 5.
2. **Barrière mesures** :
```dax
Taux_Bonne_Connectivite =
VAR Base = CALCULATETABLE ( Fait_Connectivite_Etab, Fait_Connectivite_Etab[Est_Derniere_Observation] = TRUE () )
VAR NbEtabs = DISTINCTCOUNT ( Base[Ecole_Id] )
RETURN IF ( NbEtabs < 5, BLANK (), DIVIDE ( CALCULATE ( COUNTROWS ( Base ), Base[Etat_Connectivite] = "bonne" ), COUNTROWS ( Base ) ) )
```
Appliquer le même garde `IF([Nb_Etablissements] < 5, BLANK(), ...)` sur chaque
mesure affichée dans une page accessible au directeur.

3. **Barrière SQL** (requêtes A5) : le garde-fou AST exige
   `HAVING COUNT(DISTINCT ecole_id) >= 5` pour toute requête groupée.

## 5. Test RLS (à faire dans Power BI Desktop / Service)

1. Gérer les rôles → `Directeur` → « Afficher comme » avec un utilisateur test.
2. Vérifier que la table `Dim_Etablissement` et `Fait_Connectivite_Etab` ne
   retournent qu'une seule `Ecole_Id`.
3. Vérifier que `Nb_Etablissements_Meme_Profil` est vide si le groupe < 5.
4. Publier dans un workspace avec RLS activée et membres nommés (pas de
   « Tout le monde »).

## 6. Journalisation et H4

- Toute ré-identification réelle est une action sensible **H4** : demande écrite,
  validateur habilité, motif, horodatage dans le journal protégé.
- Aucun agent, prompt ou rapport Power BI n'accède au coffre.
- Les mesures de contrôle sont journalisées dans `audit.journal`.
