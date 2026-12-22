# Livrable Power BI — mode d'emploi

Ce dossier contient les éléments versionnés du rapport Power BI :

| Fichier | Rôle |
|---|---|
| `DAX_mesures.dax` | Mesures DAX certifiées (copier dans le modèle Power BI) |
| `PowerQuery_M.md` | Requêtes M (Databricks SQL Warehouse ou CSV local) et schéma du modèle |
| `RLS_securite.md` | Rôles RLS, k-anonymat, H4 |
| `theme.json` | Thème visuel (à importer : Affichage → Thèmes → Parcourir) |

L'agent A7 génère automatiquement un projet Power BI **PBIP** (modèle,
relations, mesures DAX et pages) depuis les CSV pseudonymisés de
`outputs/powerbi_export/`. Le PBIP s'ouvre dans Power BI Desktop. Un fichier
`.pbix` n'est pas produit par la CLI ; la publication dans le Service reste une
étape humaine.

## Génération et ouverture

Après le pipeline complet, ouvrir :

```powershell
Start-Process .\outputs\powerbi_project\Agentic_BI\Agentic_BI.pbip
```

Pour la version Databricks, télécharger les sept CSV Gold et `_model.json` dans
`outputs/powerbi_export/` sur le poste local avant de lancer A7. Les notebooks
Databricks ne génèrent pas directement le PBIP.

Après un export Gold local déjà existant, régénérer uniquement le projet :

```powershell
python -m agentic_bi build-powerbi
```

Le projet contient quatre pages. La page Directeur reste vide jusqu'à ce que le
mapping RLS utilisateur → pseudonyme soit fourni, configuré et testé. Avant
toute publication, appliquer les règles de `RLS_securite.md` et vérifier :

- `[Nb_Candidats]` = 6 902
- `[Score_Moyen_Global]` = 44,8523
- `[Nb_Etablissements]` = 186
- `[Taux_Bonne_Connectivite]` = 74,19 %
- `[Taux_Imputation]` = 4,71 % (badge vert)

Après vérification, publier manuellement depuis Power BI Desktop dans un
workspace restreint et tester « Afficher comme » (RLS).

## KPI volontairement absents

Ces KPI ne peuvent pas être calculés avec le fichier de scores fourni
(aucune colonne établissement / exercice / sous-compétence SR) :

- Score_Etablissement et écart vs pairs (Directeur)
- Lien_Connectivite_Performance (Responsable numérique)
- Performances_Par_Exercice (Expert)
- Sous_Competences_Raisonnement_Scientifique (Expert)

Afficher une note « Donnée absente du fichier source » plutôt qu'une valeur
inventée. Fournir le fichier complet des scores pour les activer.
