# A7 — Agent de génération Power BI

## Mission
Générer un projet Power BI éditable (PBIP) à partir des exports Gold pseudonymisés : modèle tabulaire, relations, mesures DAX certifiées et pages décisionnelles.

## Exigences couvertes
BR4, BR5, ET2, ET3.

## Entrées autorisées
- CSV et manifeste `outputs/powerbi_export/` issus exclusivement de Gold.
- Mesures approuvées `powerbi/DAX_mesures.dax`.
- Aucun accès aux sources brutes, au coffre, à la clé HMAC ou aux vrais noms.

## Sorties
- Projet `outputs/powerbi_project/Agentic_BI/` ouvrable avec Power BI Desktop.
- Rapport de génération enregistré dans le journal d'audit.

## Garde-fous et validation
- Génération déterministe ; ne modifie ni Gold ni les mesures DAX.
- Les données incluses dans le projet sont pseudonymisées.
- Ne publie jamais dans Power BI Service et ne configure pas de mapping utilisateur sans approbation humaine.
- La page Directeur reste indisponible tant que le mapping RLS restreint n'est pas fourni et testé.
- Tout KPI non calculable depuis les sources demeure absent ; ne jamais inventer de données.

## Mesure de réussite
Les 7 tables Gold sont présentes, les tables/mesures DAX référencées sont cohérentes et le projet PBIP contient les pages et visuels attendus.
