"""A7 — Build an editable Power BI Project (PBIP) from pseudonymised Gold exports."""
from __future__ import annotations

import csv
import json
import re
import shutil
import uuid
from pathlib import Path
from typing import Any

from .. import audit, config
from .base import AgentSpec

SPEC = AgentSpec(
    agent_id="A7",
    nom="Agent de génération Power BI",
    version_prompt="A7_v1",
    prompt_file="A7_powerbi_v1.md",
    permissions={"lecture": ["powerbi_export", "DAX_mesures"], "ecriture": ["powerbi_project"]},
    exigences=["BR4", "BR5", "ET2", "ET3"],
)

PROJECT_NAME = "Agentic_BI"
REQUIRED_TABLES = (
    "dim_candidat",
    "dim_competence",
    "dim_temps",
    "dim_etablissement",
    "dim_geographie",
    "fait_score_competence",
    "fait_connectivite_etab",
)

COLUMN_NAMES = {
    "candidat_id": "Candidat_Id",
    "id_temps": "Annee",
    "score_candidat": "Score_Candidat",
    "id_notation_scientifique": "Id_Notation_Scientifique",
    "id_format_scientifique": "Id_Notation_Scientifique",
    "valeur_hors_plage": "Valeur_Hors_Plage",
    "tranche_score": "Tranche_Score",
    "est_impute": "Est_Impute",
    "id_competence": "Id_Competence",
    "code": "Code",
    "libelle": "Libelle",
    "famille": "Famille",
    "ordre": "Ordre",
    "mesuree": "Mesuree",
    "annee": "Annee",
    "type": "Type",
    "ecole_id": "Ecole_Id",
    "annee_premiere": "Annee_Premiere",
    "annee_derniere": "Annee_Derniere",
    "nb_annees_observees": "Nb_Annees_Observees",
    "id_geo": "Id_Geo",
    "annee_derniere_observation": "Annee_Derniere_Observation",
    "etat_connectivite_recent": "Etat_Connectivite_Recent",
    "taille": "Taille",
    "pays": "Pays",
    "macro_region": "Macro_Region",
    "gouvernorat": "Gouvernorat",
    "localite": "Localite",
    "gouvernorat_publie": "Gouvernorat_Publie",
    "niveau_generalisation": "Niveau_Generalisation",
    "score": "Score",
    "methode_imputation": "Methode_Imputation",
    "score_confiance": "Score_Confiance",
    "connexion_statut": "Connexion_Statut",
    "couverture_internet": "Couverture_Internet",
    "reseau_4g": "Reseau_4G",
    "qualification": "Qualification",
    "etat_connectivite": "Etat_Connectivite",
    "connectivite_source_incoherente": "Connectivite_Source_Incoherente",
    "est_derniere_observation": "Est_Derniere_Observation",
}

TABLE_NAMES = {
    "dim_candidat": "Dim_Candidat",
    "dim_competence": "Dim_Competence",
    "dim_temps": "Dim_Temps",
    "dim_etablissement": "Dim_Etablissement",
    "dim_geographie": "Dim_Geographie",
    "fait_score_competence": "Fait_Score_Competence",
    "fait_connectivite_etab": "Fait_Connectivite_Etab",
}

RELATIONSHIPS = (
    ("Fait_Score_Competence", "Candidat_Id", "Dim_Candidat", "Candidat_Id"),
    ("Fait_Score_Competence", "Id_Competence", "Dim_Competence", "Id_Competence"),
    ("Fait_Score_Competence", "Annee", "Dim_Temps", "Annee"),
    ("Fait_Connectivite_Etab", "Ecole_Id", "Dim_Etablissement", "Ecole_Id"),
    ("Fait_Connectivite_Etab", "Id_Geo", "Dim_Geographie", "Id_Geo"),
    ("Fait_Connectivite_Etab", "Annee", "Dim_Temps", "Annee"),
)

_MEASURE_START = re.compile(r"(?m)^([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$")
_UUID_NAMESPACE = uuid.UUID("c1c92b6d-30c3-4f2b-a8c0-b9e914ee7aab")


def _stable_id(value: str) -> str:
    return str(uuid.uuid5(_UUID_NAMESPACE, value))


def _read_model_export(export_dir: Path) -> dict[str, list[str]]:
    model_path = export_dir / "_model.json"
    if not model_path.is_file():
        raise FileNotFoundError(f"Export Power BI absent: {model_path}")
    model = json.loads(model_path.read_text(encoding="utf-8"))
    exported = {item["nom"] for item in model.get("tables", [])}
    missing = sorted(set(REQUIRED_TABLES) - exported)
    if missing:
        raise ValueError(f"Tables Gold manquantes pour A7: {', '.join(missing)}")

    tables: dict[str, list[str]] = {}
    for source_name in REQUIRED_TABLES:
        csv_path = export_dir / f"{source_name}.csv"
        if not csv_path.is_file():
            raise FileNotFoundError(f"CSV Gold absent: {csv_path}")
        with csv_path.open("r", encoding="utf-8-sig", newline="") as stream:
            headers = next(csv.reader(stream), [])
        if not headers:
            raise ValueError(f"CSV Gold vide ou sans en-tête: {csv_path}")
        tables[TABLE_NAMES[source_name]] = headers
    return tables


def _pbi_type(header: str, table: str) -> str:
    lower = header.lower()
    if lower in {"est_impute", "mesuree", "reseau_4g", "connectivite_source_incoherente", "est_derniere_observation", "valeur_hors_plage"}:
        return "boolean"
    if lower in {"annee", "id_temps", "annee_premiere", "annee_derniere", "annee_derniere_observation", "nb_annees_observees", "ordre"}:
        return "int64"
    if lower in {"score", "score_candidat", "score_confiance"}:
        return "double"
    return "string"


def _m_type(data_type: str) -> str:
    return {
        "boolean": "type logical",
        "int64": "Int64.Type",
        "double": "type number",
        "string": "type text",
    }[data_type]


def _column_name(raw_name: str, table: str) -> str:
    if raw_name == "id_temps" and table == "Dim_Temps":
        return "Id_Temps"
    if raw_name == "id_temps" and table == "Fait_Connectivite_Etab":
        return "Id_Temps"
    return COLUMN_NAMES.get(raw_name, raw_name)


def _m_query(csv_path: Path, source_headers: list[str], table: str) -> list[str]:
    path = str(csv_path.resolve()).replace('"', '""')
    rename_pairs = [
        (name, _column_name(name, table))
        for name in source_headers
        if _column_name(name, table) != name
    ]
    type_pairs = [
        (_column_name(name, table), _m_type(_pbi_type(name, table)))
        for name in source_headers
    ]
    lines = [
        "let",
        f'    Source = Csv.Document(File.Contents("{path}"), [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),',
        "    PromotedHeaders = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),",
    ]
    last_step = "PromotedHeaders"
    if rename_pairs:
        pairs = ", ".join(
            "{" + json.dumps(source, ensure_ascii=False) + ", " + json.dumps(target, ensure_ascii=False) + "}"
            for source, target in rename_pairs
        )
        lines.append(f"    RenamedColumns = Table.RenameColumns({last_step}, {{{pairs}}}),")
        last_step = "RenamedColumns"
    pairs = ", ".join(
        "{" + json.dumps(name, ensure_ascii=False) + ", " + data_type + "}"
        for name, data_type in type_pairs
    )
    lines.extend((f"    TypedColumns = Table.TransformColumnTypes({last_step}, {{{pairs}}})", "in", "    TypedColumns"))
    return lines


def _measures_from_dax(dax_path: Path) -> list[dict[str, str]]:
    text = dax_path.read_text(encoding="utf-8")
    starts = list(_MEASURE_START.finditer(text))
    measures: list[dict[str, str]] = []
    for index, match in enumerate(starts):
        end = starts[index + 1].start() if index + 1 < len(starts) else len(text)
        lines = [match.group(2), *text[match.end():end].splitlines()]
        expression = "\n".join(line for line in lines if not line.lstrip().startswith("//")).strip()
        if expression:
            measures.append({"name": match.group(1), "expression": expression})
    if not measures:
        raise ValueError(f"Aucune mesure DAX détectée dans {dax_path}")
    return measures


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _build_model(tables: dict[str, list[str]], data_dir: Path, measures: list[dict[str, str]]) -> dict[str, Any]:
    model_tables = []
    for table, headers in tables.items():
        columns = []
        source_table = next(source for source, target in TABLE_NAMES.items() if target == table)
        for raw_header in headers:
            column_name = _column_name(raw_header, table)
            data_type = _pbi_type(raw_header, table)
            columns.append({
                "name": column_name,
                "dataType": data_type,
                "sourceColumn": column_name,
                "summarizeBy": "none",
                "lineageTag": _stable_id(f"column:{table}:{column_name}"),
                "annotations": [{"name": "SummarizationSetBy", "value": "Automatic"}],
            })
        table_measures = []
        if table == "Fait_Score_Competence":
            for measure in measures:
                table_measures.append({
                    **measure,
                    "lineageTag": _stable_id(f"measure:{measure['name']}"),
                })
        source_path = data_dir / f"{source_table}.csv"
        model_tables.append({
            "name": table,
            "lineageTag": _stable_id(f"table:{table}"),
            "columns": columns,
            "measures": table_measures,
            "partitions": [{
                "name": table,
                "mode": "import",
                "source": {"type": "m", "expression": _m_query(source_path, headers, table)},
            }],
        })

    relationships = []
    for from_table, from_column, to_table, to_column in RELATIONSHIPS:
        relationships.append({
            "name": f"{from_table}_{from_column}_{to_table}_{to_column}",
            "fromTable": from_table,
            "fromColumn": from_column,
            "toTable": to_table,
            "toColumn": to_column,
            "fromCardinality": "many",
            "toCardinality": "one",
            "crossFilteringBehavior": "oneDirection",
            "isActive": True,
            "securityFilteringBehavior": "oneDirection",
        })
    return {
        "compatibilityLevel": 1601,
        "model": {
            "culture": "fr-FR",
            "sourceQueryCulture": "fr-FR",
            "defaultPowerBIDataSourceVersion": "powerBI_V3",
            "discourageImplicitMeasures": True,
            "dataAccessOptions": {"legacyRedirects": True, "returnErrorValuesAsNull": True},
            "tables": model_tables,
            "relationships": relationships,
        },
    }


def _column_expr(table: str, column: str) -> dict[str, Any]:
    return {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": column}}


def _measure_expr(table: str, measure: str) -> dict[str, Any]:
    return {"Measure": {"Expression": {"SourceRef": {"Entity": table}}, "Property": measure}}


def _visual(name: str, visual_type: str, role_fields: dict[str, list[tuple[dict[str, Any], str]]],
            position: dict[str, int]) -> dict[str, Any]:
    query_state = {
        role: {
            "projections": [
                {"field": field, "queryRef": query_ref, "active": True}
                for field, query_ref in projections
            ]
        }
        for role, projections in role_fields.items()
    }
    return {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.0.0/schema.json",
        "name": name,
        "position": position,
        "visual": {"visualType": visual_type, "query": {"queryState": query_state}},
    }


def _page(display_name: str, name: str, visuals: list[dict[str, Any]]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    page = {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.0.0/schema.json",
        "name": name,
        "displayName": display_name,
        "displayOption": "FitToPage",
        "width": 1280,
        "height": 720,
    }
    return page, visuals


def _report_pages() -> list[tuple[dict[str, Any], list[dict[str, Any]]]]:
    measure_table = "Fait_Score_Competence"
    card = lambda name, measure, x: _visual(
        name, "card",
        {"Values": [(_measure_expr(measure_table, measure), f"{measure_table}.{measure}")]},
        {"x": x, "y": 24, "z": 1, "width": 280, "height": 140},
    )
    bar = lambda name, table, column, measure, y=190: _visual(
        name, "clusteredBarChart",
        {
            "Category": [(_column_expr(table, column), f"{table}.{column}")],
            "Y": [(_measure_expr(measure_table, measure), f"{measure_table}.{measure}")],
        },
        {"x": 24, "y": y, "z": 1, "width": 800, "height": 450},
    )
    return [
        _page("Vue nationale", "Vue_nationale", [
            card("Carte_candidats", "Nb_Candidats", 24),
            card("Carte_score_moyen", "Score_Moyen_Global", 324),
            bar("Scores_par_competence", "Dim_Competence", "Libelle", "Score_Moyen_Competence"),
        ]),
        _page("Expert pédagogique", "Expert_pedagogique", [
            bar("Competences_maitrisees", "Dim_Competence", "Libelle", "Score_Moyen_Competence", 24),
            bar("Scores_nuls_par_competence", "Dim_Competence", "Libelle", "Taux_Score_Nul_Par_Competence", 350),
        ]),
        _page("Transformation numérique", "Transformation_numerique", [
            card("Carte_connectivite", "Taux_Bonne_Connectivite", 24),
            card("Carte_couverture_4g", "Taux_Couverture_4G", 324),
            bar("Connectivite_par_zone", "Dim_Geographie", "Gouvernorat_Publie", "Taux_Bonne_Connectivite", 190),
        ]),
        _page("Directeur — RLS à configurer", "Directeur_RLS_requis", []),
    ]


def _write_pbip(output_dir: Path, tables: dict[str, list[str]], measures: list[dict[str, str]]) -> dict[str, Any]:
    project_dir = output_dir / PROJECT_NAME
    model_dir = project_dir / f"{PROJECT_NAME}.SemanticModel"
    report_dir = project_dir / f"{PROJECT_NAME}.Report"
    data_dir = project_dir / "data"
    data_dir.mkdir(parents=True, exist_ok=True)

    export_dir = config.OUTPUTS_DIR / "powerbi_export"
    for source_table in REQUIRED_TABLES:
        shutil.copy2(export_dir / f"{source_table}.csv", data_dir / f"{source_table}.csv")

    _write_json(project_dir / f"{PROJECT_NAME}.pbip", {
        "version": "1.0",
        "artifacts": [{"report": {"path": f"{PROJECT_NAME}.Report"}}],
        "settings": {"enableAutoRecovery": True},
    })
    _write_json(model_dir / "definition.pbism", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json",
        "version": "1.0",
        "settings": {"qnaEnabled": True},
    })
    _write_json(model_dir / "model.bim", _build_model(tables, data_dir, measures))
    (project_dir / ".gitignore").write_text("**/.pbi/localSettings.json\n**/.pbi/cache.abf\n", encoding="utf-8")

    _write_json(report_dir / "definition.pbir", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
        "version": "4.0",
        "datasetReference": {"byPath": {"path": f"../{PROJECT_NAME}.SemanticModel"}},
    })
    definition_dir = report_dir / "definition"
    _write_json(definition_dir / "version.json", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json",
        "version": "1.0.0",
    })
    _write_json(definition_dir / "report.json", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/2.0.0/schema.json",
        "themeCollection": {},
    })

    pages = _report_pages()
    page_names = []
    for page, visuals in pages:
        page_name = page["name"]
        page_names.append(page_name)
        page_dir = definition_dir / "pages" / page_name
        _write_json(page_dir / "page.json", page)
        for visual in visuals:
            visual_dir = page_dir / "visuals" / visual["name"]
            _write_json(visual_dir / "visual.json", visual)
    _write_json(definition_dir / "pages" / "pages.json", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json",
        "pageOrder": page_names,
        "activePageName": page_names[0],
    })
    return {
        "project_path": str(project_dir / f"{PROJECT_NAME}.pbip"),
        "pages": len(pages),
        "visuals": sum(len(visuals) for _, visuals in pages),
        "tables": len(tables),
        "measures": len(measures),
        "rls_status": "configuration_requise_avant_publication",
    }


def run(run_id: str, output_dir: Path | str | None = None) -> dict[str, Any]:
    export_dir = config.OUTPUTS_DIR / "powerbi_export"
    tables = _read_model_export(export_dir)
    dax_path = config.ROOT / "powerbi" / "DAX_mesures.dax"
    measures = _measures_from_dax(dax_path)
    result = _write_pbip(Path(output_dir or config.OUTPUTS_DIR / "powerbi_project"), tables, measures)
    result["agent"] = SPEC.agent_id
    result["run_id"] = run_id
    result["version_prompt"] = SPEC.version_prompt
    result["status"] = "generated"
    result["kpi_non_disponibles"] = [
        "Score_Etablissement",
        "Lien_Connectivite_Performance",
        "Performances_Par_Exercice",
        "Sous_Competences_Raisonnement_Scientifique",
    ]
    _write_json(config.OUTPUTS_DIR / "powerbi_build_report.json", result)
    audit.log_event(
        run_id=run_id,
        agent_id=SPEC.agent_id,
        version_prompt=SPEC.version_prompt,
        etape="A7_powerbi",
        entree={"tables_gold": len(tables), "exports": str(export_dir)},
        sortie={k: v for k, v in result.items() if k != "project_path"},
        statut="OK",
        message="Projet Power BI PBIP genere; RLS et publication restent a valider",
    )
    return result
