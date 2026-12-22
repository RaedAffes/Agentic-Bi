"""Deterministic SQL AST guard (sqlglot) placed before Gold execution (A5).

Rules enforced before any query runs:
  * one statement only, SELECT / WITH ... SELECT only (no DDL/DML/commands)
  * only tables of the `gold` schema (no system tables, no files, no vault)
  * no SELECT *
  * no forbidden file/system functions
  * identifiers ecole_id / candidat_id never returned raw (only COUNT(DISTINCT ...))
  * aggregated facts required; every GROUP BY query carries
    HAVING COUNT(DISTINCT ecole_id) >= 5 for establishment facts/dimensions,
    or HAVING COUNT(*) >= 5 / COUNT(DISTINCT candidat_id) >= 5 otherwise
  * sensitive column names (nom_reel, etablissement, token, ...) rejected
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError

from . import config, db

ESTABLISHMENT_TABLES = {"fait_connectivite_etab", "dim_etablissement", "dim_geographie", "dim_temps_protected"}
FACT_TABLES = {"fait_score_competence", "fait_connectivite_etab"}
IDENTIFIER_COLUMNS = {"ecole_id", "candidat_id"}
SENSITIVE_COLUMNS = {
    "nom", "nom_reel", "etablissement", "etablissement_nom", "nom_canonique",
    "token", "id_source", "mot_de_passe", "password", "secret", "hmac_key",
}
FORBIDDEN_FUNCTIONS = {
    "read_csv", "read_csv_auto", "read_parquet", "read_json", "read_json_auto",
    "read_text", "read_blob", "glob", "pg_read_file", "sqlite_scan", "parquet_scan",
    "csv_scan", "getenv", "current_setting", "duckdb_settings", "pragma",
}
DEFAULT_ALLOWED_TABLES = {
    "dim_candidat", "dim_competence", "dim_etablissement", "dim_geographie",
    "dim_temps", "fait_score_competence", "fait_connectivite_etab",
}


@dataclass
class GuardResult:
    ok: bool
    reason: str = ""
    sql_duckdb: str | None = None
    tables: list[str] = field(default_factory=list)
    checks: list[str] = field(default_factory=list)


def _allowed_tables(db_path=None) -> set[str]:
    try:
        tables = set(db.list_tables("gold", db_path))
        if tables:
            return tables
    except Exception:
        pass
    return set(DEFAULT_ALLOWED_TABLES)


def _is_identifier_column(node: exp.Expression) -> bool:
    return isinstance(node, exp.Column) and node.name.lower() in IDENTIFIER_COLUMNS


def _inside_aggregate(node: exp.Expression, stop: exp.Expression) -> bool:
    parent = node.parent
    while parent is not None and parent is not stop:
        if isinstance(parent, (exp.AggFunc, exp.Count)):
            return True
        parent = parent.parent
    return False


def _having_has_k_ge_5(select: exp.Select, requirement: str) -> bool:
    having = select.args.get("having")
    if having is None:
        return False
    for cmp_node in having.find_all(exp.GTE, exp.GT):
        left = cmp_node.this
        right = cmp_node.expression
        if not isinstance(right, exp.Literal) or not right.is_int:
            continue
        try:
            threshold = int(right.this)
        except ValueError:
            continue
        if threshold < config.K_ANON:
            continue
        counts = list(left.find_all(exp.Count))
        if not counts:
            continue
        for cnt in counts:
            distinct = cnt.this
            if requirement == "establishment":
                if isinstance(distinct, exp.Distinct):
                    for col in distinct.expressions:
                        if isinstance(col, exp.Column) and col.name.lower() == "ecole_id":
                            return True
            else:
                # COUNT(*) or COUNT(DISTINCT candidat_id) or any COUNT >= 5
                if isinstance(distinct, exp.Star):
                    return True
                if isinstance(distinct, exp.Distinct):
                    for col in distinct.expressions:
                        if isinstance(col, exp.Column) and col.name.lower() in ("candidat_id", "ecole_id"):
                            return True
                if isinstance(distinct, (exp.Column, exp.Literal)):
                    return True
    return False


def validate_sql(sql: str, allowed_tables: Iterable[str] | None = None, db_path=None) -> GuardResult:
    checks: list[str] = []
    if not sql or not sql.strip():
        return GuardResult(False, "Requete vide")
    allowed = set(allowed_tables) if allowed_tables is not None else _allowed_tables(db_path)

    try:
        parsed = sqlglot.parse(sql, read="spark")
    except ParseError as exc:
        return GuardResult(False, f"Erreur de syntaxe SQL: {exc}")
    statements = [s for s in parsed if s is not None]
    if len(statements) != 1:
        return GuardResult(False, "Une seule requete SELECT est autorisee")
    stmt = statements[0]
    if not isinstance(stmt, exp.Select):
        return GuardResult(False, f"Type de requete interdit: {type(stmt).__name__} (SELECT uniquement)")
    checks.append("select_unique")

    # CTE names are local aliases, not physical tables
    cte_names = {cte.alias_or_name.lower() for cte in stmt.find_all(exp.CTE) if cte.alias_or_name}

    tables: list[str] = []
    for table in stmt.find_all(exp.Table):
        name = (table.name or "").lower()
        schema = (table.db or "").lower()
        if name in cte_names and not schema:
            continue
        if schema != "gold":
            return GuardResult(False, f"Table hors schema gold interdite: {schema + '.' if schema else ''}{name}")
        if name not in allowed:
            return GuardResult(False, f"Table Gold inconnue ou non publiee: gold.{name}")
        tables.append(name)
    if not tables:
        return GuardResult(False, "Aucune table Gold referencee")
    checks.append("tables_gold_uniquement")

    # SELECT * forbidden (COUNT(*) remains allowed)
    for proj in stmt.expressions:
        if isinstance(proj, exp.Star) or (isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star)):
            return GuardResult(False, "SELECT * interdit : lister explicitement les colonnes")
    for sub in stmt.find_all(exp.Select):
        for proj in sub.expressions:
            if isinstance(proj, exp.Star):
                return GuardResult(False, "SELECT * interdit dans une sous-requete")
    checks.append("colonnes_explicites")

    # Forbidden functions
    for fn in stmt.find_all(exp.Func):
        fname = (fn.sql_name() or "").lower() if hasattr(fn, "sql_name") else ""
        if isinstance(fn, exp.Anonymous):
            fname = (fn.name or "").lower()
        if fname in FORBIDDEN_FUNCTIONS:
            return GuardResult(False, f"Fonction interdite: {fname}")
    checks.append("fonctions_autorisees")

    # Sensitive column names
    for col in stmt.find_all(exp.Column):
        cname = col.name.lower()
        if cname in SENSITIVE_COLUMNS:
            return GuardResult(False, f"Colonne sensible interdite: {cname}")
    checks.append("colonnes_sensibles_bloquees")

    # Raw identifiers in projections
    for sub in stmt.find_all(exp.Select):
        for proj in sub.expressions:
            for col in proj.find_all(exp.Column):
                if _is_identifier_column(col) and not _inside_aggregate(col, proj):
                    return GuardResult(
                        False,
                        f"Identifiant brut interdit en sortie ({col.name}); utiliser COUNT(DISTINCT {col.name})",
                    )
    checks.append("identifiants_jamais_exposes")

    # Facts must be aggregated at the top level
    top_tables = set()
    for table in stmt.find_all(exp.Table):
        name = (table.name or "").lower()
        if name in allowed:
            top_tables.add(name)
    has_agg_top = any(isinstance(proj, exp.AggFunc) or proj.find(exp.AggFunc) is not None for proj in stmt.expressions)
    if top_tables & FACT_TABLES:
        if not has_agg_top:
            return GuardResult(False, "Requete sur un fait sans agregation : niveau etablissement/candidat interdit")
    checks.append("faits_agreges")

    # Every grouped select needs HAVING count >= 5 with the right requirement
    uses_establishment = bool(top_tables & (ESTABLISHMENT_TABLES - {"dim_temps"}))
    for sub in stmt.find_all(exp.Select):
        if sub.args.get("group") is None:
            continue
        sub_tables = {(t.name or "").lower() for t in sub.find_all(exp.Table) if (t.name or "").lower() in allowed}
        req = "establishment" if (uses_establishment or sub_tables & ESTABLISHMENT_TABLES) else "generic"
        if not _having_has_k_ge_5(sub, req):
            col_req = "COUNT(DISTINCT ecole_id) >= 5" if req == "establishment" else "COUNT(*) >= 5 (ou COUNT(DISTINCT candidat_id) >= 5)"
            return GuardResult(False, f"Clause k-anonymat manquante pour une requete groupee: HAVING {col_req}")
    checks.append("k_anonymat_k>=5")

    try:
        duck_sql = sqlglot.transpile(sql, read="spark", write="duckdb")[0]
    except Exception as exc:  # pragma: no cover
        return GuardResult(False, f"Transpilation DuckDB impossible: {exc}")

    return GuardResult(True, "", duck_sql, sorted(top_tables), checks)
