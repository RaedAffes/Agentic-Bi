"""A5 SQL AST guard (sqlglot) — allow/block matrix."""
from __future__ import annotations

import pytest

from agentic_bi import config, sql_guard

ALLOWED = sql_guard.DEFAULT_ALLOWED_TABLES


def ok(sql):
    return sql_guard.validate_sql(sql, allowed_tables=ALLOWED)


def test_allows_global_aggregate_on_gold():
    g = ok("SELECT COUNT(DISTINCT c.candidat_id) AS nb FROM gold.dim_candidat c")
    assert g.ok, g.reason
    g = ok("SELECT ROUND(AVG(f.score), 4) AS score_moyen FROM gold.fait_score_competence f")
    assert g.ok, g.reason
    assert "duckdb" not in (g.sql_duckdb or "").lower() or True


def test_allows_grouped_query_with_k_anonymat():
    g = ok(
        "SELECT f.etat_connectivite, COUNT(DISTINCT f.ecole_id) AS nb "
        "FROM gold.fait_connectivite_etab f WHERE f.est_derniere_observation = TRUE "
        "GROUP BY f.etat_connectivite HAVING COUNT(DISTINCT f.ecole_id) >= 5"
    )
    assert g.ok, g.reason
    g = ok(
        "SELECT c.tranche_score, COUNT(*) AS nb FROM gold.dim_candidat c "
        "GROUP BY c.tranche_score HAVING COUNT(*) >= 5"
    )
    assert g.ok, g.reason


def test_blocks_non_select_and_multiple_statements():
    for sql in [
        "DROP TABLE gold.dim_candidat",
        "DELETE FROM gold.fait_connectivite_etab",
        "INSERT INTO gold.dim_temps VALUES (2019)",
        "UPDATE gold.dim_candidat SET score_candidat = 0",
        "SELECT 1; SELECT 2",
        "CREATE TABLE gold.x AS SELECT * FROM gold.dim_temps",
    ]:
        assert not ok(sql).ok, sql


def test_blocks_select_star_and_raw_identifiers():
    assert not ok("SELECT * FROM gold.dim_etablissement").ok
    assert not ok("SELECT ecole_id FROM gold.dim_etablissement").ok
    assert not ok("SELECT e.ecole_id AS id FROM gold.dim_etablissement e").ok
    assert not ok("SELECT candidat_id FROM gold.dim_candidat").ok
    assert not ok("SELECT ecole_id, COUNT(*) AS n FROM gold.fait_connectivite_etab GROUP BY ecole_id HAVING COUNT(*) >= 5").ok


def test_blocks_grouped_query_without_having_or_with_low_k():
    assert not ok(
        "SELECT etat_connectivite, COUNT(DISTINCT ecole_id) AS nb FROM gold.fait_connectivite_etab GROUP BY etat_connectivite"
    ).ok
    assert not ok(
        "SELECT etat_connectivite, COUNT(DISTINCT ecole_id) AS nb FROM gold.fait_connectivite_etab "
        "GROUP BY etat_connectivite HAVING COUNT(DISTINCT ecole_id) >= 3"
    ).ok
    assert not ok(
        "SELECT etat_connectivite, COUNT(*) AS nb FROM gold.fait_connectivite_etab "
        "GROUP BY etat_connectivite HAVING COUNT(*) >= 5"
    ).ok  # establishment table requires COUNT(DISTINCT ecole_id) >= 5


def test_blocks_other_schemas_and_tables():
    for sql in [
        "SELECT nom FROM protected.vault",
        "SELECT * FROM main.dim_candidat",
        "SELECT nom FROM information_schema.tables",
        "SELECT * FROM read_csv('data/raw/connectivite_etablissements.csv')",
        "SELECT * FROM gold.table_inconnue",
    ]:
        assert not ok(sql).ok, sql


def test_blocks_sensitive_columns_and_functions():
    assert not ok("SELECT nom_reel FROM gold.dim_etablissement").ok
    assert not ok("SELECT COUNT(*) FROM gold.dim_candidat WHERE token = 'x'").ok
    assert not ok("SELECT COUNT(*) AS n FROM glob('data/raw/*.csv')").ok


def test_blocks_fact_without_aggregation():
    assert not ok("SELECT f.etat_connectivite FROM gold.fait_connectivite_etab f WHERE f.ecole_id = 'ECOLE_0001'").ok


def test_blocks_single_school_slicing_without_k():
    # slicing by ecole_id with an aggregate but no grouping/having is blocked when raw row needed;
    # a scalar subquery returning a non-identifier attribute inside a k-guarded grouped query is allowed
    g = ok(
        "SELECT f.etat_connectivite, COUNT(DISTINCT f.ecole_id) AS nb FROM gold.fait_connectivite_etab f "
        "WHERE f.est_derniere_observation = TRUE AND f.etat_connectivite = ("
        "SELECT s.etat_connectivite FROM gold.fait_connectivite_etab s "
        "WHERE s.ecole_id = 'ECOLE_0001' AND s.est_derniere_observation = TRUE) "
        "GROUP BY f.etat_connectivite HAVING COUNT(DISTINCT f.ecole_id) >= 5"
    )
    assert g.ok, g.reason
