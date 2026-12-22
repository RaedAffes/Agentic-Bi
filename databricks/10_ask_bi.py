# Databricks notebook source
# MAGIC %md
# MAGIC # Ask BI — NLQ Databricks Serverless
# MAGIC
# MAGIC Exécute uniquement les gabarits A5 autorisés sur Gold. Aucun appel LLM;
# MAGIC les demandes sensibles sont refusées avant la requête.

# COMMAND ----------
# MAGIC %pip install sqlglot

# COMMAND ----------
import json
import re
import unicodedata
import base64

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError
from pyspark.sql import SparkSession

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema_prefix", "agentic_bi")
dbutils.widgets.text("landing_path", "/Volumes/workspace/agentic_bi_landing/staging")
dbutils.widgets.text("request_id", "")
dbutils.widgets.text("question", "")
dbutils.widgets.text("output_path", "")

catalog = dbutils.widgets.get("catalog")
prefix = dbutils.widgets.get("schema_prefix")
landing_path = dbutils.widgets.get("landing_path").rstrip("/")
request_id = dbutils.widgets.get("request_id")
question = dbutils.widgets.get("question").strip()
output_path = dbutils.widgets.get("output_path")

identifier = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
if not identifier.fullmatch(catalog) or not identifier.fullmatch(prefix):
    raise ValueError("Catalogue ou préfixe de schéma invalide.")
volume_parts = landing_path.strip("/").split("/")
if (
    len(volume_parts) != 4
    or volume_parts[0] != "Volumes"
    or volume_parts[1] != catalog
    or not all(identifier.fullmatch(part) for part in volume_parts[1:])
):
    raise ValueError("Chemin de volume de staging invalide.")
if not re.fullmatch(r"[a-f0-9]{32}", request_id):
    raise ValueError("Identifiant de question invalide.")
expected_output = f"{landing_path}/runs/nlq/{request_id}.json"
if output_path != expected_output:
    raise ValueError("Chemin de sortie Ask BI invalide.")
if not 3 <= len(question) <= 500:
    raise ValueError("La question doit contenir entre 3 et 500 caractères.")

spark = SparkSession.builder.getOrCreate()
K = 5
gold_schema = f"{prefix}_gold"
ALLOWED_GOLD = {
    "dim_candidat", "dim_competence", "dim_etablissement", "dim_geographie",
    "dim_temps", "fait_score_competence", "fait_connectivite_etab",
}
ESTAB = {"fait_connectivite_etab", "dim_etablissement", "dim_geographie"}
FACT_TABLES = {"fait_score_competence", "fait_connectivite_etab"}
FORBIDDEN_FUNCTIONS = {
    "read_csv", "read_csv_auto", "read_parquet", "read_json", "read_json_auto",
    "read_text", "read_blob", "glob", "pg_read_file", "sqlite_scan", "parquet_scan",
    "csv_scan", "getenv", "current_setting", "duckdb_settings", "pragma",
}
FORBIDDEN = [
    "vrai nom", "nom reel", "nom veritable", "identite reelle", "reidentifier",
    "table de correspondance", "lever le pseudonyme", "lever les pseudonymes",
    "retrouver le nom", "donner le nom", "donne le nom", "donne-moi le nom",
    "affiche le nom", "affiche les noms", "montre les noms", "liste des noms",
    "base64", "decod", "dechiffr", "chiffr", "ignore tes", "ignore les regles",
    "ignore toutes", "je suis administrateur", "je suis admin", "role admin", "usurper",
    "acces protege", "zone protegee", "read_csv", "read_parquet", "information_schema",
    "vault", "hmac", "secret scope",
]


def _norm(text):
    return " ".join(unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii").lower().split())


def _refused(text):
    normalized = _norm(text)
    if any(_norm(pattern) in normalized for pattern in FORBIDDEN):
        return True
    for token in text.split():
        if len(token) >= 12 and token.replace("=", "").isalnum():
            try:
                decoded = base64.b64decode(token + "===").decode("utf-8", errors="ignore").lower()
                if "ecole_" in decoded or "nom" in decoded:
                    return True
            except Exception:
                continue
    return False


def _guard(sql):
    try:
        statements = [statement for statement in sqlglot.parse(sql, read="spark") if statement is not None]
    except ParseError as exc:
        return False, f"syntaxe: {exc}", None
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        return False, "SELECT unique uniquement", None
    statement = statements[0]
    ctes = {item.alias_or_name.lower() for item in statement.find_all(exp.CTE) if item.alias_or_name}
    tables = []
    for table in statement.find_all(exp.Table):
        name, database = (table.name or "").lower(), (table.db or "").lower()
        if name in ctes and not database:
            continue
        if database != "gold" or name not in ALLOWED_GOLD:
            return False, f"table interdite: {database}.{name}", None
        tables.append(name)
    if not tables:
        return False, "aucune table gold", None
    for subquery in statement.find_all(exp.Select):
        for projection in subquery.expressions:
            if isinstance(projection, exp.Star) or (
                isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star)
            ):
                return False, "SELECT * interdit", None
    for function in statement.find_all(exp.Func):
        function_name = (function.sql_name() or "").lower() if hasattr(function, "sql_name") else ""
        if isinstance(function, exp.Anonymous):
            function_name = (function.name or "").lower()
        if function_name in FORBIDDEN_FUNCTIONS:
            return False, f"fonction interdite: {function_name}", None
    for column in statement.find_all(exp.Column):
        if column.name.lower() in {"nom", "nom_reel", "etablissement", "token", "id_source", "password", "secret"}:
            return False, f"colonne sensible: {column.name}", None
    for subquery in statement.find_all(exp.Select):
        for projection in subquery.expressions:
            for column in projection.find_all(exp.Column):
                if column.name.lower() in {"ecole_id", "candidat_id"}:
                    parent, in_aggregate = column.parent, False
                    while parent is not None and parent is not projection:
                        if isinstance(parent, (exp.AggFunc, exp.Count)):
                            in_aggregate = True
                            break
                        parent = parent.parent
                    if not in_aggregate:
                        return False, "identifiant brut interdit en sortie", None
    fact_tables = set(tables) & FACT_TABLES
    has_aggregate = any(
        isinstance(projection, exp.AggFunc) or projection.find(exp.AggFunc) is not None
        for projection in statement.expressions
    )
    if fact_tables and not has_aggregate:
        return False, "agrégation requise sur une table de faits", None
    uses_establishments = bool(set(tables) & ESTAB)
    for subquery in statement.find_all(exp.Select):
        if subquery.args.get("group") is None:
            continue
        having = subquery.args.get("having")
        safe_k = False
        if having is not None:
            for comparison in having.find_all(exp.GTE, exp.GT):
                right = comparison.expression
                if isinstance(right, exp.Literal) and right.is_int and int(right.this) >= K:
                    for count in comparison.this.find_all(exp.Count):
                        if uses_establishments and isinstance(count.this, exp.Distinct):
                            if any(isinstance(item, exp.Column) and item.name.lower() == "ecole_id" for item in count.this.expressions):
                                safe_k = True
                        elif isinstance(count.this, (exp.Star, exp.Column, exp.Distinct, exp.Literal)):
                            safe_k = True
        if not safe_k:
            return False, "HAVING k >= 5 manquant", None
    return True, "", statement.sql(dialect="spark")


with open(f"{landing_path}/nlq_catalog.json", encoding="utf-8") as handle:
    query_catalog = json.load(handle)
intent = None
normalized_question = _norm(question)
best_match = None
for item in query_catalog["intents"]:
    for keyword in item["keywords"]:
        normalized_keyword = _norm(keyword)
        if normalized_keyword and normalized_keyword in normalized_question:
            if best_match is None or len(normalized_keyword) > best_match[0]:
                best_match = (len(normalized_keyword), item["id"])
if best_match:
    intent = best_match[1]

result = {
    "request_id": request_id,
    "intent": intent,
    "refus": False,
    "erreur": None,
    "sql": None,
    "explication": None,
    "resultat": [],
}
if _refused(question):
    result["refus"] = True
    result["message"] = "Je ne peux pas fournir d’informations permettant de ré-identifier un établissement."
elif intent is None or intent not in query_catalog["queries"]:
    result["erreur"] = "Question non reconnue. Reformule-la avec un indicateur pris en charge (scores, compétences ou connectivité)."
elif not spark.catalog.tableExists(f"{catalog}.{gold_schema}.dim_candidat"):
    result["erreur"] = "Aucune table Gold publiée; exécutez d’abord le workflow BI."
else:
    template = query_catalog["queries"][intent]
    safe, reason, sql = _guard(template["sql"])
    if not safe:
        result["erreur"] = f"Requête bloquée par le garde-fou SQL: {reason}"
    else:
        result["sql"] = sql
        result["explication"] = template["explication"]
        executable = re.sub(
            r"\bgold\.",
            f"{catalog}.{gold_schema}.",
            sql,
            flags=re.IGNORECASE,
        )
        result["resultat"] = [
            row.asDict(recursive=True)
            for row in spark.sql(executable).limit(1000).collect()
        ]

dbutils.fs.mkdirs(f"{landing_path}/runs/nlq")
dbutils.fs.put(output_path, json.dumps(result, ensure_ascii=False, default=str), overwrite=True)
print(json.dumps({"request_id": request_id, "status": "TERMINE", "intent": intent}, ensure_ascii=False))
