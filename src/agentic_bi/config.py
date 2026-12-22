"""Central configuration for the Agentic BI project."""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env", override=False)

RAW_DIR = ROOT / "data" / "raw"
STAGING_DIR = ROOT / "data" / "staging"
PROTECTED_DIR = ROOT / "data" / "protected"
OUTPUTS_DIR = ROOT / "outputs"
PROMPTS_DIR = ROOT / "prompts"
DOCS_DIR = ROOT / "docs"
POWERBI_DIR = ROOT / "powerbi"

for _d in (STAGING_DIR, PROTECTED_DIR, OUTPUTS_DIR, PROTECTED_DIR / "quarantaine"):
    _d.mkdir(parents=True, exist_ok=True)

# --- Lakehouse (agent zone: pseudonyms only) -------------------------------
_DEFAULT_DB = OUTPUTS_DIR / "lakehouse.duckdb"
LAKEHOUSE_DB = Path(os.getenv("BI_LAKEHOUSE_DB", str(_DEFAULT_DB)))

# --- Protected vault (zero-knowledge boundary, never exposed to agents) ----
VAULT_DB = Path(os.getenv("BI_VAULT_DB", str(PROTECTED_DIR / "vault.duckdb")))
HMAC_KEY_FILE = PROTECTED_DIR / "hmac.key"

AUDIT_JSONL = OUTPUTS_DIR / "audit_log.jsonl"
EXCHANGES_JSONL = OUTPUTS_DIR / "agent_exchanges.jsonl"

# --- Business constants -----------------------------------------------------
K_ANON = int(os.getenv("BI_K_ANON", "5"))
SEED = int(os.getenv("BI_SEED", "42"))
SCORES_CAMPAIGN_YEAR = 2018
SCORE_VALID_MIN = 0.0
SCORE_VALID_MAX = 200.0  # plausible weighted-points ceiling, validated at H1
TFIDF_THRESHOLD = 0.90
TFIDF_STRONG_THRESHOLD = 0.96

# --- LLM provider (optional; offline deterministic mode when absent) --------
LLM_PROVIDER = os.getenv("LLM_PROVIDER", "offline").strip().lower()
LLM_BASE_URL = os.getenv("LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
LLM_API_KEY = os.getenv("LLM_API_KEY", "")
LLM_MODEL = os.getenv("LLM_MODEL", "gpt-4o-mini")
LLM_TIMEOUT = int(os.getenv("LLM_TIMEOUT", "60"))
LLM_MAX_TOKENS = int(os.getenv("LLM_MAX_TOKENS", "1200"))

# --- Databricks (for notebooks / Power BI / deployment) ---------------------
DATABRICKS_HOST = os.getenv("DATABRICKS_HOST", "")
DATABRICKS_TOKEN = os.getenv("DATABRICKS_TOKEN", "")
DATABRICKS_HTTP_PATH = os.getenv("DATABRICKS_HTTP_PATH", "")
DATABRICKS_CATALOG = os.getenv("DATABRICKS_CATALOG", "workspace")
DATABRICKS_SCHEMA_PREFIX = os.getenv("DATABRICKS_SCHEMA_PREFIX", "agentic_bi")
DATABRICKS_RAW_VOLUME = os.getenv(
    "DATABRICKS_RAW_VOLUME",
    f"/Volumes/{DATABRICKS_CATALOG}/agentic_bi_raw/raw",
)
DATABRICKS_LANDING_VOLUME = os.getenv(
    "DATABRICKS_LANDING_VOLUME",
    f"/Volumes/{DATABRICKS_CATALOG}/agentic_bi_landing/staging",
)
DATABRICKS_SECRET_SCOPE = os.getenv("DATABRICKS_SECRET_SCOPE", "agentic-bi")
DATABRICKS_MCP_URL = os.getenv("DATABRICKS_MCP_URL", "")
DATABRICKS_MCP_AUTH = os.getenv("DATABRICKS_MCP_AUTH", "browser").strip().lower()
DATABRICKS_MCP_TOKEN = os.getenv("DATABRICKS_MCP_TOKEN", "")
DATABRICKS_REMOTE_STATE = OUTPUTS_DIR / "databricks_remote_state.json"

# --- Active run context (set by the CLI / tests) ----------------------------
_ACTIVE_DB: Path = LAKEHOUSE_DB
_ACTIVE_RUN_ID: str = ""


def active_db() -> Path:
    return _ACTIVE_DB


def set_active_db(path: Path | str) -> None:
    global _ACTIVE_DB
    _ACTIVE_DB = Path(path)


def active_run_id() -> str:
    return _ACTIVE_RUN_ID


def set_active_run_id(run_id: str) -> None:
    global _ACTIVE_RUN_ID
    _ACTIVE_RUN_ID = run_id


def reset_active_db() -> None:
    set_active_db(LAKEHOUSE_DB)
