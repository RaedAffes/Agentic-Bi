"""Shared pytest fixtures: isolate the lakehouse, vault, staging and outputs."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from agentic_bi import config, db  # noqa: E402


@pytest.fixture()
def isolated_env(tmp_path, monkeypatch):
    out = tmp_path / "outputs"
    out.mkdir()
    staging = tmp_path / "staging"
    staging.mkdir()
    protected = tmp_path / "protected"
    protected.mkdir()
    powerbi = tmp_path / "powerbi"
    powerbi.mkdir()
    monkeypatch.setattr(config, "OUTPUTS_DIR", out)
    monkeypatch.setattr(config, "STAGING_DIR", staging)
    monkeypatch.setattr(config, "PROTECTED_DIR", protected)
    monkeypatch.setattr(config, "POWERBI_DIR", powerbi)
    monkeypatch.setattr(config, "VAULT_DB", protected / "vault.duckdb")
    monkeypatch.setattr(config, "HMAC_KEY_FILE", protected / "hmac.key")
    monkeypatch.setattr(config, "AUDIT_JSONL", out / "audit_log.jsonl")
    monkeypatch.setattr(config, "EXCHANGES_JSONL", out / "agent_exchanges.jsonl")
    monkeypatch.setattr(config, "LAKEHOUSE_DB", out / "lakehouse.duckdb")
    monkeypatch.setattr(config, "LLM_PROVIDER", "offline")
    monkeypatch.setattr(config, "LLM_API_KEY", "")
    config.reset_active_db()
    config.set_active_db(out / "lakehouse.duckdb")
    config._ACTIVE_RUN_ID = ""
    from agentic_bi import llm
    llm.reset_client()
    yield {
        "tmp": tmp_path, "outputs": out, "staging": staging,
        "protected": protected, "powerbi": powerbi, "db": out / "lakehouse.duckdb",
    }
    config.reset_active_db()
