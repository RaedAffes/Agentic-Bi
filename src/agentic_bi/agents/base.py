"""Base class shared by the 7 agents.

Each agent has a versioned prompt file, an explicit permission set and a
deterministic fallback. LLM output is advisory (narrative or candidate SQL
that is always verified by the deterministic tool layer before any write).
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from .. import audit, config
from ..llm import get_client


@dataclass
class AgentSpec:
    agent_id: str
    nom: str
    version_prompt: str
    prompt_file: str
    permissions: dict[str, list[str]] = field(default_factory=dict)
    exigences: list[str] = field(default_factory=list)


def _prompt_text(filename: str) -> str:
    path = config.PROMPTS_DIR / filename
    if not path.exists():
        raise FileNotFoundError(f"Prompt manquant: {path}")
    return path.read_text(encoding="utf-8")


def call_agent_llm(
    spec: AgentSpec,
    *,
    run_id: str,
    etape: str,
    context: dict[str, Any],
    fallback_text: str,
    json_mode: bool = False,
) -> tuple[str, dict[str, Any]]:
    """Call the configured LLM with pseudonymised metadata, else fallback."""
    system_prompt = _prompt_text(spec.prompt_file)
    user_prompt = (
        "Contexte pseudonymise (aucune donnee nominative):\n"
        + json.dumps(context, ensure_ascii=False, indent=2, default=str)
        + "\n\nReponds uniquement avec un objet JSON valide."
        if json_mode
        else "Contexte pseudonymise (aucune donnee nominative):\n"
        + json.dumps(context, ensure_ascii=False, indent=2, default=str)
    )
    client = get_client()
    result = client.complete(system_prompt, user_prompt, json_mode=json_mode) if client.available else None
    text = None
    used = False
    provider = "offline"
    model = "deterministic-policy"
    error = None
    if result is not None:
        provider, model, error = result.provider, result.model, result.error
        if result.text:
            candidate = result.text.strip()
            if not json_mode:
                text, used = candidate, True
            else:
                try:
                    json.loads(candidate)
                    text, used = candidate, True
                except json.JSONDecodeError:
                    error = "reponse_llm_json_invalide"
    if not used:
        text = fallback_text
    audit.log_exchange(
        run_id=run_id, agent_id=spec.agent_id, version_prompt=spec.version_prompt,
        provider=provider, model=model, system_prompt=system_prompt, user_prompt=user_prompt,
        response=text, used_llm=used, error=error,
    )
    return text, {"used_llm": used, "provider": provider, "model": model, "error": error}


def call_agent_llm_json(
    spec: AgentSpec,
    *,
    run_id: str,
    etape: str,
    context: dict[str, Any],
    fallback_obj: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    text, meta = call_agent_llm(
        spec, run_id=run_id, etape=etape, context=context,
        fallback_text=json.dumps(fallback_obj, ensure_ascii=False), json_mode=True,
    )
    try:
        parsed = json.loads(text)
        if not isinstance(parsed, dict):
            raise ValueError
        return parsed, meta
    except (json.JSONDecodeError, ValueError):
        return fallback_obj, {**meta, "used_llm": False, "error": meta.get("error") or "json_invalide"}
