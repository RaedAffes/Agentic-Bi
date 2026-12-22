"""Provider-agnostic OpenAI-compatible LLM client with an offline fallback.

When LLM_PROVIDER=offline (or no key is configured), agents run in
deterministic policy mode: every calculation is still executed by verifiable
code, and the narrative/LLM part is produced by a deterministic template.
When a key is configured, prompts are sent only with pseudonymised metadata
(never student data or real school names).
"""
from __future__ import annotations

import json
import urllib.error
import urllib.request
from dataclasses import dataclass

from . import config


@dataclass
class LLMResult:
    text: str | None
    used_llm: bool
    provider: str
    model: str
    error: str | None = None


class LLMClient:
    def __init__(self) -> None:
        self.provider = config.LLM_PROVIDER
        self.base_url = config.LLM_BASE_URL
        self.api_key = config.LLM_API_KEY
        self.model = config.LLM_MODEL
        self.timeout = config.LLM_TIMEOUT

    @property
    def available(self) -> bool:
        return self.provider not in ("offline", "none", "") and bool(self.api_key)

    def complete(self, system: str, user: str, json_mode: bool = False) -> LLMResult:
        """Call the chat completions endpoint. Never raises: returns error info."""
        if not self.available:
            return LLMResult(None, False, "offline", "deterministic-policy")
        payload = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "temperature": 0.0,
            "max_tokens": config.LLM_MAX_TOKENS,
        }
        if json_mode:
            payload["response_format"] = {"type": "json_object"}
        req = urllib.request.Request(
            url=f"{self.base_url}/chat/completions",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.api_key}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            text = data["choices"][0]["message"]["content"]
            return LLMResult(text, True, self.provider, self.model)
        except (urllib.error.URLError, urllib.error.HTTPError, KeyError, TimeoutError, json.JSONDecodeError) as exc:
            return LLMResult(None, False, self.provider, self.model, error=str(exc))


_CLIENT: LLMClient | None = None


def get_client() -> LLMClient:
    global _CLIENT
    if _CLIENT is None:
        _CLIENT = LLMClient()
    return _CLIENT


def reset_client() -> None:
    global _CLIENT
    _CLIENT = None
