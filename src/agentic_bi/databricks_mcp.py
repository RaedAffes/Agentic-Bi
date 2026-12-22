"""Explicit, configurable client for a Databricks MCP server."""
from __future__ import annotations

from typing import Any

from mcp import Client
from mcp.client.oauth import BearerAuth, BrowserAuth

from . import config


def _new_client() -> Client:
    url = config.DATABRICKS_MCP_URL.strip()
    if not url:
        raise RuntimeError("DATABRICKS_MCP_URL n'est pas configure.")
    if not url.startswith(("https://", "http://")):
        raise ValueError("DATABRICKS_MCP_URL doit etre une URL HTTP(S).")

    auth_mode = config.DATABRICKS_MCP_AUTH
    if auth_mode == "browser":
        return Client(url, auth=BrowserAuth("Agentic BI"))
    if auth_mode == "bearer":
        token = config.DATABRICKS_MCP_TOKEN
        if not token:
            raise RuntimeError("DATABRICKS_MCP_TOKEN est requis avec DATABRICKS_MCP_AUTH=bearer.")
        return Client(url, auth=BearerAuth(token))
    if auth_mode == "none":
        return Client(url)
    raise ValueError("DATABRICKS_MCP_AUTH doit valoir browser, bearer ou none.")


async def list_tools() -> list[dict[str, Any]]:
    async with _new_client() as client:
        result = await client.list_tools()
    return [
        {
            "name": tool.name,
            "title": tool.title,
            "description": tool.description,
            "input_schema": tool.input_schema,
        }
        for tool in result.tools
    ]


async def call_tool(name: str, arguments: dict[str, Any]) -> Any:
    async with _new_client() as client:
        available = await client.list_tools()
        if name not in {tool.name for tool in available.tools}:
            raise ValueError(f"Outil MCP Databricks inconnu: {name}")
        result = await client.call_tool(name, arguments)

    if result.is_error:
        details = "; ".join(
            block.text for block in result.content if hasattr(block, "text")
        )
        raise RuntimeError(f"Echec de l'outil MCP Databricks '{name}': {details or 'erreur sans detail'}")
    if result.structured_content is not None:
        return result.structured_content
    return [
        block.text if hasattr(block, "text") else block.model_dump(mode="json")
        for block in result.content
    ]
