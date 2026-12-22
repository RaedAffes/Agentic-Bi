from __future__ import annotations

import asyncio

import pytest

from mcp import Client
from mcp.server import MCPServer

from agentic_bi import config, databricks_mcp, orchestrator


def test_langgraph_contains_all_pipeline_steps():
    graph = orchestrator._build_pipeline_graph()
    assert set(orchestrator.STEPS) <= set(graph.get_graph().nodes)


def test_mcp_discovery_requires_configured_server(monkeypatch):
    monkeypatch.setattr(config, "DATABRICKS_MCP_URL", "")
    with pytest.raises(RuntimeError, match="DATABRICKS_MCP_URL"):
        asyncio.run(databricks_mcp.list_tools())


def test_mcp_bearer_auth_requires_token(monkeypatch):
    monkeypatch.setattr(config, "DATABRICKS_MCP_URL", "https://example.invalid/mcp")
    monkeypatch.setattr(config, "DATABRICKS_MCP_AUTH", "bearer")
    monkeypatch.setattr(config, "DATABRICKS_MCP_TOKEN", "")
    with pytest.raises(RuntimeError, match="DATABRICKS_MCP_TOKEN"):
        databricks_mcp._new_client()


def test_mcp_tool_discovery_and_call_with_in_process_server(monkeypatch):
    server = MCPServer("test-server")

    @server.tool()
    def echo(message: str) -> dict[str, str]:
        return {"message": message}

    monkeypatch.setattr(databricks_mcp, "_new_client", lambda: Client(server))
    tools = asyncio.run(databricks_mcp.list_tools())
    assert [tool["name"] for tool in tools] == ["echo"]
    assert asyncio.run(databricks_mcp.call_tool("echo", {"message": "ok"})) == {"message": "ok"}
