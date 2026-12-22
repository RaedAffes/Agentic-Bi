"""Command line interface for the Agentic BI project.

Usage examples:
  python -m agentic_bi run --auto-approve
  python -m agentic_bi run --run-id demo --inject-failure A2_qualite
  python -m agentic_bi resume --run-id demo --auto-approve
  python -m agentic_bi status --run-id demo
  python -m agentic_bi approve --run-id demo --gate H1 --validateur "Pr. X"
  python -m agentic_bi replay
  python -m agentic_bi leak-scan
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any

from . import audit, benchmark, config, databricks_mcp, db, leak_scan, memory, orchestrator
from .agents import a5_analyst, a7_powerbi


def _print(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2, default=str))


def cmd_run(args: argparse.Namespace) -> int:
    approve_fn = None
    if not args.auto_approve:
        def approve_fn(gate: str):  # noqa: E306
            desc = orchestrator.GATE_DESCRIPTIONS[gate]
            if not sys.stdin.isatty():
                return False, "non_interactif", f"Validation {gate} requise: utiliser approve ou --auto-approve"
            answer = input(f"\n[PORTE {gate}] {desc}\nApprouver ? [o/n]: ").strip().lower()
            if answer in ("o", "oui", "y", "yes"):
                name = input("Nom du validateur humain: ").strip() or "validateur"
                return True, name, "Validation interactive CLI"
            return False, "validateur", "Refusee en CLI"
    try:
        summary = orchestrator.run_pipeline(
            run_id=args.run_id, auto_approve=args.auto_approve,
            inject_failure=args.inject_failure, approve_fn=approve_fn, fresh=args.fresh,
        )
    except Exception as exc:
        print(f"ERREUR: {exc}", file=sys.stderr)
        return 2
    _print(summary)
    if summary.get("statut") == "EN_ATTENTE_VALIDATION":
        print(f"\nCommande d'approbation: {summary.get('commande')}")
        return 3
    return 0


def cmd_resume(args: argparse.Namespace) -> int:
    try:
        summary = orchestrator.resume_pipeline(args.run_id, auto_approve=args.auto_approve)
    except Exception as exc:
        print(f"ERREUR: {exc}", file=sys.stderr)
        return 2
    _print(summary)
    return 0 if summary.get("statut") == "TERMINE" else 3


def cmd_status(args: argparse.Namespace) -> int:
    _print(orchestrator.pipeline_status(args.run_id))
    return 0


def cmd_approve(args: argparse.Namespace) -> int:
    orchestrator.record_gate_decision(args.run_id, args.gate, "APPROUVE" if not args.reject else "REJETE",
                                      args.validateur, args.commentaire or "")
    print(f"Porte {args.gate} {'rejetee' if args.reject else 'approuvee'} pour {args.run_id}.")
    if not args.reject and args.resume:
        return cmd_resume(argparse.Namespace(run_id=args.run_id, auto_approve=args.auto_approve))
    return 0


def cmd_replay(args: argparse.Namespace) -> int:
    _print(orchestrator.replay_pipeline(use_llm=args.llm))
    return 0


def cmd_leak_scan(args: argparse.Namespace) -> int:
    report = leak_scan.scan(scan_db=True)
    _print(report)
    return 0 if report["occurrences"] == 0 else 1


def cmd_ask(args: argparse.Namespace) -> int:
    res = a5_analyst.ask(args.question, args.profil, config.active_run_id() or "cli_ask", use_llm=not args.offline)
    _print(res)
    return 0


def cmd_verify_audit(args: argparse.Namespace) -> int:
    _print(audit.verify_chain())
    return 0


def cmd_benchmark(args: argparse.Namespace) -> int:
    _print(benchmark.run_benchmark(args.run_id, use_llm=not args.offline))
    return 0


def cmd_build_powerbi(args: argparse.Namespace) -> int:
    try:
        result = a7_powerbi.run(
            args.run_id,
            output_dir=Path(args.output) if args.output else None,
        )
    except Exception as exc:
        print(f"ERREUR: {exc}", file=sys.stderr)
        return 2
    _print(result)
    return 0


def cmd_databricks_mcp_tools(args: argparse.Namespace) -> int:
    try:
        tools = asyncio.run(databricks_mcp.list_tools())
    except Exception as exc:
        print(f"ERREUR MCP Databricks: {exc}", file=sys.stderr)
        return 2
    _print({"server": config.DATABRICKS_MCP_URL, "tools": tools})
    return 0


def cmd_web(args: argparse.Namespace) -> int:
    import uvicorn

    uvicorn.run("agentic_bi.web:app", host="127.0.0.1", port=args.port, reload=False)
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="agentic-bi", description="Agentic BI - pipeline multi-agents gouverne")
    p.add_argument("--db", default=None, help="Chemin DuckDB du lakehouse (defaut: outputs/lakehouse.duckdb)")
    sub = p.add_subparsers(dest="command", required=True)

    pr = sub.add_parser("run", help="Executer le pipeline complet")
    pr.add_argument("--run-id", default=None)
    pr.add_argument("--auto-approve", action="store_true", help="Approuver automatiquement H1/H2/H3/HM (demo)")
    pr.add_argument("--inject-failure", default=None, choices=["sas", "A1_ingestion", "A2_qualite", "A3_imputation", "A3_mid", "A4_gold_dax", "A5_analyste", "A7_powerbi", "A6_auditeur"])
    pr.add_argument("--fresh", action="store_true", help="Reinitialiser l'etat du run")
    pr.set_defaults(func=cmd_run)

    pr = sub.add_parser("resume", help="Reprendre un run apres echec")
    pr.add_argument("--run-id", required=True)
    pr.add_argument("--auto-approve", action="store_true")
    pr.set_defaults(func=cmd_resume)

    pr = sub.add_parser("status", help="Etat d'un run")
    pr.add_argument("--run-id", required=True)
    pr.set_defaults(func=cmd_status)

    pr = sub.add_parser("approve", help="Enregistrer une decision humaine sur une porte")
    pr.add_argument("--run-id", required=True)
    pr.add_argument("--gate", required=True, choices=sorted(orchestrator.GATES))
    pr.add_argument("--validateur", required=True)
    pr.add_argument("--commentaire", default="")
    pr.add_argument("--reject", action="store_true")
    pr.add_argument("--resume", action="store_true")
    pr.add_argument("--auto-approve", action="store_true")
    pr.set_defaults(func=cmd_approve)

    pr = sub.add_parser("replay", help="Rejouer la chaine complete (BR7) et comparer les KPI")
    pr.add_argument("--llm", action="store_true")
    pr.set_defaults(func=cmd_replay)

    pr = sub.add_parser("leak-scan", help="Scanner les sorties/journaux contre les noms reels")
    pr.set_defaults(func=cmd_leak_scan)

    pr = sub.add_parser("ask", help="Poser une question en langage naturel a A5")
    pr.add_argument("--question", required=True)
    pr.add_argument("--profil", default="National")
    pr.add_argument("--offline", action="store_true")
    pr.set_defaults(func=cmd_ask)

    pr = sub.add_parser("verify-audit", help="Verifier la chaine de hash du journal d'audit")
    pr.set_defaults(func=cmd_verify_audit)

    pr = sub.add_parser("benchmark", help="Relancer le benchmark NL-to-SQL")
    pr.add_argument("--run-id", default="benchmark_cli")
    pr.add_argument("--offline", action="store_true")
    pr.set_defaults(func=cmd_benchmark)

    pr = sub.add_parser("build-powerbi", help="Generer le projet Power BI PBIP depuis Gold")
    pr.add_argument("--run-id", default="powerbi_cli")
    pr.add_argument("--output", default=None, help="Dossier de sortie du projet PBIP")
    pr.set_defaults(func=cmd_build_powerbi)

    pr = sub.add_parser("databricks-mcp-tools", help="Lister les outils du serveur MCP Databricks configure")
    pr.set_defaults(func=cmd_databricks_mcp_tools)

    pr = sub.add_parser("web", help="Lancer le tableau de bord local du pipeline")
    pr.add_argument("--port", default=8501, type=int)
    pr.set_defaults(func=cmd_web)
    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if getattr(args, "db", None):
        config.set_active_db(Path(args.db))
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
