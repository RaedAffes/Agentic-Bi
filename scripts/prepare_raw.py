"""Reconstruct clean UTF-8 CSV sources from the chat attachment extracts.

The attachment pipeline rendered the original CSV files as markdown tables.
This script parses those extracts and writes the two raw sources used by the
project. It is deterministic and must be run once (idempotent).
"""
from __future__ import annotations

import csv
import re
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ATT = ROOT / ".cloud-attachments"
RAW = ROOT / "data" / "raw"

CONN = ATT / "98fcf75ae366a834b26cfe3376d8655eea1860767ac0c031e86cff2201b00858.txt"
SCORES = ATT / "acfd57265cfe9044edbdc900dd2b4552a72b1a59e974f97fba2d919bfee971d6.txt"


def strip_md(line: str) -> list[str]:
    line = line.strip()
    if line.startswith("|"):
        line = line[1:]
    if line.endswith("|"):
        line = line[:-1]
    return [c.strip() for c in line.split("|")]


def parse_conn(path: Path) -> list[list[str]]:
    rows: list[list[str]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        cells = strip_md(line)
        if all(re.fullmatch(r"-+", c) for c in cells if c):
            continue
        rows.append(cells)
    header, data = rows[0], rows[1:]
    bad = [r for r in data if len(r) != len(header)]
    if bad:
        raise SystemExit(f"Connectivite: {len(bad)} rows with wrong width: {bad[:2]}")
    return [header] + data


def parse_scores(path: Path) -> list[list[str]]:
    lines = path.read_text(encoding="utf-8").splitlines()
    out: list[list[str]] = []
    widths = Counter()
    for line in lines[:4]:
        # metadata rows: "Sub skills of RL/SR;...", "Sub SR;...", header
        cells = strip_md(line)
        out.append(cells)
    data: list[list[str]] = []
    for line in lines[4:]:
        if not line.strip():
            continue
        cells = strip_md(line)
        # Markdown row cells are fragments of one semicolon-separated CSV row.
        joined = ";".join(c for c in cells if c != "")
        parts = [p.strip() for p in joined.split(";")]
        widths[len(parts)] += 1
        data.append(parts)
    # 17 rows carry an extra leading spreadsheet row marker ("1".."9").
    cleaned: list[list[str]] = []
    for r in data:
        if len(r) == 11 and r[0].isdigit():
            r = r[1:]
        cleaned.append(r)
    data = cleaned
    widths = Counter(len(r) for r in data)
    if set(widths) != {10}:
        raise SystemExit(f"Score rows with inconsistent width: {widths}")
    header_cells = out[-1]
    fields = [c.strip() for c in ";".join(header_cells).split(";") if c.strip()]
    if len(fields) != 10:
        raise SystemExit(f"Unexpected header: {fields}")
    return [fields] + data


def main() -> None:
    RAW.mkdir(parents=True, exist_ok=True)

    conn = parse_conn(CONN)
    with (RAW / "connectivite_etablissements.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerows(conn)

    scores = parse_scores(SCORES)
    with (RAW / "score_par_competence.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerows(scores)

    print(f"connectivite: {len(conn)-1} rows, {len(conn[0])} cols -> {RAW/'connectivite_etablissements.csv'}")
    print(f"scores: {len(scores)-1} rows, {len(scores[0])} cols -> {RAW/'score_par_competence.csv'}")
    print("score header:", scores[0])


if __name__ == "__main__":
    main()
