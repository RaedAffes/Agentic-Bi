"""Quick data profiling used to design the quality rules."""
from __future__ import annotations

import pandas as pd
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 50)

conn = pd.read_csv(RAW / "connectivite_etablissements.csv", dtype=str, keep_default_na=False)
sc = pd.read_csv(RAW / "score_par_competence.csv", dtype=str, keep_default_na=False)

print("=== CONNECTIVITE ===", conn.shape)
print(conn.columns.tolist())
for c in conn.columns:
    vals = conn[c].str.strip()
    print(f"\n-- {c}: n_unique={vals.nunique()} empty={(vals=='').sum()}")
    print(vals.value_counts().head(15).to_dict())

print("\n=== duplicate etablissement+year ===", conn.duplicated(subset=["Etablissement", "Year"]).sum())
print("dup etablissement only:", conn.duplicated(subset=["Etablissement"]).sum())
print("unique etab:", conn["Etablissement"].str.strip().str.lower().nunique())

print("\n=== SCORES ===", sc.shape)
print(sc.columns.tolist())
for c in sc.columns:
    vals = sc[c].str.strip()
    print(f"-- {c}: empty={(vals=='').sum()} nunique={vals.nunique()}")
num_cols = sc.columns[1:]
for c in num_cols:
    v = pd.to_numeric(sc[c], errors="coerce")
    print(f"{c}: nonnum={v.isna().sum()} min={v.min()} max={v.max()} mean={v.mean():.2f} zeros={(v==0).sum()}")
print("duplicate id_candidat:", sc["id_candidat"].duplicated().sum())
ids = sc["id_candidat"].str.strip()
print("ids with E+:", ids.str.contains("E\\+", regex=True).sum(), ids[ids.str.contains("E\\+", regex=True)].tolist())
print("id length distribution:", ids.str.len().value_counts().sort_index().to_dict())
print("sample ids:", ids.head(5).tolist())
