"""Scenario B — leak scanner detects a planted name and never returns it."""
from __future__ import annotations

from agentic_bi import config, leak_scan, sas


def test_leak_scan_detects_planted_name_without_echoing_it(isolated_env):
    sas.run_sas("test_leak")
    out = isolated_env["outputs"]
    clean = leak_scan.scan(scan_db=True, db_path=isolated_env["db"])
    assert clean["occurrences"] == 0, clean
    # plant a real name in an output file (simulating a leak)
    vault = sas.Vault()
    real = vault.real_name("ECOLE_0001")
    (out / "fuite_simulee.txt").write_text(f"Ce journal contient le nom reel: {real}", encoding="utf-8")
    dirty = leak_scan.scan(scan_db=False, db_path=isolated_env["db"])
    assert dirty["occurrences"] >= 1
    assert dirty["statut"] == "FUITE_DETECTEE"
    # the report must not echo the real name
    assert real not in str(dirty).lower()
    (out / "fuite_simulee.txt").unlink()
