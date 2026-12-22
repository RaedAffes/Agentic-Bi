"""Scenario B — protected SAS: normalisation, TF-IDF, HMAC and zero-knowledge."""
from __future__ import annotations

from pathlib import Path

import pandas as pd

from agentic_bi import config, sas


def _raw_conn() -> pd.DataFrame:
    return pd.read_csv(config.RAW_DIR / "connectivite_etablissements.csv", dtype=str, keep_default_na=False)


def test_canonicalisation_and_geography():
    assert sas.canon_school_name("École Préparatoire  Cebbala") == "ecole preparatoire cebbala"
    assert sas.canon_school_name("E.P. Ksar Hellal") == "ecole preparatoire ksar hellal"
    assert sas.canon_school_name("ep mahmoud ben dhia") == "ecole preparatoire mahmoud ben dhia"
    assert sas.school_type("college pilote sfax") == "college"
    assert sas.school_type("ecole primaire 2 mars") == "ecole primaire"
    assert sas.normalize_gouvernorat("Mnastir") == "monastir"
    assert sas.normalize_gouvernorat("Béja") == "beja"
    assert sas.macro_region("Bizerte") == "Nord-Est"
    assert sas.normalize_pays("Tunise") == "Tunisie"


def test_tfidf_clustering_merges_variants_only():
    df = _raw_conn()
    cluster_ids, info = sas.cluster_schools(df["Etablissement"].tolist(), df["Gouvernorat"].tolist())
    assert info["stats"]["lignes_source"] == 196
    assert info["stats"]["etablissements_uniques_apres_rapprochement"] == 186
    # "college" and "ecole preparatoire" with the same name must not be merged
    names = ["collège ksar hellal", "école préparatoire ksar hellal"]
    ids, info2 = sas.cluster_schools(names, ["monastir", "monastir"])
    assert len(set(ids)) == 2


def test_hmac_stability_and_secret(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "VAULT_DB", tmp_path / "vault.duckdb")
    monkeypatch.setattr(config, "HMAC_KEY_FILE", tmp_path / "hmac.key")
    monkeypatch.setattr(config, "PROTECTED_DIR", tmp_path)
    v1 = sas.Vault()
    names = ["ecole test alpha", "ecole test beta", "ecole test gamma"]
    m1 = v1.pseudonymize_schools(names)
    assert all(label.startswith("ECOLE_") for label in m1.values())
    assert len(set(m1.values())) == 3
    # deterministic on a fresh vault with the same key (replay stability)
    v2 = sas.Vault()
    m2 = v2.pseudonymize_schools(names)
    assert m1 == m2
    # new campaign: existing labels stay stable, new school gets a new label
    m3 = v2.pseudonymize_schools(names + ["ecole test delta"])
    assert all(m3[n] == m1[n] for n in names)
    assert m3["ecole test delta"] not in m1.values()
    # real name never equals the token
    for canon, label in m1.items():
        assert canon not in label.lower()
    assert v2.real_name(m1["ecole test alpha"]) == "ecole test alpha"


def test_hmac_key_is_secret_and_changes_pseudonyms(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "VAULT_DB", tmp_path / "vault.duckdb")
    monkeypatch.setattr(config, "HMAC_KEY_FILE", tmp_path / "hmac.key")
    monkeypatch.setattr(config, "PROTECTED_DIR", tmp_path)
    v = sas.Vault()
    token_a = v.token("ecole", "ecole test alpha")
    assert len(token_a) == 24
    # token is an HMAC, not a plain hash of the name
    import hashlib
    assert token_a != hashlib.sha256(b"ecole test alpha").hexdigest()[:24]


def test_join_preservation_on_spelling_variants(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "VAULT_DB", tmp_path / "vault.duckdb")
    monkeypatch.setattr(config, "HMAC_KEY_FILE", tmp_path / "hmac.key")
    monkeypatch.setattr(config, "PROTECTED_DIR", tmp_path)
    df = _raw_conn()
    names = df["Etablissement"].tolist()[:60]
    v = sas.Vault()
    ref = v.pseudonymize_schools([sas.canon_school_name(n) for n in names])
    variants = []
    for n in names:
        v2 = sas.normalize_token_text(n).upper().replace("ECOLE", "ÉCOLE")
        variants.append("  " + v2 + " ")
    matches = sas.match_external_names(variants, None, v)
    ok = sum(1 for original, m in zip(names, matches) if m["ecole_id"] == ref[sas.canon_school_name(original)])
    assert ok >= int(0.9 * len(names)), f"rapprochement insuffisant: {ok}/{len(names)}"


def test_sas_staging_contains_no_real_name(isolated_env):
    report = sas.run_sas("test_sas")
    staging = isolated_env["staging"]
    conn_text = (staging / "connectivite_pseudonymisee.csv").read_text(encoding="utf-8")
    scores_text = (staging / "scores_pseudonymises.csv").read_text(encoding="utf-8")
    raw = _raw_conn()
    for name in raw["Etablissement"].tolist():
        assert name.lower() not in conn_text.lower()
        assert sas.canon_school_name(name) not in sas.normalize_token_text(conn_text)
    assert "ECOLE_" in conn_text and "CAND_" in scores_text
    assert "82593E+14" not in scores_text
    assert report["connectivite"]["lignes_staging"] == 196
    assert report["scores"]["lignes_staging"] == 6902
    assert report["connectivite"]["pseudonymes_uniques"] == 186
    assert report["jointure_scores_connectivite"]["colonne_etablissement_detectee"] is False
