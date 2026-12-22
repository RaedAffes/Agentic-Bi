"""Zero-knowledge protected SAS (deterministic, outside the agent zone).

Runs before A1, with access to the real school names:
  1. Unicode/case normalisation and abbreviation expansion
  2. TF-IDF / cosine entity resolution (deduplicate before pseudonymisation)
  3. HMAC-SHA256 pseudonymisation with a key stored in the protected vault
     (Databricks Secret Scope in production)
  4. Write pseudonymised staging files (ECOLE_XXXX / CAND_XXXXXX only)

No agent, prompt, log or agent-zone table receives a real school name or a raw
candidate identifier. The vault (`data/protected/vault.duckdb`) is the only
place where the mapping exists.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import re
import secrets
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity

from . import config

CONN_RAW = config.RAW_DIR / "connectivite_etablissements.csv"
SCORES_RAW = config.RAW_DIR / "score_par_competence.csv"

# Official governorate normalisation (accent-free, typo fixes, delegation -> governorate)
GOV_FIX = {
    "mnastir": "monastir",
    "mednine": "medenine",
    "kef": "le kef",
    "matmata": "gabes",
}
PAYS_FIX = {"tunisie": "Tunisie", "tunis": "Tunisie", "tunise": "Tunisie"}

MACRO_REGION = {
    # Nord-Est
    "tunis": "Nord-Est", "ariana": "Nord-Est", "ben arous": "Nord-Est", "manouba": "Nord-Est",
    "nabeul": "Nord-Est", "zaghouan": "Nord-Est", "bizerte": "Nord-Est",
    # Nord-Ouest
    "beja": "Nord-Ouest", "jendouba": "Nord-Ouest", "le kef": "Nord-Ouest", "siliana": "Nord-Ouest",
    # Centre-Est
    "sousse": "Centre-Est", "monastir": "Centre-Est", "mahdia": "Centre-Est", "sfax": "Centre-Est",
    # Centre-Ouest
    "kairouan": "Centre-Ouest", "kasserine": "Centre-Ouest", "sidi bouzid": "Centre-Ouest",
    # Sud-Est
    "gabes": "Sud-Est", "medenine": "Sud-Est", "tataouine": "Sud-Est",
    # Sud-Ouest
    "gafsa": "Sud-Ouest", "tozeur": "Sud-Ouest", "kebili": "Sud-Ouest",
}

SCHOOL_TYPES = ["ecole primaire", "ecole preparatoire", "college", "lycee"]


# ---------------------------------------------------------------------------
# Normalisation helpers (also used by A2 quality through import)
# ---------------------------------------------------------------------------
def strip_accents_lower(value: Any) -> str:
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return ""
    s = str(value)
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii")
    return s.lower()


def normalize_token_text(value: Any) -> str:
    s = strip_accents_lower(value)
    s = re.sub(r"[^a-z0-9]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def canon_school_name(value: Any) -> str:
    s = normalize_token_text(value)
    s = re.sub(r"\be p\b", "ep", s)
    s = re.sub(r"\bep\b", "ecole preparatoire", s)
    s = re.sub(r"\becole prep\b", "ecole preparatoire", s)
    s = re.sub(r"\becole preparatoire\b", "ecole preparatoire", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def school_type(canon: str) -> str | None:
    for t in SCHOOL_TYPES:
        if canon.startswith(t) or f" {t} " in f" {canon} ":
            return t
    return None


def normalize_gouvernorat(value: Any) -> str:
    s = normalize_token_text(value)
    return GOV_FIX.get(s, s)


def normalize_pays(value: Any) -> str:
    s = strip_accents_lower(value).strip()
    return PAYS_FIX.get(s, s.title() if s else "")


def macro_region(gouvernorat: str) -> str:
    return MACRO_REGION.get(normalize_gouvernorat(gouvernorat), "Autre")


# ---------------------------------------------------------------------------
# HMAC and vault
# ---------------------------------------------------------------------------
def load_hmac_key() -> bytes:
    env_key = config.os.getenv("BI_HMAC_KEY") if hasattr(config, "os") else None
    import os

    env_key = os.getenv("BI_HMAC_KEY")
    if env_key:
        return env_key.encode("utf-8")
    if config.HMAC_KEY_FILE.exists():
        return config.HMAC_KEY_FILE.read_text(encoding="utf-8").strip().encode("utf-8")
    key = secrets.token_urlsafe(48)
    config.PROTECTED_DIR.mkdir(parents=True, exist_ok=True)
    config.HMAC_KEY_FILE.write_text(key, encoding="utf-8")
    return key.encode("utf-8")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Vault:
    """Protected mapping (real canonical name <-> pseudonym). Never in agent zone."""

    def __init__(self, db_path: Path | str | None = None) -> None:
        self.db_path = str(db_path or config.VAULT_DB)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.key = load_hmac_key()
        con = self._con()
        try:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS ecole_vault (
                    ecole_id VARCHAR PRIMARY KEY, token VARCHAR UNIQUE,
                    nom_canonique VARCHAR, cree_le VARCHAR
                )
                """
            )
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS candidat_vault (
                    candidat_id VARCHAR PRIMARY KEY, token VARCHAR UNIQUE,
                    id_source VARCHAR, cree_le VARCHAR
                )
                """
            )
        finally:
            con.close()

    def _con(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(self.db_path)

    def token(self, namespace: str, value: str) -> str:
        return hmac.new(self.key, f"{namespace}:{value}".encode("utf-8"), hashlib.sha256).hexdigest()[:24]

    # -- schools ---------------------------------------------------------
    def pseudonymize_schools(self, canonical_names: list[str]) -> dict[str, str]:
        """Stable label allocation ordered by HMAC token (deterministic)."""
        tokens = {self.token("ecole", c): c for c in sorted(set(canonical_names))}
        con = self._con()
        try:
            existing = {r[0]: r[1] for r in con.execute("SELECT token, ecole_id FROM ecole_vault").fetchall()}
            new_tokens = sorted(t for t in tokens if t not in existing)
            max_num = 0
            for label in existing.values():
                m = re.search(r"(\d+)$", label)
                if m:
                    max_num = max(max_num, int(m.group(1)))
            rows = []
            for tok in new_tokens:
                max_num += 1
                label = f"ECOLE_{max_num:04d}"
                existing[tok] = label
                rows.append((label, tok, tokens[tok], _now()))
            if rows:
                con.executemany("INSERT INTO ecole_vault VALUES (?,?,?,?)", rows)
            token_to_label = {r[0]: r[1] for r in con.execute("SELECT token, ecole_id FROM ecole_vault").fetchall()}
        finally:
            con.close()
        return {canon: token_to_label[self.token("ecole", canon)] for canon in set(canonical_names)}

    def _label_for_token(self, tok: str) -> str:
        con = self._con()
        try:
            return con.execute("SELECT ecole_id FROM ecole_vault WHERE token=?", [tok]).fetchone()[0]
        finally:
            con.close()

    def pseudonymize_candidates(self, raw_ids: list[str]) -> dict[str, str]:
        tokens = {self.token("candidat", r): r for r in sorted(set(raw_ids))}
        con = self._con()
        try:
            existing = {r[0]: r[1] for r in con.execute("SELECT token, candidat_id FROM candidat_vault").fetchall()}
            new_tokens = sorted(t for t in tokens if t not in existing)
            max_num = 0
            for label in existing.values():
                m = re.search(r"(\d+)$", label)
                if m:
                    max_num = max(max_num, int(m.group(1)))
            rows = []
            for tok in new_tokens:
                max_num += 1
                label = f"CAND_{max_num:06d}"
                existing[tok] = label
                rows.append((label, tok, tokens[tok], _now()))
            if rows:
                con.executemany("INSERT INTO candidat_vault VALUES (?,?,?,?)", rows)
            token_to_label = {r[0]: r[1] for r in con.execute("SELECT token, candidat_id FROM candidat_vault").fetchall()}
        finally:
            con.close()
        return {raw: token_to_label[self.token("candidat", raw)] for raw in set(raw_ids)}

    def _cand_label(self, tok: str) -> str:
        con = self._con()
        try:
            return con.execute("SELECT candidat_id FROM candidat_vault WHERE token=?", [tok]).fetchone()[0]
        finally:
            con.close()

    def real_name(self, ecole_id: str) -> str | None:
        con = self._con()
        try:
            row = con.execute("SELECT nom_canonique FROM ecole_vault WHERE ecole_id=?", [ecole_id]).fetchone()
            return row[0] if row else None
        finally:
            con.close()

    def all_real_names(self) -> list[str]:
        con = self._con()
        try:
            return [r[0] for r in con.execute("SELECT nom_canonique FROM ecole_vault").fetchall()]
        finally:
            con.close()

    def school_reference(self) -> list[tuple[str, str]]:
        """(canonical_name, ecole_id) for protected-zone matching only."""
        con = self._con()
        try:
            return con.execute("SELECT nom_canonique, ecole_id FROM ecole_vault ORDER BY ecole_id").fetchall()
        finally:
            con.close()


# ---------------------------------------------------------------------------
# TF-IDF entity resolution (protected zone)
# ---------------------------------------------------------------------------
def cluster_schools(
    raw_names: list[str],
    gouvernorats: list[str],
    threshold: float = config.TFIDF_THRESHOLD,
    strong_threshold: float = config.TFIDF_STRONG_THRESHOLD,
) -> tuple[list[int], dict[str, Any]]:
    """Return a cluster index per row and merge statistics (no names in stats)."""
    canon = [canon_school_name(n) for n in raw_names]
    govs = [normalize_gouvernorat(g) for g in gouvernorats]
    n = len(canon)
    vec = TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4), min_df=1, sublinear_tf=True)
    matrix = vec.fit_transform(canon)
    sim = cosine_similarity(matrix)

    parent = list(range(n))

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[rb] = ra

    merges = 0
    for i in range(n):
        for j in range(i + 1, n):
            ti, tj = school_type(canon[i]), school_type(canon[j])
            if ti and tj and ti != tj:
                continue
            s = float(sim[i, j])
            if canon[i] == canon[j] or (s >= threshold and govs[i] == govs[j]) or s >= strong_threshold:
                union(i, j)
                merges += 1

    roots = [find(i) for i in range(n)]
    # Deterministic cluster representative: most frequent canonical, then lexicographic.
    groups: dict[int, list[int]] = {}
    for i, r in enumerate(roots):
        groups.setdefault(r, []).append(i)
    rep_for_root = {}
    for r, idxs in groups.items():
        counts: dict[str, int] = {}
        for i in idxs:
            counts[canon[i]] = counts.get(canon[i], 0) + 1
        rep_for_root[r] = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
    root_to_cluster = {r: k for k, r in enumerate(sorted(groups, key=lambda r: rep_for_root[r]))}
    cluster_ids = [root_to_cluster[roots[i]] for i in range(n)]
    cluster_keys = [rep_for_root[roots[i]] for i in range(n)]
    stats = {
        "lignes_source": n,
        "noms_uniques_bruts": len(set(raw_names)),
        "noms_canoniques_uniques": len(set(canon)),
        "etablissements_uniques_apres_rapprochement": len(groups),
        "paires_fusionnees": merges,
        "seuil_tfidf": threshold,
        "seuil_fort": strong_threshold,
    }
    return cluster_ids, {"stats": stats, "cluster_keys": cluster_keys, "canon": canon}


def match_external_names(
    names: list[str],
    governances: list[str] | None,
    vault: Vault,
    threshold: float = config.TFIDF_THRESHOLD,
) -> list[dict[str, Any]]:
    """Match external names (from a second source) to known pseudonyms.

    Used when a source file carries a school-name column. TF-IDF/cosine runs
    here, inside the protected zone, before any transfer to Bronze. Returns
    only ecole_id and score, never real names.
    """
    refs = vault.school_reference()
    if not refs:
        return [{"ecole_id": None, "score": 0.0, "statut": "reference_vide"} for _ in names]
    ref_canon = [r[0] for r in refs]
    ref_ids = [r[1] for r in refs]
    q_canon = [canon_school_name(n) for n in names]
    vec = TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4), min_df=1, sublinear_tf=True)
    matrix = vec.fit_transform(ref_canon + q_canon)
    ref_m = matrix[: len(ref_canon)]
    q_m = matrix[len(ref_canon):]
    sim = cosine_similarity(q_m, ref_m)
    out: list[dict[str, Any]] = []
    for i in range(len(names)):
        scores = sim[i]
        order = np.argsort(-scores)
        best = int(order[0])
        best_score = float(scores[best])
        second = float(scores[int(order[1])]) if len(order) > 1 else 0.0
        ambiguous = (best_score - second) < 0.01 and best_score < config.TFIDF_STRONG_THRESHOLD
        if best_score >= threshold and not ambiguous:
            out.append({"ecole_id": ref_ids[best], "score": round(best_score, 4), "statut": "rapproche"})
        else:
            out.append({"ecole_id": None, "score": round(best_score, 4), "statut": "ambigu" if ambiguous else "non_rapproche"})
    return out


# ---------------------------------------------------------------------------
# SAS entry point
# ---------------------------------------------------------------------------
def run_sas(run_id: str, db_path: Path | str | None = None) -> dict[str, Any]:
    """Deterministically pseudonymise both sources into data/staging."""
    vault = Vault()
    config.STAGING_DIR.mkdir(parents=True, exist_ok=True)

    # ---- connectivity ----
    conn_df = pd.read_csv(CONN_RAW, dtype=str, keep_default_na=False)
    raw_names = conn_df["Etablissement"].tolist()
    gouvs = conn_df["Gouvernorat"].tolist()
    cluster_ids, cluster_info = cluster_schools(raw_names, gouvs)
    cluster_keys: list[str] = cluster_info["cluster_keys"]
    school_map = vault.pseudonymize_schools(cluster_keys)

    conn_out = pd.DataFrame({
        "source_ligne": np.arange(2, len(conn_df) + 2),
        "ecole_id": [school_map[k] for k in cluster_keys],
        "cluster_id": cluster_ids,
        "cluster_taille": [sum(1 for c in cluster_ids if c == cid) for cid in cluster_ids],
        "region_source": conn_df["Region_etablissement"].str.strip(),
        "pays_source": conn_df["Pays"].str.strip(),
        "annee_source": conn_df["Year"].str.strip(),
        "gouvernorat_source": conn_df["Gouvernorat"].str.strip(),
        "connexion_source": conn_df["Connexion de l'etablissement"].str.strip(),
        "couverture_source": conn_df["couverture d'internet"].str.strip(),
        "qualification_source": conn_df["Qualification"].str.strip(),
        "connectivite_ancienne_source": conn_df["Connectivité"].str.strip(),
    })
    conn_staging = config.STAGING_DIR / "connectivite_pseudonymisee.csv"
    conn_out.to_csv(conn_staging, index=False, encoding="utf-8")

    # ---- scores ----
    sc_df = pd.read_csv(SCORES_RAW, dtype=str, keep_default_na=False)
    raw_ids = sc_df["id_candidat"].str.strip().tolist()
    cand_map = vault.pseudonymize_candidates(raw_ids)
    score_out = sc_df.copy()
    score_out.insert(0, "candidat_id", [cand_map[r] for r in raw_ids])
    score_out.insert(1, "source_ligne", np.arange(2, len(sc_df) + 2))
    score_out.insert(2, "id_format_scientifique", [bool(re.search(r"E\+", r, flags=re.I)) for r in raw_ids])
    score_out = score_out.drop(columns=["id_candidat"])

    # Optional join to connectivity when the scores file carries a school column.
    join_report: dict[str, Any] = {"colonne_etablissement_detectee": False}
    school_col = next((c for c in sc_df.columns if normalize_token_text(c) in ("etablissement", "ecole", "nom etablissement")), None)
    if school_col is not None:
        matches = match_external_names(sc_df[school_col].tolist(), None, vault)
        score_out["ecole_id"] = [m["ecole_id"] for m in matches]
        score_out["score_rapprochement_nom"] = [m["score"] for m in matches]
        join_report = {
            "colonne_etablissement_detectee": True,
            "lignes_rapprochees": sum(1 for m in matches if m["ecole_id"]),
            "lignes_non_rapprochees": sum(1 for m in matches if not m["ecole_id"]),
            "taux_rapprochement": round(sum(1 for m in matches if m["ecole_id"]) / max(len(matches), 1), 4),
        }
    elif "ecole_id" not in score_out.columns:
        score_out["ecole_id"] = None
        join_report = {
            "colonne_etablissement_detectee": False,
            "statut": "jointure_score_connectivite_non_executable",
            "raison": "Le fichier de scores fourni (id_candidat + 9 competences) ne contient aucune colonne etablissement.",
        }

    scores_staging = config.STAGING_DIR / "scores_pseudonymises.csv"
    score_out.to_csv(scores_staging, index=False, encoding="utf-8")

    report = {
        "run_id": run_id,
        "timestamp": _now(),
        "connectivite": {
            **cluster_info["stats"],
            "lignes_staging": int(len(conn_out)),
            "pseudonymes_uniques": int(conn_out["ecole_id"].nunique()),
        },
        "scores": {
            "lignes_source": int(len(sc_df)),
            "lignes_staging": int(len(score_out)),
            "pseudonymes_candidats_uniques": int(score_out["candidat_id"].nunique()),
            "ids_scientific_notation": int(score_out["id_format_scientifique"].sum()),
        },
        "jointure_scores_connectivite": join_report,
        "fichiers_staging": [str(conn_staging), str(scores_staging)],
        "zone_protegee": "Les noms reels et identifiants sources restent dans le coffre chiffre/restreint (vault).",
    }
    out_path = config.OUTPUTS_DIR / "sas_report.json"
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report
