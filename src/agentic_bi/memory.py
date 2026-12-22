"""Human-validated error memory (Delta table `memory.erreurs`).

Agents consult validated corrections before generating code on a new campaign.
New corrections are proposed by A6 with status `en_attente`; they become usable
only after human approval (gate HM) which sets status `valide`.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pandas as pd

from . import db


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


COLUMNS = [
    "id", "type_erreur", "cause", "correctif_verifie", "agent_concerne",
    "statut", "propose_par", "date_proposition", "validateur", "date_validation",
]


def ensure_table(db_path=None) -> None:
    con = db.connect(db_path)
    try:
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS memory.erreurs (
                id VARCHAR, type_erreur VARCHAR, cause VARCHAR,
                correctif_verifie VARCHAR, agent_concerne VARCHAR,
                statut VARCHAR, propose_par VARCHAR, date_proposition VARCHAR,
                validateur VARCHAR, date_validation VARCHAR
            )
            """
        )
    finally:
        con.close()


def list_errors(statut: str | None = None, db_path=None) -> pd.DataFrame:
    ensure_table(db_path)
    if statut:
        return db.query("SELECT * FROM memory.erreurs WHERE statut=? ORDER BY id", [statut], db_path)
    return db.query("SELECT * FROM memory.erreurs ORDER BY id", db_path=db_path)


def propose(
    *,
    id: str,
    type_erreur: str,
    cause: str,
    correctif_verifie: str,
    agent_concerne: str,
    propose_par: str = "A6",
    db_path=None,
) -> bool:
    """Insert a pending correction. Returns False if the id already exists."""
    ensure_table(db_path)
    existing = db.scalar("SELECT COUNT(*) FROM memory.erreurs WHERE id=?", [id], db_path)
    if existing:
        return False
    con = db.connect(db_path)
    try:
        con.execute(
            "INSERT INTO memory.erreurs VALUES (?,?,?,?,?,?,?,?,?,?)",
            [id, type_erreur, cause, correctif_verifie, agent_concerne, "en_attente", propose_par, _now(), None, None],
        )
    finally:
        con.close()
    return True


def promote_pending(validateur: str, db_path=None) -> int:
    """Human approval gate HM: promote every pending entry to validated."""
    ensure_table(db_path)
    n = int(db.scalar("SELECT COUNT(*) FROM memory.erreurs WHERE statut='en_attente'", db_path=db_path) or 0)
    if n:
        db.execute(
            "UPDATE memory.erreurs SET statut='valide', validateur=?, date_validation=? WHERE statut='en_attente'",
            [validateur, _now()],
            db_path,
        )
    return n


def validated_corrections(agent: str | None = None, db_path=None) -> list[dict[str, Any]]:
    ensure_table(db_path)
    df = list_errors("valide", db_path)
    if agent:
        df = df[df["agent_concerne"].isin([agent, "TOUS"])]
    return df.to_dict(orient="records")


def seed_reference_corrections(validateur: str, db_path=None) -> int:
    """Seed the corrections discovered by data profiling, validated at H1.

    These are deterministic data facts verified by code and tests. They are
    reused on replay (BR7) so that agents do not repeat the same mistakes.
    """
    entries = [
        (
            "MEM-001", "ENCodage/ID scientifique",
            "17 identifiants candidats ont ete convertis en notation scientifique (ex: 82593E+14) par le tableur source.",
            "Conserver l'identifiant comme texte, marquer id_format_scientifique=1 et pseudonymiser avant tout usage agent.",
            "A1/A2",
        ),
        (
            "MEM-002", "Typos pays",
            "Le pays contient 3 orthographes: Tunisie, Tunis, Tunise.",
            "Normaliser pays vers 'Tunisie' et tracer la valeur source.",
            "A2",
        ),
        (
            "MEM-003", "Variantes gouvernorat",
            "Le gouvernorat contient accents et typos (beja/béja, mnastir, mednine, kef, kebili/kébili, gabès, matmata).",
            "Appliquer la table de normalisation des gouvernorats validee au H1 avant construction de Dim_Geographie.",
            "A2",
        ),
        (
            "MEM-004", "Colonne Connectivité source corrompue",
            "La colonne Connectivité d'origine contient 0/1 et une valeur 0.6025 incompatible avec la regle metier.",
            "Ne jamais reutiliser la colonne source; recalculer etat_connectivite via la regle metier officielle et tracer l'incoherence.",
            "A2",
        ),
        (
            "MEM-005", "Qualification rurale",
            "La qualification contient 'rurale' (9 lignes) au lieu de 'rural'.",
            "Normaliser 'rurale' -> 'rural' et tracer la correction.",
            "A2",
        ),
        (
            "MEM-006", "Valeurs negatives de score",
            "Un candidat presente 3 scores negatifs (-2.7, -1.4, -0.4), hors plage [0;200].",
            "Mettre les valeurs hors plage a NULL, marquer valeur_hors_plage=1 et ne pas les imputer.",
            "A2/A3",
        ),
        (
            "MEM-007", "Doublons apres rapprochement",
            "Le rapprochement TF-IDF fusionne des orthographes d'un meme etablissement (variantes de ponctuation, d'accents ou d'abreviation).",
            "Dedupliquer sur (ecole_id, annee) apres agregation des attributs par mode et tracer les conflits.",
            "A1/A2",
        ),
        (
            "MEM-008", "Ambiguite colonne qualification",
            "La colonne 'Qualification' contient le milieu (rural/urbain) et non la generation reseau; le 4G est dans 'couverture d'internet'.",
            "La regle metier 'qualification du reseau 4G' s'applique a couverture d'internet contenant 4G; valider au H1.",
            "A2",
        ),
    ]
    ensure_table(db_path)
    added = 0
    for eid, typ, cause, corr, agent in entries:
        if propose(id=eid, type_erreur=typ, cause=cause, correctif_verifie=corr, agent_concerne=agent, propose_par="profilage-H1", db_path=db_path):
            added += 1
    if added:
        # H1 human validation of schema and known anomalies validates these corrections.
        db.execute(
            "UPDATE memory.erreurs SET statut='valide', validateur=?, date_validation=? WHERE propose_par='profilage-H1'",
            [validateur, _now()],
            db_path,
        )
    return added
