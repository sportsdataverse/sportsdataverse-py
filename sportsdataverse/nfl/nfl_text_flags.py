"""Text-derived columns of the ESPN NFL play frame that its participants and stat flags do not carry.

ESPN's NFL text is the GSIS Gamebook text nflverse parses, so these follow nflfastR's columns:

- :func:`add_qb_hit`: ``qb_hit`` and ``qb_hit_1_player_name``. The Gamebook names a hit on the passer in
  brackets ("pass incomplete short left [T.Tuipulotu]"); nflverse also counts a sack with a credited sacker as a
  hit, except one out of bounds or with a fumble, which the stat feed scores as a sack only.
- :func:`fill_crew_from_text`: ``holder_player_name`` / ``long_snapper_player_name`` from "Holder-X" /
  "Center-X" where ESPN's participants name no holder or snapper (its ids stay null there).
"""

from __future__ import annotations

import polars as pl

#: A Gamebook short name ("S.Koch", "A.St. Brown" stops at "A.St"): first initial(s), a dot, the surname.
_SHORT_NAME = r"[A-Z][\w'\-]*\.[\w'\-]+"
_BRACKET_RE = r"\[([^\]]+)\]"
#: A sack credited to a defender: "sacked at KC 15 for -6 yards (A.Name)", "sacked at 50 for ...". A split sack
#: ("(sack split by A.Name and B.Name)") names the first, as nflverse's qb_hit_1_player_name does.
_CREDITED_SACK_RE = r"sacked at (?:[A-Z]{2,3} )?\d+ for -?\d+ yards? \((?:sack split by )?([^)]+?)(?: and [^)]+)?\)"


def add_qb_hit(df: pl.DataFrame) -> pl.DataFrame:
    """Add ``qb_hit`` (Int8 0/1) and ``qb_hit_1_player_name`` from the play text.

    Measured against nflverse ``model_pbp`` 2026 (``qb_hit`` from the stat feed): a hit is a bracketed name or
    a credited sack ("sacked ob" and a fumbling sack are not), never on a no-play. Needs ``text``, ``sack`` and
    ``penalty_no_play``.

    Args:
        df: The ESPN NFL play frame.

    Returns:
        ``df`` with the two columns added.
    """
    text = pl.col("text").fill_null("")
    bracket = text.str.extract(_BRACKET_RE, 1).str.strip_chars()
    sacker = (
        pl.when((pl.col("sack") == True) & ~text.str.contains("FUMBLES", literal=True))
        .then(text.str.extract(_CREDITED_SACK_RE, 1))
        .otherwise(None)
    )
    hitter = pl.when(pl.col("penalty_no_play") == True).then(None).otherwise(pl.coalesce(bracket, sacker))
    return df.with_columns(
        qb_hit=hitter.is_not_null().cast(pl.Int8),
        qb_hit_1_player_name=hitter,
    )


def fill_crew_from_text(df: pl.DataFrame) -> pl.DataFrame:
    """Fill a null ``holder_player_name`` / ``long_snapper_player_name`` from "Holder-X" / "Center-X".

    Args:
        df: The ESPN NFL play frame, after its participant slots.

    Returns:
        ``df`` with the two name columns filled where the text names the player.
    """
    text = pl.col("text").fill_null("")
    return df.with_columns(
        holder_player_name=pl.coalesce("holder_player_name", text.str.extract(rf"Holder-({_SHORT_NAME})", 1)),
        long_snapper_player_name=pl.coalesce(
            "long_snapper_player_name", text.str.extract(rf"Center-({_SHORT_NAME})", 1)
        ),
    )
