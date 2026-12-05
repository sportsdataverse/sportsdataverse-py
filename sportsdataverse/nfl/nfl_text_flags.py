"""Text-derived columns of the ESPN NFL play frame that its participants and stat flags do not carry.

ESPN's NFL text is the GSIS Gamebook text nflverse parses, so these follow nflfastR's columns:

- :func:`add_qb_hit`: ``qb_hit`` and ``qb_hit_1_player_name``. The Gamebook names a hit on the passer in
  brackets ("pass incomplete short left [T.Tuipulotu]"); nflverse also counts a sack with a credited sacker as a
  hit, except one out of bounds or with a fumble, which the stat feed scores as a sack only.
- :func:`fill_crew_from_text`: ``holder_player_name`` / ``long_snapper_player_name`` from "Holder-X" /
  "Center-X" where ESPN's participants name no holder or snapper (its ids stay null there). On a touchdown row
  the try's crew (after "TOUCHDOWN") is left to the try row :func:`~sportsdataverse.nfl.split_pat_rows` adds
  (:func:`crew_from_text`).
"""

from __future__ import annotations

import polars as pl

#: A Gamebook short name ("S.Koch", "J.J.Jansen", "A.Van Ginkel"; "A.St. Brown" stops at "A.St"): initial(s), a
#: dot, the surname.
_SHORT_NAME = r"[A-Z][\w'\-]*(?:\.[\w'\-]+)+(?: [A-Z][\w'\-]+)*"
_BRACKET_RE = r"\[([^\]]+)\]"
#: A sack credited to a defender: "sacked at KC 15 for -6 yards (A.Name)", "sacked at 50 for ...". A split sack
#: ("(sack split by A.Name and B.Name)", 2016's "(Split Sack by ...)", 2009's "(A.Name, B.Name)", 2018's
#: "(A.Name; B.Name)") names the first, as nflverse's qb_hit_1_player_name does.
_CREDITED_SACK_RE = (
    r"sacked at (?:[A-Z]{2,3} )?\d+ for -?\d+ yards? "
    r"\((?i:(?:sack split|split sack) by )?([^),;]+?)(?:(?:,|;| and) [^)]+)?\)"
)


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
    # the ruling that stands: a reversed fumble's "... the play was REVERSED. X sacked at ..." restates the play
    ruling = text.str.replace(r"(?s)^.*\bthe play was REVERSED\.", "")
    bracket = text.str.extract(_BRACKET_RE, 1).str.strip_chars()
    sacker = (
        pl.when((pl.col("sack") == True) & ~ruling.str.contains("FUMBLES", literal=True))
        .then(ruling.str.extract(_CREDITED_SACK_RE, 1))
        .otherwise(None)
    )
    sacker = pl.when(sacker != "Team").then(sacker)  # "(Team)": a sack credited to no player
    hitter = pl.when(pl.col("penalty_no_play") == True).then(None).otherwise(pl.coalesce(bracket, sacker))
    return df.with_columns(
        qb_hit=hitter.is_not_null().cast(pl.Int8),
        qb_hit_1_player_name=hitter,
    )


def crew_from_text(text: pl.Expr) -> dict[str, pl.Expr]:
    """``holder_player_name`` / ``long_snapper_player_name`` read from "Holder-X" / "Center-X" in ``text``.

    Args:
        text: The play text (or the part of it that belongs to one kick).

    Returns:
        The two name expressions, keyed by column name (null where the text names no one).
    """
    return {
        "holder_player_name": text.str.extract(rf"Holder-({_SHORT_NAME})", 1),
        "long_snapper_player_name": text.str.extract(rf"Center-({_SHORT_NAME})", 1),
    }


def fill_crew_from_text(df: pl.DataFrame) -> pl.DataFrame:
    """Fill a null ``holder_player_name`` / ``long_snapper_player_name`` from "Holder-X" / "Center-X".

    A touchdown row carries its try, in the play form ("..., TOUCHDOWN. J.Elliott extra point is GOOD, Center-X,
    Holder-Y") or the scoring-summary one ("Travis Kelce Pass From Patrick Mahomes for 20 Yrds H.Butker extra
    point is GOOD, Center-X, Holder-Y."); on a touchdown row only the text before the try is read, so its crew
    is not put on the scoring play (a punt return touchdown keeps its punt's snapper). A no-play is not filled.

    Args:
        df: The ESPN NFL play frame, after its participant slots.

    Returns:
        ``df`` with the two name columns filled where the text names the player.
    """
    text = pl.col("text").fill_null("")
    own = (
        pl.when(pl.col("type.text").str.contains("Touchdown", literal=True))
        .then(text.str.replace(r"(?:TOUCHDOWN|TWO-POINT CONVERSION|\S+ extra point\b).*$", ""))
        .otherwise(text)
    )
    crew = crew_from_text(own)
    # a nullified kick names its crew, but the participant slots leave a no-play's crew null: so does this
    counts = pl.col("penalty_no_play") != True
    return df.with_columns(**{c: pl.coalesce(c, pl.when(counts).then(e)) for c, e in crew.items()})
