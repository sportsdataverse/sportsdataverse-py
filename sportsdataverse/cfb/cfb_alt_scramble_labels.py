"""Fox / CBS scramble and dropback labels on ESPN CFB plays (opt-in).

ESPN's CFB text does not tell a scramble from a designed QB run, and no model separates them well enough from ESPN's
row (precision 0.33 at recall 0.8, measured on 2026). Fox and CBS write the play in their own words: "J.Smith
scrambles ..." and "J.Smith steps back to pass ...". Where either covers a game (Fox 891 of about 1.7k 2026 FBS + FCS
games), this module joins those labels onto the processed ESPN plays. It runs only when called, so a pipeline that
does not ask for it pays nothing.

The join matches each alternate play to the ESPN play with the same period, the same lead player's surname and the
same kind (a run or a pass; ESPN writes a scramble as a rush), nearest on the game clock and within 12 seconds, one to
one. The clock is the play text's own "(MM:SS)", else ESPN's ``clock.displayValue``. Every overtime is one period, as
Fox files it, and with no game clock there a player's overtime plays of one kind pair in order. Unmatched ESPN plays keep
null labels; a game with no Fox / CBS coverage gets the columns, all null, from an empty alternate frame
(``fox_alt_plays({})``).

- ``qb_scramble_alt`` (0/1): the alternate feed says the passer scrambled.
- ``qb_dropback_alt`` (0/1): a dropback as nflverse counts one -- ESPN's pass or sack, or the alternate feed's
  scramble (Fox does not write "steps back" on every pass, so its words alone would miss dropbacks).
- ``alt_label_source``: ``"fox"`` or ``"cbs"`` on matched rows.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import polars as pl

_OUTPUTS = ("qb_scramble_alt", "qb_dropback_alt", "alt_label_source")
_TOLERANCE = 12
#: ESPN's 2026 LiveStats text names the lead player after a jersey ("(11:42) Shotgun #12 J.Smith pass ..."); older and
#: other text leads with the name ("J.Smith pass ...").
_ESPN_LEAD = r"^#\d+ [A-Z][\w'\-]*\.\s?([\w'\-]+)"
#: Older ESPN text spells the whole name ("Keelon Russell run for 23 yds").
_ESPN_FULL_LEAD = r"^[A-Z][a-z][\w'\-]* ([A-Z][\w'\-]+) (?:run|rush|pass|sacked|scrambles?)\b"
_ALT_LEAD = r"^[A-Z][\w'\-]*\.\s?([\w'\-]+)"


def _secs(clock: pl.Expr) -> pl.Expr:
    return clock.str.extract(r"(\d{1,2}):", 1).cast(pl.Int64) * 60 + clock.str.extract(r":(\d{2})", 1).cast(pl.Int64)


def _espn_kind() -> pl.Expr:
    """An ESPN play's kind from its text: a pass (sacks and spikes too), a run (a scramble is a rush), or other."""
    # the play itself: not a two-point "pass attempt" after its TOUCHDOWN, nor a "Pass Interference" foul
    play = pl.col("text").str.replace(r"(?s)\b(?:TOUCHDOWN|PENALTY)\b.*$", "")
    return (
        pl.when(play.str.contains(r"\b(?:pass|sacked|spike|Spike)\b"))
        .then(pl.lit("pass"))
        .when(play.str.contains(r"\b(?:rush|runs?|kneels?|scrambles?)\b"))
        .then(pl.lit("run"))
        .otherwise(pl.lit("other"))
    )


def _alt_kind() -> pl.Expr:
    """A Fox / CBS play's kind: a scramble is a run (ESPN books it as a rush), even after "steps back to pass"."""
    return (
        pl.when(pl.col("text").str.contains(r"(?i)\bscrambles\b"))
        .then(pl.lit("run"))
        .when(pl.col("text").str.contains(r"(?i)\b(?:pass|sacked|spikes)\b"))
        .then(pl.lit("pass"))
        # lowercase verbs only: "G.Rush punts" is a punt
        .when(pl.col("text").str.contains(r"\b(?:rushed|kneels)\b"))
        .then(pl.lit("run"))
        .otherwise(pl.lit("other"))
    )


def _match(espn: pl.DataFrame, alt: pl.DataFrame) -> pl.DataFrame:
    """Each ESPN play's nearest alternate play (same period, surname and kind, within the tolerance), one to one."""
    return (
        # A shared surname and clock cannot resolve two unclassified descriptions.
        espn.filter(pl.col("_kind").is_in(["run", "pass"]))
        .sort("_t")
        # both sides sorted on the clock, so sorted within every (period, surname, kind) group the join reads by
        .join_asof(
            alt.sort("_t"),
            on="_t",
            by=["_period", "_sn", "_kind"],
            strategy="nearest",
            tolerance=_TOLERANCE,
            check_sortedness=False,
        )
        .filter(pl.col("_arow").is_not_null())
        # one to one: an alternate play labels only the ESPN play nearest it
        .with_columns(_dt=(pl.col("_t") - pl.col("_t_alt")).abs())
        .sort("_dt", "_row")
        .unique("_arow", keep="first")
        .select("_row", "_arow", "_kind", "qb_scramble_alt")
    )


def _overtime_order() -> pl.Expr:
    """The join's time: the clock, but in overtime (no game clock: every play is "0:00") the play's order among the same
    player's plays of the same kind, so his first overtime run pairs with his first."""
    order = pl.int_range(pl.len()).over(["_period", "_sn", "_kind"])
    return pl.when(pl.col("_period") == 5).then(order).otherwise(pl.col("_t"))


def fox_alt_plays(fox: Mapping[str, Any]) -> pl.DataFrame:
    """A Fox ``event_data`` payload as the join's (``period``, ``clock``, ``text``) frame, in play order."""
    from sportsdataverse.football.fox_common import _flatten

    rows = [
        {"period": r["period"], "clock": r["play"].get("timeOfPlay"), "text": r["play"].get("playDescription")}
        for r in _flatten(fox)
    ]
    return pl.DataFrame(rows, schema={"period": pl.Int64, "clock": pl.String, "text": pl.String})


def cbs_alt_plays(cbs: Mapping[str, Any]) -> pl.DataFrame:
    """A CBS ``game_scoring_plays`` payload as the join's (``period``, ``clock``, ``text``) frame."""
    plays = cbs.get("plays") or []
    rows = [
        {
            "period": int(p["quarter"]) if str(p.get("quarter") or "").isdigit() else None,
            "clock": p.get("time_remaining"),
            "text": p.get("description"),
        }
        for p in plays
        if isinstance(p, Mapping)
    ]
    return pl.DataFrame(rows, schema={"period": pl.Int64, "clock": pl.String, "text": pl.String})


def add_alt_scramble_labels(plays: pl.DataFrame, alt_plays: pl.DataFrame, source: str) -> pl.DataFrame:
    """Append the Fox / CBS scramble and dropback labels (module docstring) to processed ESPN CFB plays.

    Args:
        plays (pl.DataFrame): One game's processed ESPN plays, with ``id``, ``text`` and ``period.number`` (the clock
            is read from the text's "(MM:SS)", else ``clock.displayValue``; overtime pairs by play order).
        alt_plays (pl.DataFrame): The same game's alternate plays, as :func:`fox_alt_plays` / :func:`cbs_alt_plays`
            build them (``period``, ``clock``, ``text``).
        source (str): ``"fox"`` or ``"cbs"``, written to ``alt_label_source``.

    Returns:
        pl.DataFrame: ``plays`` with the three columns appended (``Int8``, ``Int8``, ``String``), rows and order
        unchanged; a recompute replaces them.

    Raises:
        ValueError: ``source`` is neither ``"fox"`` nor ``"cbs"``.

    Example:
        With a game's processed ESPN plays and its Fox payload::

            from sportsdataverse.cfb.cfb_alt_scramble_labels import add_alt_scramble_labels, fox_alt_plays
            labelled = add_alt_scramble_labels(plays, fox_alt_plays(fox_payload), "fox")
            labelled.select("text", "qb_scramble_alt", "qb_dropback_alt").drop_nulls().head()

    See Also:
        * `cfbfastR`_ -- the ESPN CFB play-by-play these columns extend

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    if source not in ("fox", "cbs"):
        raise ValueError(f"source must be 'fox' or 'cbs', not {source!r}")
    plays = plays.drop(*_OUTPUTS, strict=False)
    # the text's own "(MM:SS)", else ESPN's display clock (a stale repeat across a stretch of rows, but the surname and
    # kind keys keep it honest: recovering those rows lands no scramble on a pass or sack)
    clock = pl.coalesce(
        pl.col("text").str.extract(r"^\((\d{1,2}:\d{2})\)", 1),
        pl.col("clock.displayValue") if "clock.displayValue" in plays.columns else pl.lit(None, pl.String),
    )
    # the lead player opens the play, after its clock and formation words: a later "#94 S.Hamilton" is a tackler
    lead = pl.col("text").str.replace(
        r"^(?:\(\d{1,2}:\d{2}\)\s*)?(?:(?:No Huddle-Shotgun|No Huddle|Shotgun|Wildcat|Pistol)\s+)?", ""
    )
    espn = (
        plays.with_row_index("_row")
        .select(
            "_row",
            pl.min_horizontal(pl.col("period.number").cast(pl.Int64), pl.lit(5)).alias("_period"),
            _espn_kind().alias("_kind"),
            _secs(clock).alias("_t"),
            pl.coalesce(
                lead.str.extract(_ESPN_LEAD, 1),
                lead.str.extract(_ALT_LEAD, 1),
                lead.str.extract(_ESPN_FULL_LEAD, 1),
            )
            .str.to_lowercase()
            .alias("_sn"),
        )
        .with_columns(_t=_overtime_order())
        .drop_nulls()
    )
    alt = (
        alt_plays.select(
            pl.min_horizontal(pl.col("period"), pl.lit(5)).alias("_period"),
            _alt_kind().alias("_kind"),
            _secs(pl.col("clock")).alias("_t"),
            pl.col("text").str.extract(_ALT_LEAD, 1).str.to_lowercase().alias("_sn"),
            pl.col("text").str.contains(r"(?i)\bscrambles\b").cast(pl.Int8).alias("qb_scramble_alt"),
        )
        .with_columns(_t=_overtime_order())
        .drop_nulls(["_period", "_t", "_sn"])
        .with_columns(_t_alt=pl.col("_t"))
        .with_row_index("_arow")
    )
    # a second pass gives an ESPN play that lost its nearest alternate play to a closer one the next-nearest unused one
    first = _match(espn, alt)
    second = _match(
        espn.join(first.select("_row"), on="_row", how="anti"), alt.join(first.select("_arow"), on="_arow", how="anti")
    )
    matched = pl.concat([first, second]).select(
        "_row", "_kind", "qb_scramble_alt", pl.lit(source).alias("alt_label_source")
    )
    # a dropback: ESPN's pass or sack (from its columns when the frame has them, else the play's kind), or a scramble
    flags = [c for c in ("pass", "sack") if c in plays.columns]
    snap = (
        pl.any_horizontal([(pl.col(c) == True).fill_null(False) for c in flags]) if flags else pl.col("_kind") == "pass"
    )
    out = plays.with_row_index("_row").join(matched, on="_row", how="left").sort("_row").drop("_row")
    return out.with_columns(
        pl.col("qb_scramble_alt").cast(pl.Int8),
        pl.when(pl.col("alt_label_source").is_not_null())
        .then((snap | (pl.col("qb_scramble_alt") == 1)).cast(pl.Int8))
        .alias("qb_dropback_alt"),
    ).select(*[c for c in out.columns if c not in (*_OUTPUTS, "_kind")], *_OUTPUTS)
