"""Prepare CFB play frames before deriving game features.

Snapshot removal precedes the completed-game size check. Only games that pass
that check get the sparse-column defaults and period corrections.
"""

from __future__ import annotations

import html
import re
from typing import Any

import polars as pl

from sportsdataverse.cfb._season_type import CFB_SEASON_TYPE_LABELS


#: 2025's vendor template opens each play with the game clock -- "(15:00) #36
#: T.Morrison kickoff 65 yards to the SAC00" -- and a capture that starts at the
#: beginning of the text takes it along. Stripped BEFORE the jersey, since the
#: clock precedes it. Published 2025 carries 3,682 kickoff_player_name values of
#: the form "(15:00) #36 T.Morrison", plus rusher, passer and interception names.
_CLOCK_PREFIX = r"^\s*\(\d{1,2}:\d{2}\)\s*"

#: ESPN's feed carries a few escaped entities with the "&" already stripped -- "Deapos;Angelo
#: Bryant", "Patrick Oapos;Bryan", "Timeout TEXAS Aamp;M" (10 rows over 1,328 games 2004-26,
#: 9 of them in 2006); no intact entity survives. Python ``re``: polars has no lookbehind.
_MANGLED_ENTITY = r"(amp|apos|quot|#39);"
_MANGLED_ENTITY_RE = re.compile("(?<!&)" + _MANGLED_ENTITY)

_REQUIRED_PLAY_COLS = [
    "period.number",
    "clock.displayValue",
    "type.text",
    "id",
    "sequenceNumber",
    "text",
    "scoringPlay",
    "homeScore",
    "awayScore",
    "start.team.id",
    "start.down",
    "start.distance",
    "start.yardsToEndzone",
    "start.yardLine",
    "start.downDistanceText",
    "end.team.id",
    "end.down",
    "end.distance",
    "end.yardsToEndzone",
    "end.yardLine",
]
_STRING_PLAY_COLS = {"clock.displayValue", "type.text", "text", "start.downDistanceText"}


def _repair_entities(text: str) -> str:
    """Restore a stripped ``&`` and unescape: ``"Patrick Oapos;Bryan"`` -> ``"Patrick O'Bryan"``."""
    return html.unescape(_MANGLED_ENTITY_RE.sub(r"&\1;", text))


# Everything that tells two plays apart except the record's identity (id, sequenceNumber, modified,
# wallclock) and the running score, which a later snapshot of the same play may have corrected.
_SNAPSHOT_KEY = [
    "drive.id",
    "period.number",
    "clock.displayValue",
    "text",
    "type.id",
    "start.team.id",
    "start.down",
    "start.distance",
    "start.yardLine",
    "end.yardLine",
    "scoringPlay",
]


def _drop_feed_snapshot_copies(plays_df: pl.DataFrame) -> pl.DataFrame:
    """Drop the copies a live feed's snapshots left inside a drive, keeping each play's last copy.

    Some ESPN feeds append a fresh copy of a drive's plays every time the drive updated, each
    copy under new ids: the whole drive again (292620166, 2009: 1,417 rows for 209 plays), a
    growing prefix of it (312602572, 2011: 0; 0,1; 0,1,2; ...) or one play echoed again and
    again (400756912, 2015: one completion 74 times). Only adjacent copies meet the
    adjacent-copy rule, and a completed game over 500 rows is skipped as corrupt before any copy
    rule runs, so these games published with no enrichment at all. The same snapshots sit in
    games under 500 rows and survived into their plays: 302820058 (2010) kept 400 rows for 166.

    A row is a copy when a LATER row in its drive matches it on every key in ``_SNAPSHOT_KEY``
    (drive, period, clock, text, type, start team, down, distance and spot, end spot, scoring
    flag). The last copy stays, at its own position: each snapshot runs in play order and the
    last is the most complete, and its score is the one ESPN corrected last (2009's copies
    disagree on ``awayScore`` in 115 plays). Only a replayed drive is touched, one where at
    least two plays other than timeouts have a later copy: a drive with a single stray copy is
    left to the adjacent-copy rule and ``_drop_espn_play_copies``, which place it by its
    neighbors (a copy the id sort strands outside its drive goes, the one inside stays). A
    repeated timeout goes only inside a replayed drive too: a team may call two timeouts back
    to back (icing a kicker twice; 401013351, Wisconsin at 0:03), and that pair is identical
    on every key. Rows with no text, end-of-period rows and rows at a period-edge clock (0:00 or
    15:00) that half their period shares are left alone: a clockless feed parks nearly every row
    there (401327913 files every kickoff in drive 1 at 0:00, each a real kickoff after a real
    score). A shared mid-period clock is no such sign: a snapshot stamps its copies at the
    drive's clock.

    The ceiling: inside a replayed drive, a timeout pair and a down replayed word for word after
    offsetting penalties each collapse to one row.

    Over the 23,024 cfb-raw games this drops 11,893 rows in 709 games (2,926 of them in 2009;
    385 are timeouts in replayed drives). All four corrupt games come back into range
    (165-215 rows).
    """
    # every key or nothing: a frame missing one (a sparse adapter's) would merge plays on a coarser key,
    # and this runs before the missing columns are materialized. No cfb-raw feed lacks any of them.
    if not {*_SNAPSHOT_KEY, "text", "type.text"} <= set(plays_df.columns):
        return plays_df
    key = _SNAPSHOT_KEY
    text = pl.col("text").cast(pl.Utf8).str.strip_chars().fill_null("")
    type_text = pl.col("type.text").cast(pl.Utf8).fill_null("")
    end_row = type_text.str.contains(r"(?i)^end\b") | text.str.contains(r"(?i)^end of")
    timeout = type_text.str.contains(r"(?i)^timeout")
    # rows are in feed order, so a row with a later twin is any but the last of its key
    later_twin = pl.int_range(pl.len()).over(key) < pl.len().over(key) - 1
    # as in _drop_espn_play_copies: a clock half its period's rows share tells no plays apart. Only a
    # period edge counts here, where a clockless feed parks its rows: a snapshot stamps its copies at
    # the drive's own clock (292480166's Q4 12:02 holds 91 of 109 rows) and must not shield them.
    edge = pl.col("clock.displayValue").cast(pl.Utf8).is_in(["0:00", "15:00"]).fill_null(False)
    blank_clock = edge & (pl.len().over("period.number", "clock.displayValue") * 2 >= pl.len().over("period.number"))
    df = plays_df.with_columns(
        _copy=((text != "") & pl.col("drive.id").is_not_null() & ~end_row & ~blank_clock & later_twin).fill_null(False)
    )
    # a snapshot refiles a run of plays; a drive with one stray copy is the other rules' to place
    replayed = (pl.col("_copy") & ~timeout).sum().over("drive.id") >= 2
    return df.filter(~(pl.col("_copy") & replayed)).drop("_copy")


def _repair_period_zero(plays: pl.DataFrame) -> pl.DataFrame:
    """Drop ESPN's phantom period-0 rows and give a real play filed in period 0 its quarter.

    The 2005-13 feeds carry rows with ``period.number`` 0 between real plays: 108 over 62 games
    have no text (or the bare text "0") and a 0:00 clock, many typed Rush or Pass (NM-0293). They
    are no play, so they go. A few 2005 plays with real text ("Seth Gulsby rush for 3 yards to the
    Army 31.", 252740349) are filed in period 0 too: those keep their row and take the quarter of
    the play before them (after them at the start of a game). Runs before ``half`` and the clock
    columns are derived from the period.
    """
    if "period.number" not in plays.columns:
        return plays
    period = pl.col("period.number").cast(pl.Int32, strict=False)
    blank = pl.col("text").cast(pl.String).fill_null("").str.strip_chars().is_in(["", "0"])
    known = pl.when(period >= 1).then(period)
    return plays.filter(~((period < 1) & blank).fill_null(False)).with_columns(
        pl.when(period < 1)
        .then(known.forward_fill().backward_fill())
        .otherwise(pl.col("period.number"))
        .alias("period.number")
    )


def clean_feed(plays: pl.DataFrame) -> pl.DataFrame:
    """Repair entities and remove replayed snapshots in feed order."""
    if plays.is_empty():
        return plays
    # Repair the feed's pre-stripped entities once, at the boundary -- never in the 2025+
    # vendor rows (clock-opened), where ";" separates tacklers and "#30 A.Agapos;" is a surname.
    text = pl.col("text").cast(pl.Utf8)
    plays = plays.with_columns(
        text=pl.when(text.str.contains(_MANGLED_ENTITY) & ~text.str.contains(_CLOCK_PREFIX))
        .then(text.map_elements(_repair_entities, return_dtype=pl.Utf8))
        .otherwise(text)
    )
    # before the size guards, which would otherwise read a feed's repeated snapshots as corruption
    return _drop_feed_snapshot_copies(plays)


def missing_play_columns(plays: pl.DataFrame) -> list[pl.Expr]:
    """Build typed nulls for columns absent from every play in a sparse game."""
    # String operations require typed nulls. Scores have a published Int64
    # dtype. Other columns are cast or filled by the feature pipeline.
    missing = []
    for name in _REQUIRED_PLAY_COLS:
        if name in plays.columns:
            continue
        if name in _STRING_PLAY_COLS:
            value = pl.lit(None, dtype=pl.String)
        elif name in ("homeScore", "awayScore"):
            value = pl.lit(None, dtype=pl.Int64)
        else:
            value = pl.lit(None)
        missing.append(value.alias(name))
    return missing


#: The home team's signed spread (positive when home is favored), from the columns above.
HOME_TEAM_SPREAD = pl.when(pl.col("homeFavorite")).then(pl.col("gameSpread")).otherwise(-1 * pl.col("gameSpread"))


def add_game_context(
    plays: pl.DataFrame,
    game_id: int | str,
    header: dict[str, Any],
    init: dict[str, Any],
    odds: dict[str, pl.Expr],
) -> pl.DataFrame:
    """Attach stable season, scoreboard, team and market fields to a prepared feed."""
    season = header["season"]
    return (
        _repair_period_zero(plays)
        .with_columns(
            game_id=pl.lit(int(game_id)),
            season=pl.lit(season.get("year"), dtype=pl.Int32),  # as `week` below
            seasonType=season.get("type"),
            # load_cfb_schedule's names and dtypes: ESPN restarts `week` at 1 for the postseason.
            season_type=pl.lit(CFB_SEASON_TYPE_LABELS.get(season.get("type")), pl.String),
            season_type_id=pl.lit(season.get("type"), pl.Int64),
            # Int32 either way: a bare None would make the column dtype Null
            week=pl.lit(header.get("week"), dtype=pl.Int32),
            status_type_completed=header["competitions"][0]["status"]["type"].get("completed"),
            homeTeamId=pl.lit(init["homeTeamId"]),
            awayTeamId=pl.lit(init["awayTeamId"]),
            homeFinalScore=pl.lit(init.get("homeFinalScore"), dtype=pl.Int64),
            awayFinalScore=pl.lit(init.get("awayFinalScore"), dtype=pl.Int64),
            homeTeamName=pl.lit(str(init["homeTeamName"])),
            awayTeamName=pl.lit(str(init["awayTeamName"])),
            homeTeamMascot=pl.lit(str(init["homeTeamMascot"])),
            awayTeamMascot=pl.lit(str(init["awayTeamMascot"])),
            homeTeamAbbrev=pl.lit(str(init["homeTeamAbbrev"])),
            awayTeamAbbrev=pl.lit(str(init["awayTeamAbbrev"])),
            homeTeamNameAlt=pl.lit(str(init["homeTeamNameAlt"])),
            awayTeamNameAlt=pl.lit(str(init["awayTeamNameAlt"])),
            **odds,
        )
        .with_columns(homeTeamSpread=HOME_TEAM_SPREAD)
    )


def add_game_clock(plays: pl.DataFrame) -> pl.DataFrame:
    """Derive half and game time in feed order before filtering or reordering plays."""
    return (
        plays.with_columns(
            pl.col("period.number").cast(pl.Int32),
            # ESPN clock values use MM:SS.
            pl.col("clock.displayValue")
            .str.split(":")
            .list.to_struct(fields=["clock.minutes", "clock.seconds"])
            .alias("clock.mm"),
        )
        .with_columns(pl.col("clock.mm").struct.rename_fields(["clock.minutes", "clock.seconds"]))
        .unnest("clock.mm")
        .with_columns(
            pl.col("clock.minutes").cast(pl.Int32),
            pl.col("clock.seconds").cast(pl.Int32),
            half=pl.when(pl.col("period.number") <= 2).then(1).otherwise(2),
        )
        # a quarter is 15:00: 2005-13 feeds open a few games' first quarter past it, up to 32:00 (303312390)
        # (NM-0293: start.TimeSecsRem 1814-1920 on 7 games), so a longer clock reads 15:00
        .with_columns(
            pl.when(60 * pl.col("clock.minutes") + pl.col("clock.seconds") > 900)
            .then(pl.lit(15, pl.Int32))
            .otherwise(pl.col("clock.minutes"))
            .alias("clock.minutes"),
            pl.when(60 * pl.col("clock.minutes") + pl.col("clock.seconds") > 900)
            .then(pl.lit(0, pl.Int32))
            .otherwise(pl.col("clock.seconds"))
            .alias("clock.seconds"),
        )
        .with_columns(lag_half=pl.col("half").shift(1), lead_half=pl.col("half").shift(-1))
        .with_columns(
            pl.when(pl.col("period.number").is_in([1, 3]))
            .then(900 + 60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .otherwise(60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .alias("start.TimeSecsRem"),
            pl.when(pl.col("period.number") == 1)
            .then(2700 + 60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .when(pl.col("period.number") == 2)
            .then(1800 + 60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .when(pl.col("period.number") == 3)
            .then(900 + 60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .otherwise(60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .alias("start.adj_TimeSecsRem"),
            pl.col("id").cast(pl.Int64),
            pl.col("sequenceNumber").cast(pl.Int32),
        )
    )
