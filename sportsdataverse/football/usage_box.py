"""Usage and situational box: player, position-group, tackle, team and drive-script splits.

League-agnostic (CFB and NFL processors emit the same play frame). One call,
:func:`create_usage_box`, turns a game's processed plays (plus the wide
per-play participants frame when available) into eleven sections that both
``advBoxScore`` producers attach and both ``espn_{league}_adv_*`` dataset
families release; season leaderboards are the same rows summed over games
(:func:`aggregate_usage_box`).

Sections (each a list of dicts, one row per key):

``player_usage`` -- one row per (pos_team, player) for every rusher /
receiver: rushes, targets, receptions, touches (rushes + receptions),
opportunities (rushes + targets), yards, first downs, touchdowns,
``fd_or_td`` plays and the **first down + touchdown rate** (per opportunity),
explosive plays and rate, EPA (``epa``, split into ``rush_epa`` /
``target_epa``) with ``epa_per_opportunity`` / ``epa_per_rush`` /
``epa_per_target`` (a play with no EPA adds 0 to the sum and still counts as a
rush or target), **target share** and **first-down share** of the
team, red-zone (``rz_play``, 20 or fewer yards to the end zone) and scoring-opportunity
(``scoring_opp``, 40 or fewer) touches / targets / touchdowns, the
**red-zone touch and target shares** (``rz_touches`` / ``rz_targets`` over
the team's ``team_rz_touches`` / ``team_rz_targets``, every standing red-zone
play), **aDOT** (``adot`` = ``air_yards`` / ``air_yards_targets``: air yards
summed over the targets that carry them, so a target with no catch spot counts
in ``targets`` only; ESPN's own NFL play-by-play has air yards on completions
alone, so an NFL game is null on all three, rather than air yards per reception,
unless its incompletions carry them too, as nfl-data's builds do from the NFL's
charting), and third-down conversions vs expected (the league's
distance curve).

``position_group_usage`` -- the same usage columns summed per
(pos_team, position group) when the participants carry positions or a game
roster is supplied.

``tackles`` -- one row per (def_pos_team, tackler): tackles, assists,
``tackle_points`` (tackles + 0.5 assists, every credit), position group and
**tackle share** = ``scrimmage_tackle_points`` / the defense's total: tackle
points on the defense's own standing scrimmage snaps, so kickoff, punt and
field-goal coverage, plays a penalty wiped out and the offense's tackles after
a turnover are counted but not shared.
``def_pos_team`` is the TACKLER's team: the game roster's (``rosters``), so a
punt-coverage tackle or a tackle after a turnover stays with the tackler's own
side; the play's defense when no roster lists him. Needs the participants
frame (``tackler_player_ids`` / ``assisted_by_player_ids``); empty without it.

``position_group_tackles`` -- tackles summed per (def_pos_team, group).

``team_usage`` -- one row per pos_team: targets, rushes, touches, first downs,
**third downs converted over expected**, and the **red-zone** and
**scoring-opportunity efficiencies** (trips, plays, touches, TD rate, points
per trip, success rate, EPA per play, conversion rate).

``drive_scripting`` -- one row per (pos_team, script) where ``scripted`` is
the team's first two drives of each half and ``non_scripted`` the rest:
drives, plays, EPA per play, success rate, yards per play, points per drive,
TD rate, scoring-opportunity rate.

``st_kickers`` -- one row per (kicking team, kicker): kickoffs (yards,
touchbacks, onside, out of bounds), the coverage allowed on them (returns,
return yards, return TDs, EPA from the kicking side), field goals by range
(0-39, 40-49, 50+), long, blocked, and extra points (on the team that scored the
touchdown, the defense's included).

``st_punters`` -- one row per (punting team, punter): punts, gross and net
average (net = gross - return yards - 20 per touchback), long, inside the 20,
touchbacks, fair catches, downed, out of bounds, blocked, returns allowed.

``st_returners`` -- one row per (return team, returner): kick and punt
returns, yards, average, long, touchdowns, EPA.

``st_blocks`` -- one row per (defending team, player): punts and field goals
blocked.

``st_team`` -- one row per team: its own kicking, punting and returns plus
the coverage against it (returns, yards and TDs allowed on kickoffs and
punts) and blocks made (``*_blocks_by``) and suffered.

Conventions: only ``scrimmage_play`` rows that were not nullified by a
penalty count for the usage sections (special teams rows that stood count
for the ``st_*`` sections); drive points are the offense's own touchdown (7) or field goal (3) on the
drive, scored from its plays (:mod:`sportsdataverse.football.drive_points`) over every play, so a
field goal counts even though its row is a special-teams play; a touchdown
is the offense's own (a pick-six or fumble-return score, ``defense_score_play``,
is the defense's and counts nowhere here); "converted" on third down is a
first down or such a touchdown. The NFL team box also counts a standing
third-down kneel as an attempt, as ESPN does. It earns no conversion and
does not enter the expected conversions or any player's usage.

Example:
    From a processed game::

        from sportsdataverse.nfl import NFLPlayProcess
        from sportsdataverse.football.usage_box import create_usage_box
        proc = NFLPlayProcess(gameId=401772510)
        proc.espn_nfl_pbp()
        out = proc.run_processing_pipeline()
        box = create_usage_box(proc.plays_frame, proc.participants, league="nfl")
        box["team_usage"][0]["third_down_over_expected"]
"""

from __future__ import annotations

import ast
import io
import json
import re
import tokenize
from importlib.resources import files
from typing import Any

import numpy as np
import polars as pl

from sportsdataverse.football._nfl_usage_yards import reconcile_usage_yards
from sportsdataverse.football.drive_points import with_drive_points
from sportsdataverse.football.positions import position_group

__all__ = [
    "SECTIONS",
    "aggregate_usage_box",
    "create_usage_box",
    "fit_third_down_curve",
    "load_third_down_curve",
]

#: section names, in output order
SECTIONS = (
    "player_usage",
    "position_group_usage",
    "tackles",
    "position_group_tackles",
    "team_usage",
    "drive_scripting",
    "st_kickers",
    "st_punters",
    "st_returners",
    "st_blocks",
    "st_team",
)

#: yards-to-go grid of the bundled third-down curves (the last row is 25+)
_TD_MAX_DISTANCE = 25
_SCRIPTED_DRIVES_PER_HALF = 2


# --------------------------------------------------------------------------
# third-down expected conversion
# --------------------------------------------------------------------------

#: CFB's play types for a kick or punt the kicking team recovers and scores on: 32 kickoffs and 51 punts in 2004-2026.
#: Checked against the scoreboard, no other special teams touchdown type holds one, except three kickoffs whose score
#: never reaches the feed's scoreboard (262592229, 312742348, 332992636): the processor types them "Kickoff Return
#: Touchdown", so the box still credits the returner. CFB only: the NFL processor gives the punt type to any punt that
#: scores without a change of possession flag, two clean returns of 2005 among them.
_KICKING_TEAM_TD_TYPES = ("Kickoff Team Fumble Recovery Touchdown", "Punt Team Fumble Recovery Touchdown")


def fit_third_down_curve(plays: pl.DataFrame) -> pl.DataFrame:
    """Fit P(convert | yards to go) on third down from released plays.

    Conversion is a first down or an offensive touchdown (not a
    ``defense_score_play`` return) on a third-down scrimmage play that stood
    (no nullifying penalty). Rates by distance are smoothed with a
    count-weighted non-increasing isotonic regression and reported on the
    1..25 grid (25 = 25 or more).

    Args:
        plays: plays in the released ``espn_{league}_pbp`` shape (any
            number of seasons). Needs ``down`` / ``distance`` (or
            ``start.down`` / ``start.distance``), ``scrimmage_play``,
            ``first_down_created``, ``touchdown`` (and ``defense_score_play``
            when present).

    Returns:
        ``distance: Int64 (1..25), rate: Float64, n: Int64``.

    Example:
        Refresh the NFL curve from local season parquet::

            from sportsdataverse.football.usage_box import fit_third_down_curve
            curve = fit_third_down_curve(pl.concat(frames, how="diagonal_relaxed"))
            curve.write_parquet("nfl_third_down_conversion.parquet")
    """
    from scipy.optimize import isotonic_regression

    schema = {"distance": pl.Int64(), "rate": pl.Float64(), "n": pl.Int64()}
    if plays.height == 0:
        return pl.DataFrame(schema=schema)
    # without fg_made no drive points are read, so a scrimmage-only corpus is fine here
    third = _third_downs(_standing_scrimmage(plays.drop("fg_made", strict=False)))
    if third.height == 0:
        return pl.DataFrame(schema=schema)
    g = (
        third.group_by("td_distance")
        .agg(rate=pl.col("converted").cast(pl.Float64).mean(), n=pl.len())
        .sort("td_distance")
    )
    x = g["td_distance"].to_numpy()
    iso = isotonic_regression(g["rate"].to_numpy(), weights=g["n"].to_numpy(), increasing=False).x
    grid = np.arange(1, _TD_MAX_DISTANCE + 1)
    rate = np.interp(grid, x, iso)
    n = np.interp(grid, x, g["n"].to_numpy()).round().astype("int64")
    return pl.DataFrame({"distance": grid, "rate": rate, "n": n}, schema=schema)


#: curves for older seasons: league -> ((last season, file stem), ...), oldest first; later seasons read the league's own
_OLDER_CURVES = {"nfl": ((2014, "nfl_third_down_conversion_2002_2014"),)}


def load_third_down_curve(league: str, season: int | None = None) -> pl.DataFrame:
    """Load the bundled third-down conversion curve for ``league`` and ``season``.

    The NFL has two, because short third downs convert more often since 2015: one fitted on 2002-2014, which earlier
    seasons read too, and one on 2015-2025, which later seasons and a season that isn't known read. College has one,
    fitted on 2022-2025, and it is too high for short third downs (1-3 yards) of older seasons, by 3.6 points in
    2004-2013 and 1.4 in 2014-2021, and by 1.2 for long ones (8 or more) in 2026 so far. Part of the 2004-2013 gap is
    goal to go from the 10 or farther, which ESPN stored as a distance of 0 and which reads the 1-yard rate.

    ``tools/fit_third_down_curves.py`` rebuilds the files, and the ``.meta.json`` beside each names its data.

    Args:
        league: ``"cfb"`` or ``"nfl"``.
        season: The plays' season; ``None`` reads the newest curve.

    Returns:
        ``distance: Int64 (1..25), rate: Float64, n: Int64``.

    Example:
        Quick start::

            from sportsdataverse.football.usage_box import load_third_down_curve
            load_third_down_curve("nfl", 2010).filter(pl.col("distance") == 3)
    """
    older = [stem for last, stem in _OLDER_CURVES.get(league, ()) if season is not None and int(season) <= last]
    stem = older[0] if older else f"{league}_third_down_conversion"
    path = files(f"sportsdataverse.{league}") / "models" / f"{stem}.parquet"
    with path.open("rb") as f:
        return pl.read_parquet(f)


# --------------------------------------------------------------------------
# frame preparation
# --------------------------------------------------------------------------
def _col(frame: pl.DataFrame, *names: str) -> str | None:
    for n in names:
        if n in frame.columns:
            return n
    return None


def _standing_scrimmage(plays: pl.DataFrame) -> pl.DataFrame:
    """Scrimmage plays that counted (no nullifying penalty), typed for the aggregations."""
    if "scrimmage_play" not in plays.columns:
        return plays.clear()
    # drive points first, over every play: field goals and return TDs are special-teams rows
    df = with_drive_points(plays, out="u_drive_pts").filter(pl.col("scrimmage_play") == True)  # noqa: E712
    if "penalty_no_play" in df.columns:
        df = df.filter(pl.col("penalty_no_play").fill_null(False) == False)  # noqa: E712
    down = _col(df, "start.down", "down")
    dist = _col(df, "start.distance", "distance")
    exprs: list[pl.Expr] = []
    exprs.append((pl.col(down).cast(pl.Int64, strict=False) if down else pl.lit(None, dtype=pl.Int64)).alias("td_down"))
    exprs.append(
        (pl.col(dist).cast(pl.Float64, strict=False) if dist else pl.lit(None, dtype=pl.Float64))
        .clip(1, _TD_MAX_DISTANCE)
        .round(0)
        .cast(pl.Int64)
        .alias("td_distance")
    )
    for c, dt in (
        ("rush", pl.Boolean),
        ("pass", pl.Boolean),
        ("target", pl.Boolean),
        ("completion", pl.Boolean),
        ("first_down_created", pl.Boolean),
        ("touchdown", pl.Boolean),
        ("EPA_explosive", pl.Boolean),
        ("EPA_success", pl.Boolean),
        ("rz_play", pl.Boolean),
        ("scoring_opp", pl.Boolean),
        ("defense_score_play", pl.Boolean),
    ):
        exprs.append(
            (pl.col(c).cast(dt, strict=False).fill_null(False) if c in df.columns else pl.lit(False)).alias(f"u_{c}")
        )
    for c in ("EPA", "statYardage", "yds_rushed", "yds_receiving", "air_yards"):
        exprs.append(
            (pl.col(c).cast(pl.Float64, strict=False) if c in df.columns else pl.lit(None, dtype=pl.Float64)).alias(
                f"u_{c}"
            )
        )
    # the offense's own touchdown: a pick-six or fumble-return score is the defense's
    df = df.with_columns(exprs).with_columns(u_touchdown=pl.col("u_touchdown") & ~pl.col("u_defense_score_play"))
    return df.with_columns(
        converted=(pl.col("u_first_down_created") | pl.col("u_touchdown")),
        fd_or_td=(pl.col("u_first_down_created") | pl.col("u_touchdown")),
    )


def _misses_have_air_yards(df: pl.DataFrame) -> bool:
    """Whether the game's incompletions carry air yards, so that a mean over targets is a depth of target.

    *df* is the plays of ONE game, as every caller passes: one charted miss answers for the whole frame, so
    in a frame of several games one with the NFL's charting would speak for those without it.
    """
    missed = pl.col("u_target") & ~pl.col("u_completion")
    return not df.filter(missed & pl.col("u_air_yards").is_not_null()).is_empty()


def _null_safe_sum(expr: pl.Expr) -> pl.Expr:
    """Sum that stays null when every value is null (no curve loaded), so
    ``third_down_over_expected`` never reads as "conversions minus nothing"."""
    return pl.when(expr.drop_nulls().len() > 0).then(expr.sum()).otherwise(None)


def _third_downs(df: pl.DataFrame) -> pl.DataFrame:
    return df.filter((pl.col("td_down") == 3) & pl.col("td_distance").is_not_null())


def _with_expected(df: pl.DataFrame, curve: pl.DataFrame | None) -> pl.DataFrame:
    """Attach ``expected`` (the curve's rate at the play's yards to go) to third downs."""
    if curve is None or curve.height == 0:
        return df.with_columns(expected=pl.lit(None, dtype=pl.Float64))
    c = curve.select(pl.col("distance").cast(pl.Int64).alias("td_distance"), pl.col("rate").alias("expected"))
    return df.join(c, on="td_distance", how="left")


def _team_col(df: pl.DataFrame, side: str) -> str:
    return "pos_team" if side == "off" else "def_pos_team"


# --------------------------------------------------------------------------
# sections
# --------------------------------------------------------------------------
def _player_rows(df: pl.DataFrame, curve: pl.DataFrame | None, positions: dict[str, Any]) -> pl.DataFrame:
    """Long (play, player, role) rows for rushers and receivers."""
    parts = []
    if "rusher_player_id" in df.columns or "rusher_player_name" in df.columns:
        r = df.filter(pl.col("u_rush") == True).with_columns(  # noqa: E712
            player_id=pl.col("rusher_player_id").cast(pl.Utf8)
            if "rusher_player_id" in df.columns
            else pl.lit(None, dtype=pl.Utf8),
            player_name=pl.col("rusher_player_name").cast(pl.Utf8)
            if "rusher_player_name" in df.columns
            else pl.lit(None, dtype=pl.Utf8),
            role=pl.lit("rush"),
            yards=pl.coalesce(pl.col("u_yds_rushed"), pl.col("u_statYardage")),
        )
        parts.append(r)
    if "receiver_player_id" in df.columns or "receiver_player_name" in df.columns:
        t = df.filter(pl.col("u_target") == True).with_columns(  # noqa: E712
            player_id=pl.col("receiver_player_id").cast(pl.Utf8)
            if "receiver_player_id" in df.columns
            else pl.lit(None, dtype=pl.Utf8),
            player_name=pl.col("receiver_player_name").cast(pl.Utf8)
            if "receiver_player_name" in df.columns
            else pl.lit(None, dtype=pl.Utf8),
            role=pl.lit("target"),
            yards=pl.when(pl.col("u_completion"))
            .then(pl.coalesce(pl.col("u_yds_receiving"), pl.col("u_statYardage")))
            .otherwise(0.0),
        )
        parts.append(t)
    if not parts:
        return pl.DataFrame()
    long = pl.concat(parts, how="diagonal_relaxed")
    long = long.filter(pl.col("player_id").is_not_null() | pl.col("player_name").is_not_null())
    long = long.with_columns(
        player_key=pl.coalesce(pl.col("player_id"), pl.col("player_name")),
        is_third=(pl.col("td_down") == 3),
    )
    long = _with_expected(long, curve)
    return long


def _usage_agg(long: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    is_rush = pl.col("role") == "rush"
    is_target = pl.col("role") == "target"
    is_rec = is_target & pl.col("u_completion")
    yards = pl.col("yards")
    if "_usage_yard_delta" in long.columns:
        yards = yards + pl.col("_usage_yard_delta")
    touch = is_rush | is_rec
    third = pl.col("is_third")
    return long.group_by(keys, maintain_order=True).agg(
        rushes=is_rush.sum(),
        targets=is_target.sum(),
        receptions=is_rec.sum(),
        touches=touch.sum(),
        opportunities=pl.len(),
        rush_yards=yards.filter(is_rush).sum(),
        receiving_yards=yards.filter(is_rec).sum(),
        first_downs=pl.col("u_first_down_created").sum(),
        touchdowns=pl.col("u_touchdown").sum(),
        fd_or_td=pl.col("fd_or_td").sum(),
        explosive_plays=pl.col("u_EPA_explosive").sum(),
        successful_plays=pl.col("u_EPA_success").sum(),
        epa=pl.col("u_EPA").sum(),
        # the two halves of epa: a player's opportunities are his rushes and his targets
        rush_epa=pl.col("u_EPA").filter(is_rush).sum(),
        target_epa=pl.col("u_EPA").filter(is_target).sum(),
        rz_rushes=(is_rush & pl.col("u_rz_play")).sum(),
        rz_targets=(is_target & pl.col("u_rz_play")).sum(),
        rz_touches=(touch & pl.col("u_rz_play")).sum(),
        rz_touchdowns=(pl.col("u_rz_play") & pl.col("u_touchdown")).sum(),
        # aDOT's two halves: a target with no air yards (no catch spot in the text) is in
        # targets but in neither half, so adot is the mean over the targets that carry one
        air_yards=pl.col("u_air_yards").filter(is_target & pl.col("u_air_yards").is_not_null()).sum(),
        air_yards_targets=(is_target & pl.col("u_air_yards").is_not_null()).sum(),
        so_rushes=(is_rush & pl.col("u_scoring_opp")).sum(),
        so_targets=(is_target & pl.col("u_scoring_opp")).sum(),
        so_touches=(touch & pl.col("u_scoring_opp")).sum(),
        so_touchdowns=(pl.col("u_scoring_opp") & pl.col("u_touchdown")).sum(),
        third_down_opportunities=third.sum(),
        third_down_conversions=(third & pl.col("converted")).sum(),
        third_down_expected=_null_safe_sum(pl.col("expected").filter(third)),
    )


def _usage_rates(df: pl.DataFrame, team_totals: pl.DataFrame | None) -> pl.DataFrame:
    def _rate(num: str, den: str) -> pl.Expr:
        return pl.when(pl.col(den) > 0).then(pl.col(num) / pl.col(den)).otherwise(None)

    df = df.with_columns(
        fd_td_rate=_rate("fd_or_td", "opportunities"),
        explosive_rate=_rate("explosive_plays", "opportunities"),
        success_rate=_rate("successful_plays", "opportunities"),
        epa_per_opportunity=_rate("epa", "opportunities"),
        epa_per_rush=_rate("rush_epa", "rushes"),
        epa_per_target=_rate("target_epa", "targets"),
        adot=_rate("air_yards", "air_yards_targets"),
        rz_touchdown_rate=_rate("rz_touchdowns", "rz_touches"),
        so_touchdown_rate=_rate("so_touchdowns", "so_touches"),
        third_down_rate=_rate("third_down_conversions", "third_down_opportunities"),
        third_down_over_expected=pl.col("third_down_conversions") - pl.col("third_down_expected"),
    )
    if team_totals is not None:
        df = df.join(team_totals, on="pos_team", how="left").with_columns(
            target_share=_rate("targets", "team_targets"),
            first_down_share=_rate("first_downs", "team_first_downs"),
            touch_share=_rate("touches", "team_touches"),
            rz_touch_share=_rate("rz_touches", "team_rz_touches"),
            rz_target_share=_rate("rz_targets", "team_rz_targets"),
        )
    return df


def _team_totals(df: pl.DataFrame) -> pl.DataFrame:
    """Team denominators for the shares, from EVERY standing scrimmage play (an
    unattributed target still counts against the team), so shares sum to at most one."""
    touch = pl.col("u_rush") | (pl.col("u_target") & pl.col("u_completion"))
    return df.group_by("pos_team").agg(
        team_targets=pl.col("u_target").sum(),
        team_first_downs=pl.col("u_first_down_created").sum(),
        team_touches=touch.sum(),
        # the red-zone denominators: the player's rz_touches / rz_targets definition
        # (a rush or a reception / a target, on a play 20 or fewer yards from the end zone) over the whole team
        team_rz_touches=(touch & pl.col("u_rz_play")).sum(),
        team_rz_targets=(pl.col("u_target") & pl.col("u_rz_play")).sum(),
    )


def _repr_items(text: str) -> list[str]:
    """Items of a bracketed Python / numpy repr, one per string or number literal.

    ``ast.literal_eval`` is wrong for numpy's repr: ``"['5152441' '5220449']"``
    has no commas, so the two adjacent string literals concatenate into ONE
    id ``'51524415220449'`` without raising. Tokenizing keeps every literal
    separate and reads ``"['a', 'b']"``, ``"['a' 'b']"`` and a line-wrapped
    numpy repr the same way; ``None`` (a NAME token) is skipped.
    """
    if not text.startswith(("[", "(")):
        return []
    out: list[str] = []
    try:
        for tok in tokenize.generate_tokens(io.StringIO(text).readline):
            if tok.type in (tokenize.STRING, tokenize.NUMBER):
                out.append(str(ast.literal_eval(tok.string)))
    except (tokenize.TokenError, ValueError, SyntaxError):
        return []
    return out


def _decode_list_cell(v: Any) -> list[str] | None:
    """A list cell as stored in a final.json: JSON, a Python / numpy repr, or already a list."""
    if v is None:
        return None
    if isinstance(v, (list, tuple)):
        return [str(x) for x in v if x is not None]
    if isinstance(v, str):
        text = v.strip()
        if not text:
            return []
        try:
            out = json.loads(text)
        except ValueError:
            return _repr_items(text)
        return [str(x) for x in out if x is not None] if isinstance(out, (list, tuple)) else []
    return []


def _tackle_rows(
    participants: pl.DataFrame,
    plays: pl.DataFrame,
    positions: dict[str, Any],
    teams: dict[str, str] | None = None,
) -> pl.DataFrame:
    """Long (play, tackler, kind) rows from the participants' tackler / assist lists.

    ``def_pos_team`` is the TACKLER's team: the play's offense when the game
    roster (``teams``: athlete id -> team id) lists him there -- a punt-coverage
    tackle, a tackle after an interception or fumble -- else the play's defense
    (also when the roster doesn't list him). ``on_offense`` flags the former.
    """
    need = {"play_id"}
    if participants is None or participants.height == 0 or not need <= set(participants.columns):
        return pl.DataFrame()
    if "id" not in plays.columns or "def_pos_team" not in plays.columns:
        return pl.DataFrame()
    # list columns arrive as List(Utf8) live, but as stringified cells from a
    # committed final.json (JSON, or a Python repr with single quotes)
    list_cols = [
        c
        for c in ("tackler_player_ids", "assisted_by_player_ids", "tackler_player_names", "assisted_by_player_names")
        if c in participants.columns
    ]
    decoded = participants.with_columns(
        [
            (
                pl.col(c).map_elements(_decode_list_cell, return_dtype=pl.List(pl.Utf8))
                if participants.schema[c] == pl.Utf8
                else pl.col(c).cast(pl.List(pl.Utf8), strict=False)
            ).alias(c)
            for c in list_cols
        ]
    )

    def flag(c: str) -> pl.Expr:
        # without the column: every play is a scrimmage play that stood (the old behavior)
        return (
            pl.col(c).cast(pl.Boolean, strict=False).fill_null(False)
            if c in plays.columns
            else pl.lit(c == "scrimmage_play")
        )

    base = plays.select(
        pl.col("id").cast(pl.Int64, strict=False).alias("play_id"),
        pl.col("def_pos_team"),
        pl.col("pos_team"),
        (flag("scrimmage_play") & ~flag("penalty_no_play")).alias("standing"),
    ).join(decoded.with_columns(pl.col("play_id").cast(pl.Int64, strict=False)), on="play_id", how="inner")
    parts = []
    for col, kind in (("tackler_player_ids", "tackle"), ("assisted_by_player_ids", "assist")):
        if col not in base.columns:
            continue
        names_col = col.replace("_ids", "_names")
        rows = base.select(
            "play_id",
            "def_pos_team",
            "pos_team",
            "standing",
            pl.col(col).alias("ids"),
            (pl.col(names_col) if names_col in base.columns else pl.lit([], dtype=pl.List(pl.Utf8))).alias("names"),
        ).filter(pl.col("ids").list.len() > 0)
        if rows.height == 0:
            continue
        # ids and names are parallel lists (built from the same participant rows)
        same_len = rows.filter(pl.col("ids").list.len() == pl.col("names").list.len())
        rows = (
            same_len.explode(["ids", "names"], empty_as_null=True)
            if same_len.height == rows.height
            else rows.explode("ids", empty_as_null=True).with_columns(names=pl.lit(None, dtype=pl.Utf8))
        )
        rows = rows.with_columns(
            player_id=pl.col("ids").cast(pl.Utf8),
            player_name=pl.col("names").cast(pl.Utf8),
            kind=pl.lit(kind),
        ).drop("ids", "names")
        parts.append(rows)
    if not parts:
        return pl.DataFrame()
    long = pl.concat(parts, how="diagonal_relaxed").filter(pl.col("player_id").is_not_null())
    roster_team = pl.col("player_id").replace_strict(teams or {}, default=None, return_dtype=pl.Utf8)
    on_offense = (roster_team == pl.col("pos_team").cast(pl.Utf8)).fill_null(False)
    long = long.with_columns(
        on_offense=on_offense,
        # the tackle-share credits: the defense's own standing scrimmage snaps (no kickoff,
        # punt or field-goal coverage, nothing a penalty wiped out, no offense after a turnover)
        scrimmage=pl.col("standing") & ~on_offense,
        def_pos_team=pl.when(on_offense).then(pl.col("pos_team")).otherwise(pl.col("def_pos_team")),
        position_group=pl.col("player_id").map_elements(lambda pid: positions.get(pid), return_dtype=pl.Utf8),
    ).drop("pos_team", "standing")
    return long


def _tackle_agg(long: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    points = pl.when(pl.col("kind") == "tackle").then(1.0).otherwise(0.5)
    g = long.group_by(keys, maintain_order=True).agg(
        tackles=(pl.col("kind") == "tackle").sum(),
        assists=(pl.col("kind") == "assist").sum(),
        scrimmage_tackle_points=points.filter(pl.col("scrimmage")).sum(),
    )
    g = g.with_columns(tackle_points=pl.col("tackles") + 0.5 * pl.col("assists"))
    team = g.group_by("def_pos_team").agg(
        team_tackle_points=pl.col("tackle_points").sum(),
        team_scrimmage_tackle_points=pl.col("scrimmage_tackle_points").sum(),
    )
    return g.join(team, on="def_pos_team", how="left").with_columns(
        tackle_share=pl.when(pl.col("team_scrimmage_tackle_points") > 0)
        .then(pl.col("scrimmage_tackle_points") / pl.col("team_scrimmage_tackle_points"))
        .otherwise(None)
    )


def _drive_frame(df: pl.DataFrame) -> pl.DataFrame:
    """One row per (pos_team, drive) with plays, EPA, success, yards, points, script."""
    if "drive.id" not in df.columns or "pos_team" not in df.columns:
        return pl.DataFrame()
    d = df.filter(pl.col("drive.id").is_not_null())
    if d.height == 0:
        return pl.DataFrame()
    half = (
        pl.col("half").cast(pl.Int64, strict=False)
        if "half" in d.columns
        else (pl.when(pl.col("period").cast(pl.Int64, strict=False) <= 2).then(1).otherwise(2))
    )
    order = _col(d, "game_play_number", "sequenceNumber", "id")
    drv = (
        d.with_columns(half=half, _ord=pl.col(order).cast(pl.Int64, strict=False) if order else pl.int_range(pl.len()))
        .group_by(["pos_team", "drive.id"], maintain_order=True)
        .agg(
            half=pl.col("half").min(),
            first_play=pl.col("_ord").min(),
            plays=pl.len(),
            epa=pl.col("u_EPA").sum(),
            successes=pl.col("u_EPA_success").sum(),
            yards=pl.col("u_statYardage").sum(),
            touchdown=pl.col("u_touchdown").any(),
            rz=pl.col("u_rz_play").any(),
            scoring_opp=pl.col("u_scoring_opp").any(),
            drive_pts=pl.col("u_drive_pts").first() if "u_drive_pts" in d.columns else pl.lit(0.0),
        )
        .sort(["pos_team", "half", "first_play"])
    )
    drv = drv.with_columns(
        drive_index=pl.int_range(pl.len()).over(["pos_team", "half"]),
    ).with_columns(
        script=pl.when(pl.col("drive_index") < _SCRIPTED_DRIVES_PER_HALF)
        .then(pl.lit("scripted"))
        .otherwise(pl.lit("non_scripted"))
    )
    return drv


def _drive_eff(drv: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    g = drv.group_by(keys, maintain_order=True).agg(
        drives=pl.len(),
        plays=pl.col("plays").sum(),
        epa=pl.col("epa").sum(),
        successes=pl.col("successes").sum(),
        yards=pl.col("yards").sum(),
        points=pl.col("drive_pts").sum(),
        touchdowns=pl.col("touchdown").sum(),
        scoring_opps=pl.col("scoring_opp").sum(),
    )

    def _rate(num: str, den: str) -> pl.Expr:
        return pl.when(pl.col(den) > 0).then(pl.col(num) / pl.col(den)).otherwise(None)

    return g.with_columns(
        epa_per_play=_rate("epa", "plays"),
        success_rate=_rate("successes", "plays"),
        yards_per_play=_rate("yards", "plays"),
        points_per_drive=_rate("points", "drives"),
        touchdown_rate=_rate("touchdowns", "drives"),
        scoring_opp_rate=_rate("scoring_opps", "drives"),
    )


def _zone_eff(df: pl.DataFrame, drv: pl.DataFrame, flag: str, prefix: str) -> pl.DataFrame:
    """Per pos_team efficiency inside a zone: trips (drives touching it), plays, TDs, points."""
    drive_flag = {"rz_play": "rz", "scoring_opp": "scoring_opp"}[flag]
    zone_plays = df.filter(pl.col(f"u_{flag}") == True)  # noqa: E712
    per_play = zone_plays.group_by("pos_team").agg(
        **{
            f"{prefix}_plays": pl.len(),
            f"{prefix}_successes": pl.col("u_EPA_success").sum(),
            f"{prefix}_epa": pl.col("u_EPA").sum(),
            f"{prefix}_touchdowns": pl.col("u_touchdown").sum(),
            f"{prefix}_targets": pl.col("u_target").sum(),
            f"{prefix}_rushes": pl.col("u_rush").sum(),
            f"{prefix}_touches": (pl.col("u_rush") | (pl.col("u_target") & pl.col("u_completion"))).sum(),
        }
    )
    trips = (
        drv.filter(pl.col(drive_flag) == True)  # noqa: E712
        .group_by("pos_team")
        .agg(**{f"{prefix}_trips": pl.len(), f"{prefix}_points": pl.col("drive_pts").sum()})
        if drv.height
        else pl.DataFrame(schema={"pos_team": per_play.schema.get("pos_team", pl.Int64)})
    )
    out = per_play.join(trips, on="pos_team", how="full", coalesce=True)

    def _rate(num: str, den: str) -> pl.Expr:
        return pl.when(pl.col(den) > 0).then(pl.col(num) / pl.col(den)).otherwise(None)

    for c in (f"{prefix}_trips", f"{prefix}_points"):
        if c not in out.columns:
            out = out.with_columns(pl.lit(0).alias(c))
    return out.with_columns(
        **{
            f"{prefix}_touchdown_rate": _rate(f"{prefix}_touchdowns", f"{prefix}_trips"),
            f"{prefix}_points_per_trip": _rate(f"{prefix}_points", f"{prefix}_trips"),
            f"{prefix}_success_rate": _rate(f"{prefix}_successes", f"{prefix}_plays"),
            f"{prefix}_epa_per_play": _rate(f"{prefix}_epa", f"{prefix}_plays"),
        }
    )


def _nfl_kneel_attempts(plays: pl.DataFrame) -> pl.DataFrame | None:
    """Standing third-down kneels count only in ESPN's NFL team denominator."""
    down = _col(plays, "start.down", "down")
    if not down or "kneel_down" not in plays.columns:
        return None
    kneel = pl.col("kneel_down").cast(pl.Boolean, strict=False).fill_null(False)
    # A historical frame can flag a kneel as scrimmage. It is already in the count there.
    kneel &= ~pl.col("scrimmage_play").cast(pl.Boolean, strict=False).fill_null(False)
    if "penalty_no_play" in plays.columns:
        kneel &= ~pl.col("penalty_no_play").cast(pl.Boolean, strict=False).fill_null(False)
    third = pl.col(down).cast(pl.Int64, strict=False) == 3
    return plays.select(pl.col("pos_team").filter(kneel & third)).with_columns(
        converted=pl.lit(False), expected=pl.lit(None, pl.Float64)
    )


def _team_rows(
    df: pl.DataFrame, drv: pl.DataFrame, curve: pl.DataFrame | None, kneels: pl.DataFrame | None = None
) -> pl.DataFrame:
    if "pos_team" not in df.columns or df.height == 0:
        return pl.DataFrame()
    third = _with_expected(_third_downs(df), curve)
    base = df.group_by("pos_team").agg(
        plays=pl.len(),
        rushes=pl.col("u_rush").sum(),
        targets=pl.col("u_target").sum(),
        completions=pl.col("u_completion").sum(),
        touches=(pl.col("u_rush") | (pl.col("u_target") & pl.col("u_completion"))).sum(),
        first_downs=pl.col("u_first_down_created").sum(),
        touchdowns=pl.col("u_touchdown").sum(),
        explosive_plays=pl.col("u_EPA_explosive").sum(),
        successful_plays=pl.col("u_EPA_success").sum(),
        epa=pl.col("u_EPA").sum(),
    )
    if kneels is not None and kneels.height:
        # Join the attempts after the curve lookup. A kneel contributes neither a conversion nor a fitted value.
        third = pl.concat([third.select(kneels.columns), kneels], how="vertical_relaxed")
    t3 = third.group_by("pos_team").agg(
        third_down_opportunities=pl.len(),
        third_down_conversions=pl.col("converted").sum(),
        third_down_expected=_null_safe_sum(pl.col("expected")),
    )
    out = base.join(t3, on="pos_team", how="left")
    out = out.join(_zone_eff(df, drv, "rz_play", "rz"), on="pos_team", how="left")
    out = out.join(_zone_eff(df, drv, "scoring_opp", "so"), on="pos_team", how="left")
    # a team with no play in a zone has no _zone_eff row: its touch counts there are 0, never the
    # null aggregate_usage_box reads as "built before the column existed" (which would null its season)
    out = out.with_columns(pl.col("rz_touches", "so_touches").fill_null(0))

    def _rate(num: str, den: str) -> pl.Expr:
        return pl.when(pl.col(den) > 0).then(pl.col(num) / pl.col(den)).otherwise(None)

    return out.with_columns(
        success_rate=_rate("successful_plays", "plays"),
        explosive_rate=_rate("explosive_plays", "plays"),
        epa_per_play=_rate("epa", "plays"),
        third_down_rate=_rate("third_down_conversions", "third_down_opportunities"),
        third_down_over_expected=pl.col("third_down_conversions") - pl.col("third_down_expected"),
    )


# --------------------------------------------------------------------------
# special teams
# --------------------------------------------------------------------------
_ST_FLAGS = (
    "kickoff_play",
    "kickoff_tb",
    "kickoff_onside",
    "kickoff_oob",
    "kickoff_fair_catch",
    "punt",
    "punt_tb",
    "punt_fair_catch",
    "punt_downed",
    "punt_oob",
    "punt_blocked",
    "fg_attempt",
    "fg_made",
    "xp_attempt",
    "xp_made",
    "touchdown",
    "defense_score_play",
    "penalty_no_play",
)
_ST_NUMS = (
    "yds_kickoff",
    "yds_kickoff_return",
    "yds_punted",
    "yds_punt_return",
    "yds_fg",
    "EPA",
    "pos_score_pts",
    "start.yardsToEndzone",
)
_ST_IDS = (
    "kickoff_player",
    "kickoff_return_player",
    "punter_player",
    "punt_return_player",
    "fg_kicker_player",
    "xp_kicker_player",
    "fg_block_player",
    "punt_block_player",
)
_ST_TEAMS = (
    "pos_team",
    "def_pos_team",
    "kicking_team",
    "return_team",
    "kick_return_team",
    "punt_return_team",
    "punt_team",
    "fg_team",
)


def _st_frame(plays: pl.DataFrame, league: str) -> pl.DataFrame:
    """Special-teams rows typed for the aggregations (kickoffs, punts, FGs, XPs that stood)."""
    if plays.height == 0:
        return plays.clear()
    exprs: list[pl.Expr] = []
    for c in _ST_FLAGS:
        exprs.append(
            (pl.col(c).cast(pl.Boolean, strict=False).fill_null(False) if c in plays.columns else pl.lit(False)).alias(
                f"s_{c}"
            )
        )
    for c in _ST_NUMS:
        exprs.append(
            (pl.col(c).cast(pl.Float64, strict=False) if c in plays.columns else pl.lit(None, dtype=pl.Float64)).alias(
                f"s_{c}"
            )
        )
    for c in _ST_IDS:
        for suffix in ("_id", "_name"):
            col = f"{c}{suffix}"
            exprs.append(
                (
                    pl.col(col).cast(pl.Utf8, strict=False) if col in plays.columns else pl.lit(None, dtype=pl.Utf8)
                ).alias(f"s_{col}")
            )
    for c in _ST_TEAMS:
        exprs.append(
            (pl.col(c).cast(pl.Int64, strict=False) if c in plays.columns else pl.lit(None, dtype=pl.Int64)).alias(
                f"s_{c}"
            )
        )
    has_type = "type.text" in plays.columns
    exprs.append((pl.col("type.text").cast(pl.Utf8) if has_type else pl.lit(None, dtype=pl.Utf8)).alias("s_type.text"))
    # the typed copies and the raw columns the rules below read, not the whole plays frame
    raw = [c for c in ("field_goal_result", "text", "type.text") if c in plays.columns]
    df = plays.select(*raw, *exprs).filter(pl.col("s_penalty_no_play") == False)  # noqa: E712
    return df.filter(
        pl.col("s_kickoff_play") | pl.col("s_punt") | pl.col("s_fg_attempt") | pl.col("s_xp_attempt")
    ).with_columns(
        # kickoffs: pos_team is the RECEIVING team; the kicker's EPA is the negation
        kick_team=pl.coalesce(pl.col("s_kicking_team"), pl.col("s_def_pos_team")),
        kick_ret_team=pl.coalesce(pl.col("s_kick_return_team"), pl.col("s_return_team"), pl.col("s_pos_team")),
        punt_ret_team=pl.coalesce(pl.col("s_punt_return_team"), pl.col("s_def_pos_team")),
        # a blocked field goal, whether or not the text names the blocker: "Terrell Burt 62 Yd Return of
        # Blocked Field Goal (Chris Callahan Kick)" (CFB 400547865) names none and was counted nowhere
        s_fg_blocked=pl.col("s_fg_attempt")
        & (
            pl.col("s_fg_block_player_name").is_not_null()
            | (
                (pl.col("field_goal_result") == "blocked").fill_null(False)
                if "field_goal_result" in plays.columns
                else pl.lit(False)
            )
        ),
        fg_kick_team=pl.coalesce(pl.col("s_fg_team"), pl.col("s_pos_team")),
        kick_epa=-pl.col("s_EPA"),
        punt_landing=(pl.col("s_start.yardsToEndzone") - pl.col("s_yds_punted")),
        # the returner's side scored. The kicking team taking a fumbled or muffed return in reads, in the NFL text, as
        # an uppercase "RECOVERED by GB-N.Collins ... TOUCHDOWN" (a lowercase "recovers" is the returner's own side),
        # and has its own play type in CFB, one for kickoffs and one for punts
        return_td=pl.col("s_touchdown")
        & (
            ~pl.col("text").cast(pl.Utf8).str.contains(r"(?s)RECOVERED by [A-Z]{2,3}-.*TOUCHDOWN").fill_null(False)
            if "text" in plays.columns
            else pl.lit(True)
        )
        & (
            ~pl.col("type.text").cast(pl.Utf8).is_in(_KICKING_TEAM_TD_TYPES).fill_null(False)
            if league == "cfb" and "type.text" in plays.columns
            else pl.lit(True)
        ),
        kick_returned=(
            pl.col("s_kickoff_play")
            & ~pl.col("s_kickoff_tb")
            & ~pl.col("s_kickoff_oob")
            & ~pl.col("s_kickoff_onside")
            & ~pl.col("s_kickoff_fair_catch")
            & pl.col("s_kickoff_return_player_name").is_not_null()
        ),
        punt_returned=(
            pl.col("s_punt")
            & ~pl.col("s_punt_tb")
            & ~pl.col("s_punt_fair_catch")
            & ~pl.col("s_punt_downed")
            & ~pl.col("s_punt_oob")
            & ~pl.col("s_punt_blocked")
            & pl.col("s_punt_return_player_name").is_not_null()
        ),
    )


def _st_rate(num: str, den: str) -> pl.Expr:
    return pl.when(pl.col(den) > 0).then(pl.col(num) / pl.col(den)).otherwise(None)


def _merge_players(parts: list[pl.DataFrame], team_col: str) -> pl.DataFrame:
    """Full-join per-player frames on (team, player_key), coalescing id and name."""
    parts = [f for f in parts if f is not None and f.height]
    if not parts:
        return pl.DataFrame()
    out = parts[0]
    for f in parts[1:]:
        out = (
            out.join(f, on=[team_col, "player_key"], how="full", coalesce=True, suffix="_r")
            .with_columns(
                player_id=pl.coalesce(pl.col("player_id"), pl.col("player_id_r")),
                player_name=pl.coalesce(pl.col("player_name"), pl.col("player_name_r")),
            )
            .drop("player_id_r", "player_name_r")
        )
    return out


def _key_players(frames: list[tuple[pl.DataFrame, str, str]], team_col: str) -> list[pl.DataFrame]:
    """Give one player one ``player_key`` across every source frame of a section.

    ``frames`` are ``(frame, id_col, name_col)``. A player's id and name reach the
    plays through different routes (ESPN's participants, the box score, the play
    text), so one source can carry his id where another has only his name -- keyed
    on ``coalesce(id, name)`` per source, the same kicker then lands twice: once
    under his id with the kickoffs and once under his name with the field goals.
    Every (id, name) pair seen on any source builds a per-team name -> id and
    id -> name map; each row is keyed on ``coalesce(id, id_from_name, name)`` and
    carries the resolved ``player_id`` / ``player_name``, so the per-source
    aggregates merge into one row.
    """
    pairs = pl.concat(
        [f.select(pl.col(team_col), pl.col(i).alias("_pid"), pl.col(n).alias("_pname")) for f, i, n in frames],
        how="vertical_relaxed",
    ).filter(pl.col("_pid").is_not_null() & pl.col("_pname").is_not_null())
    # A name resolves to an id only when the team has exactly one id under that
    # name: two same-name players would otherwise fold a name-only row into an
    # arbitrary one of them, so an ambiguous name stays keyed on the name.
    name_to_id = (
        pairs.group_by(team_col, "_pname")
        .agg(pl.col("_pid").first().alias("_id_from_name"), pl.col("_pid").n_unique().alias("_n_ids"))
        .with_columns(_id_from_name=pl.when(pl.col("_n_ids") == 1).then(pl.col("_id_from_name")).otherwise(None))
        .drop("_n_ids")
    )
    # sort() keeps the name deterministic when a source spells one id two ways
    id_to_name = pairs.group_by(team_col, "_pid").agg(pl.col("_pname").sort().first().alias("_name_from_id"))
    out = []
    for f, i, n in frames:
        out.append(
            f.join(name_to_id, left_on=[team_col, n], right_on=[team_col, "_pname"], how="left")
            .join(id_to_name, left_on=[team_col, i], right_on=[team_col, "_pid"], how="left")
            .with_columns(
                player_id=pl.coalesce(pl.col(i), pl.col("_id_from_name")),
                player_name=pl.coalesce(pl.col(n), pl.col("_name_from_id")),
            )
            .with_columns(player_key=pl.coalesce(pl.col("player_id"), pl.col("player_name")))
            .drop("_id_from_name", "_name_from_id")
        )
    return out


def _fill_counts(df: pl.DataFrame, skip: tuple[str, ...]) -> pl.DataFrame:
    return df.with_columns(
        [
            pl.col(c).fill_null(0)
            for c in df.columns
            if c not in skip and not c.endswith("_long") and df.schema[c].is_numeric()
        ]
    )


#: Rows whose extra point is ``pos_team``'s whatever the score did: its own run or pass, or the try's own row.
_OFFENSE_TRY_TYPES = r"^(?:Rushing Touchdown|Passing Touchdown|Extra Point|Blocked PAT|Defensive 2pt)"


def xp_kick_team(prefix: str = "") -> pl.Expr:
    """The team trying the extra point: the one that scored the touchdown the try is written on.

    ``pos_team`` on its own-row try and after its own touchdown; ``def_pos_team`` after a pick-six, a fumble
    or punt return or a blocked kick (``defense_score_play``), unless the score says ``pos_team`` scored (an
    interception fumbled back for a touchdown). The flags miss some scores by the other side (a kickoff the
    kicking team recovered for a touchdown), so a swing of six or more to it decides too, except where the
    play itself says who scored: a run or a pass, or a try on its own row, whose score ESPN posted late or
    to the wrong side. A kick the defense returned for two is no touchdown, so it stays with ``pos_team``,
    which kicked it. A score that is missing or did not move decides nothing.

    Args:
        prefix: Prefix of the play columns read (``"s_"`` in the special-teams frame).

    Returns:
        The team id expression.
    """

    def c(name: str) -> pl.Expr:
        return pl.col(prefix + name)

    pos_scored = (c("pos_score_pts") >= 6).fill_null(False)
    by_flag = c("touchdown") & c("defense_score_play") & ~pos_scored
    by_score = (c("pos_score_pts") <= -6) & ~c("type.text").cast(pl.Utf8).str.contains(_OFFENSE_TRY_TYPES)
    return (
        pl.when(by_flag.fill_null(False) | by_score.fill_null(False)).then(c("def_pos_team")).otherwise(c("pos_team"))
    )


def _st_kicker_rows(st: pl.DataFrame) -> pl.DataFrame:
    """Per (kicking team, kicker): kickoffs + coverage allowed, field goals by range, extra points."""
    ko = st.filter(pl.col("s_kickoff_play")).with_columns(pos_team=pl.col("kick_team"))
    fg = st.filter(pl.col("s_fg_attempt")).with_columns(
        pos_team=pl.col("fg_kick_team"),
        blocked=pl.col("s_fg_blocked"),
    )
    xp = st.filter(pl.col("s_xp_attempt")).with_columns(pos_team=xp_kick_team("s_"))
    # one key per kicker across the three sources: the kickoffs may carry his id
    # where the field goals carry only his name (or the other way round)
    ko, fg, xp = _key_players(
        [
            (ko, "s_kickoff_player_id", "s_kickoff_player_name"),
            (fg, "s_fg_kicker_player_id", "s_fg_kicker_player_name"),
            (xp, "s_xp_kicker_player_id", "s_xp_kicker_player_name"),
        ],
        "pos_team",
    )
    ko_agg = (
        ko.filter(pl.col("player_key").is_not_null())
        .group_by(["pos_team", "player_key"])
        .agg(
            player_id=pl.col("player_id").drop_nulls().first(),
            player_name=pl.col("player_name").drop_nulls().first(),
            kickoffs=pl.len(),
            kickoff_yards=pl.col("s_yds_kickoff").sum(),
            kickoff_touchbacks=pl.col("s_kickoff_tb").sum(),
            kickoff_onside=pl.col("s_kickoff_onside").sum(),
            kickoff_out_of_bounds=pl.col("s_kickoff_oob").sum(),
            kickoff_returns_allowed=pl.col("kick_returned").sum(),
            kickoff_return_yards_allowed=pl.col("s_yds_kickoff_return").filter(pl.col("kick_returned")).sum(),
            kickoff_return_tds_allowed=(pl.col("kick_returned") & pl.col("return_td")).sum(),
            kickoff_epa=pl.col("kick_epa").sum(),
        )
    )
    d = pl.col("s_yds_fg")
    fg_agg = (
        fg.filter(pl.col("player_key").is_not_null())
        .group_by(["pos_team", "player_key"])
        .agg(
            player_id=pl.col("player_id").drop_nulls().first(),
            player_name=pl.col("player_name").drop_nulls().first(),
            fg_attempts=pl.len(),
            fg_made=pl.col("s_fg_made").sum(),
            fg_long=d.filter(pl.col("s_fg_made")).max(),
            fg_blocked=pl.col("blocked").sum(),
            fg_0_39_attempts=(d < 40).sum(),
            fg_0_39_made=((d < 40) & pl.col("s_fg_made")).sum(),
            fg_40_49_attempts=((d >= 40) & (d < 50)).sum(),
            fg_40_49_made=((d >= 40) & (d < 50) & pl.col("s_fg_made")).sum(),
            fg_50_plus_attempts=(d >= 50).sum(),
            fg_50_plus_made=((d >= 50) & pl.col("s_fg_made")).sum(),
            fg_epa=pl.col("s_EPA").sum(),
        )
    )
    xp_agg = (
        xp.filter(pl.col("player_key").is_not_null())
        .group_by(["pos_team", "player_key"])
        .agg(
            player_id=pl.col("player_id").drop_nulls().first(),
            player_name=pl.col("player_name").drop_nulls().first(),
            xp_attempts=pl.len(),
            xp_made=pl.col("s_xp_made").sum(),
        )
    )
    out = _merge_players([ko_agg, fg_agg, xp_agg], "pos_team")
    if out.height == 0:
        return out
    out = _fill_counts(out, ("pos_team", "player_key"))
    for c in (
        "kickoffs",
        "kickoff_yards",
        "kickoff_touchbacks",
        "kickoff_returns_allowed",
        "kickoff_return_yards_allowed",
        "fg_attempts",
        "fg_made",
        "xp_attempts",
        "xp_made",
    ):
        if c not in out.columns:
            out = out.with_columns(pl.lit(0).alias(c))
    return out.with_columns(
        kickoff_avg=_st_rate("kickoff_yards", "kickoffs"),
        kickoff_touchback_rate=_st_rate("kickoff_touchbacks", "kickoffs"),
        kickoff_return_avg_allowed=_st_rate("kickoff_return_yards_allowed", "kickoff_returns_allowed"),
        fg_pct=_st_rate("fg_made", "fg_attempts"),
        xp_pct=_st_rate("xp_made", "xp_attempts"),
    ).drop("player_key")


def _st_punter_rows(st: pl.DataFrame) -> pl.DataFrame:
    pu = st.filter(pl.col("s_punt")).with_columns(
        pos_team=pl.coalesce(pl.col("s_punt_team"), pl.col("s_pos_team")),
        inside_20=(~pl.col("s_punt_tb") & (pl.col("punt_landing") <= 20) & (pl.col("punt_landing") >= 0)),
    )
    if pu.height == 0:
        return pl.DataFrame()
    (pu,) = _key_players([(pu, "s_punter_player_id", "s_punter_player_name")], "pos_team")
    out = (
        pu.filter(pl.col("player_key").is_not_null())
        .group_by(["pos_team", "player_key"])
        .agg(
            player_id=pl.col("player_id").drop_nulls().first(),
            player_name=pl.col("player_name").drop_nulls().first(),
            punts=pl.len(),
            punt_yards=pl.col("s_yds_punted").sum(),
            punt_long=pl.col("s_yds_punted").max(),
            punt_touchbacks=pl.col("s_punt_tb").sum(),
            punt_inside_20=pl.col("inside_20").sum(),
            punt_fair_catches=pl.col("s_punt_fair_catch").sum(),
            punt_downed=pl.col("s_punt_downed").sum(),
            punt_out_of_bounds=pl.col("s_punt_oob").sum(),
            punt_blocked=pl.col("s_punt_blocked").sum(),
            punt_returns_allowed=pl.col("punt_returned").sum(),
            punt_return_yards_allowed=pl.col("s_yds_punt_return").filter(pl.col("punt_returned")).sum(),
            punt_return_tds_allowed=(pl.col("punt_returned") & pl.col("return_td")).sum(),
            punt_epa=pl.col("s_EPA").sum(),
        )
    )
    if out.height == 0:
        return out
    out = _fill_counts(out, ("pos_team", "player_key"))
    return (
        out.with_columns(
            punt_avg=_st_rate("punt_yards", "punts"),
            punt_net_yards=pl.col("punt_yards") - pl.col("punt_return_yards_allowed") - 20 * pl.col("punt_touchbacks"),
        )
        .with_columns(
            punt_net_avg=_st_rate("punt_net_yards", "punts"),
            punt_inside_20_rate=_st_rate("punt_inside_20", "punts"),
            punt_return_avg_allowed=_st_rate("punt_return_yards_allowed", "punt_returns_allowed"),
        )
        .drop("player_key")
    )


def _st_returner_rows(st: pl.DataFrame) -> pl.DataFrame:
    kr = st.filter(pl.col("kick_returned")).with_columns(pos_team=pl.col("kick_ret_team"))
    pr = st.filter(pl.col("punt_returned")).with_columns(pos_team=pl.col("punt_ret_team"))
    kr, pr = _key_players(
        [
            (kr, "s_kickoff_return_player_id", "s_kickoff_return_player_name"),
            (pr, "s_punt_return_player_id", "s_punt_return_player_name"),
        ],
        "pos_team",
    )
    kr_agg = (
        kr.filter(pl.col("player_key").is_not_null())
        .group_by(["pos_team", "player_key"])
        .agg(
            player_id=pl.col("player_id").drop_nulls().first(),
            player_name=pl.col("player_name").drop_nulls().first(),
            kick_returns=pl.len(),
            kick_return_yards=pl.col("s_yds_kickoff_return").sum(),
            kick_return_long=pl.col("s_yds_kickoff_return").max(),
            kick_return_tds=pl.col("return_td").sum(),
            kick_return_epa=pl.col("s_EPA").sum(),  # pos_team is the return team on a kickoff
        )
    )
    pr_agg = (
        pr.filter(pl.col("player_key").is_not_null())
        .group_by(["pos_team", "player_key"])
        .agg(
            player_id=pl.col("player_id").drop_nulls().first(),
            player_name=pl.col("player_name").drop_nulls().first(),
            punt_returns=pl.len(),
            punt_return_yards=pl.col("s_yds_punt_return").sum(),
            punt_return_long=pl.col("s_yds_punt_return").max(),
            punt_return_tds=pl.col("return_td").sum(),
            punt_return_epa=-pl.col("s_EPA").sum(),  # pos_team is the punting team on a punt
        )
    )
    out = _merge_players([kr_agg, pr_agg], "pos_team")
    if out.height == 0:
        return out
    out = _fill_counts(out, ("pos_team", "player_key"))
    for c in ("kick_returns", "kick_return_yards", "punt_returns", "punt_return_yards"):
        if c not in out.columns:
            out = out.with_columns(pl.lit(0).alias(c))
    return out.with_columns(
        kick_return_avg=_st_rate("kick_return_yards", "kick_returns"),
        punt_return_avg=_st_rate("punt_return_yards", "punt_returns"),
    ).drop("player_key")


def _st_block_rows(st: pl.DataFrame) -> pl.DataFrame:
    """Per (defending team, player): punts and field goals blocked."""
    pb = st.filter(pl.col("s_punt") & pl.col("s_punt_block_player_name").is_not_null()).select(
        def_pos_team=pl.col("punt_ret_team"),
        player_id=pl.col("s_punt_block_player_id"),
        player_name=pl.col("s_punt_block_player_name"),
        punt_blocks=pl.lit(1),
        fg_blocks=pl.lit(0),
    )
    fb = st.filter(pl.col("s_fg_attempt") & pl.col("s_fg_block_player_name").is_not_null()).select(
        def_pos_team=pl.col("s_def_pos_team"),
        player_id=pl.col("s_fg_block_player_id"),
        player_name=pl.col("s_fg_block_player_name"),
        punt_blocks=pl.lit(0),
        fg_blocks=pl.lit(1),
    )
    rows = pl.concat([pb, fb], how="diagonal_relaxed")
    if rows.height == 0:
        return pl.DataFrame()
    (rows,) = _key_players([(rows, "player_id", "player_name")], "def_pos_team")
    return (
        rows.group_by(["def_pos_team", "player_key"])
        .agg(
            player_id=pl.col("player_id").drop_nulls().first(),
            player_name=pl.col("player_name").drop_nulls().first(),
            punt_blocks=pl.col("punt_blocks").sum(),
            fg_blocks=pl.col("fg_blocks").sum(),
        )
        .with_columns(blocks=pl.col("punt_blocks") + pl.col("fg_blocks"))
        .drop("player_key")
    )


def _st_team_rates(out: pl.DataFrame) -> pl.DataFrame:
    out = _fill_counts(out.filter(pl.col("pos_team").is_not_null()), ("pos_team",))
    for c in (
        "kickoffs",
        "kickoff_touchbacks",
        "kickoff_returns_allowed",
        "kickoff_return_yards_allowed",
        "punts",
        "punt_yards",
        "punt_touchbacks",
        "punt_returns_allowed",
        "punt_return_yards_allowed",
        "kick_returns",
        "kick_return_yards",
        "punt_returns",
        "punt_return_yards",
        "fg_attempts",
        "fg_made",
    ):
        if c not in out.columns:
            out = out.with_columns(pl.lit(0).alias(c))
    return out.with_columns(
        punt_net_yards=pl.col("punt_yards") - pl.col("punt_return_yards_allowed") - 20 * pl.col("punt_touchbacks")
    ).with_columns(
        kickoff_touchback_rate=_st_rate("kickoff_touchbacks", "kickoffs"),
        kickoff_return_avg_allowed=_st_rate("kickoff_return_yards_allowed", "kickoff_returns_allowed"),
        punt_net_avg=_st_rate("punt_net_yards", "punts"),
        punt_return_avg_allowed=_st_rate("punt_return_yards_allowed", "punt_returns_allowed"),
        kick_return_avg=_st_rate("kick_return_yards", "kick_returns"),
        punt_return_avg=_st_rate("punt_return_yards", "punt_returns"),
        fg_pct=_st_rate("fg_made", "fg_attempts"),
    )


def _st_team_rows(st: pl.DataFrame) -> pl.DataFrame:
    """Per team: own kicking / punting / returns and the coverage and blocks against."""
    ko = st.filter(pl.col("s_kickoff_play"))
    kick = ko.group_by(pl.col("kick_team").alias("pos_team")).agg(
        kickoffs=pl.len(),
        kickoff_touchbacks=pl.col("s_kickoff_tb").sum(),
        kickoff_returns_allowed=pl.col("kick_returned").sum(),
        kickoff_return_yards_allowed=pl.col("s_yds_kickoff_return").filter(pl.col("kick_returned")).sum(),
        kickoff_return_tds_allowed=(pl.col("kick_returned") & pl.col("return_td")).sum(),
        kickoff_epa=pl.col("kick_epa").sum(),
    )
    kret = (
        ko.filter(pl.col("kick_returned"))
        .group_by(pl.col("kick_ret_team").alias("pos_team"))
        .agg(
            kick_returns=pl.len(),
            kick_return_yards=pl.col("s_yds_kickoff_return").sum(),
            kick_return_tds=pl.col("return_td").sum(),
            kick_return_epa=pl.col("s_EPA").sum(),
        )
    )
    pu = st.filter(pl.col("s_punt"))
    punt = pu.group_by(pl.coalesce(pl.col("s_punt_team"), pl.col("s_pos_team")).alias("pos_team")).agg(
        punts=pl.len(),
        punt_yards=pl.col("s_yds_punted").sum(),
        punt_touchbacks=pl.col("s_punt_tb").sum(),
        punts_blocked=pl.col("s_punt_blocked").sum(),
        punt_returns_allowed=pl.col("punt_returned").sum(),
        punt_return_yards_allowed=pl.col("s_yds_punt_return").filter(pl.col("punt_returned")).sum(),
        punt_return_tds_allowed=(pl.col("punt_returned") & pl.col("return_td")).sum(),
        punt_epa=pl.col("s_EPA").sum(),
    )
    pret = (
        pu.filter(pl.col("punt_returned"))
        .group_by(pl.col("punt_ret_team").alias("pos_team"))
        .agg(
            punt_returns=pl.len(),
            punt_return_yards=pl.col("s_yds_punt_return").sum(),
            punt_return_tds=pl.col("return_td").sum(),
            punt_return_epa=-pl.col("s_EPA").sum(),
        )
    )
    fg = st.filter(pl.col("s_fg_attempt"))
    fgs = fg.group_by(pl.col("fg_kick_team").alias("pos_team")).agg(
        fg_attempts=pl.len(),
        fg_made=pl.col("s_fg_made").sum(),
        fgs_blocked=pl.col("s_fg_blocked").sum(),
        fg_epa=pl.col("s_EPA").sum(),
    )
    blocks = pl.concat(
        [
            pu.filter(pl.col("s_punt_blocked")).select(
                pl.col("punt_ret_team").alias("pos_team"), punt_blocks_by=pl.lit(1), fg_blocks_by=pl.lit(0)
            ),
            fg.filter(pl.col("s_fg_blocked")).select(
                # the team that did not kick: a recovery can flip pos_team / def_pos_team onto the kicking side
                pl.when(pl.col("s_def_pos_team") != pl.col("fg_kick_team"))
                .then(pl.col("s_def_pos_team"))
                .otherwise(pl.col("s_pos_team"))
                .alias("pos_team"),
                punt_blocks_by=pl.lit(0),
                fg_blocks_by=pl.lit(1),
            ),
        ],
        how="diagonal_relaxed",
    )
    blocks_agg = (
        blocks.group_by("pos_team").agg(pl.col("punt_blocks_by").sum(), pl.col("fg_blocks_by").sum())
        if blocks.height
        else None
    )
    out = None
    for f in (kick, kret, punt, pret, fgs, blocks_agg):
        if f is None or f.height == 0:
            continue
        out = f if out is None else out.join(f, on="pos_team", how="full", coalesce=True)
    if out is None:
        return pl.DataFrame()
    return _st_team_rates(out)


_ST_SECTIONS = ("st_kickers", "st_punters", "st_returners", "st_blocks", "st_team")


def _special_teams(plays: pl.DataFrame, league: str) -> dict[str, pl.DataFrame]:
    st = _st_frame(plays, league) if isinstance(plays, pl.DataFrame) else pl.DataFrame()
    if st.height == 0:
        return {k: pl.DataFrame() for k in _ST_SECTIONS}
    return {
        "st_kickers": _st_kicker_rows(st),
        "st_punters": _st_punter_rows(st),
        "st_returners": _st_returner_rows(st),
        "st_blocks": _st_block_rows(st),
        "st_team": _st_team_rows(st),
    }


_POSITION_FROM_HREF = re.compile(r"/positions/(\d+)")


def _id_str(v: Any) -> str:
    # a roster frame that widened ids to float must still key "4432712", not "4432712.0"
    return str(int(v)) if isinstance(v, float) and v.is_integer() else str(v)


def _roster_records(rosters: Any) -> list[tuple[str, dict[str, Any]]]:
    """``(athlete id, record)`` for every roster row that names an athlete.

    Accepts a polars / pandas frame, a list of athlete records or the stored
    ``{"data": [...]}`` envelope. Fields are read row by row, so a roster whose
    other columns mix types can never cost the box.
    """
    if rosters is None:
        return []
    if hasattr(rosters, "to_dicts"):
        rows = rosters.to_dicts()
    elif hasattr(rosters, "to_dict"):
        rows = rosters.to_dict("records")
    elif isinstance(rosters, dict):
        rows = rosters.get("data") or []
    else:
        rows = rosters
    return [
        (_id_str(r["athlete_id"]), r) for r in rows or [] if isinstance(r, dict) and r.get("athlete_id") is not None
    ]


def _roster_positions(rosters: Any) -> dict[str, Any]:
    """athlete id -> position group from a game roster (``position_id``, else the id inside ``position_href``)."""
    out: dict[str, Any] = {}
    for pid, rec in _roster_records(rosters):
        pos = rec.get("position_id")
        if pos is None:
            m = _POSITION_FROM_HREF.search(str(rec.get("position_href") or ""))
            pos = m.group(1) if m else None
        grp = position_group(pos)
        if grp and pid not in out:
            out[pid] = grp
    return out


def _roster_teams(rosters: Any) -> dict[str, str]:
    """athlete id -> the team id (as a string) the game roster lists him under."""
    out: dict[str, str] = {}
    for pid, rec in _roster_records(rosters):
        if rec.get("team_id") is not None:
            out.setdefault(pid, _id_str(rec["team_id"]))
    return out


def _position_map(participants: pl.DataFrame | None, rosters: Any = None) -> dict[str, Any]:
    """athlete id -> position group.

    Every ``{type}_position_id`` column on the participants wins (the position
    ESPN lists for that play); the game roster fills athletes the participants
    never classified -- participants stored before ``*_position_id`` existed
    carry ids only.
    """
    out: dict[str, Any] = {}
    if participants is not None and participants.height:
        for col in participants.columns:
            if not col.endswith("_position_id"):
                continue
            id_col = col.replace("_position_id", "_player_id")
            if id_col not in participants.columns:
                continue
            for pid, pos in participants.select(id_col, col).drop_nulls().iter_rows():
                grp = position_group(pos)
                if grp and str(pid) not in out:
                    out[str(pid)] = grp
    for pid, grp in _roster_positions(rosters).items():
        out.setdefault(pid, grp)
    return out


def _attach_group(df: pl.DataFrame, positions: dict[str, Any]) -> pl.DataFrame:
    if df.height == 0 or "player_id" not in df.columns:
        return df
    return df.with_columns(
        position_group=pl.col("player_id").map_elements(lambda pid: positions.get(pid), return_dtype=pl.Utf8)
    )


def _to_rows(df: pl.DataFrame, section: str) -> list[dict[str, Any]]:
    """Serialize one section sorted by its keys (:data:`_SUM_KEYS`), a total order.

    The sections come out of ``group_by`` and full joins, whose row order changes
    from one process to the next (R828-4); the keys are the grouping keys, so no two
    rows share them and the same game always serializes to the same list.
    """
    if df is None or not df.height:
        return []
    keys = [c for c in _SUM_KEYS[section] if c in df.columns]
    return (df.sort(keys, nulls_last=True, maintain_order=True) if keys else df).to_dicts()


def _usage_by_player(
    df: pl.DataFrame,
    curve: pl.DataFrame | None,
    positions: dict[str, Any],
    league: str,
    official_players: list[dict[str, Any]] | None,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Aggregate eligible opportunities by player and position against the same team totals."""
    long = _player_rows(df, curve, positions).drop("_usage_yard_delta", strict=False)
    if long.height:
        if league == "nfl" and official_players:
            long = reconcile_usage_yards(long, official_players)
        totals = _team_totals(df)
        player = _usage_rates(_usage_agg(long, ["pos_team", "player_key"]), totals)
        names = long.group_by("player_key").agg(
            player_id=pl.col("player_id").drop_nulls().first(),
            player_name=pl.col("player_name").drop_nulls().first(),
        )
        player = player.join(names, on="player_key", how="left").drop("player_key")
        player = _attach_group(player, positions)
        if "position_group" in player.columns:
            grouped_src = long.with_columns(
                position_group=pl.col("player_id").map_elements(lambda pid: positions.get(pid), return_dtype=pl.Utf8)
            ).filter(pl.col("position_group").is_not_null())
            group = (
                _usage_rates(_usage_agg(grouped_src, ["pos_team", "position_group"]), totals)
                if grouped_src.height
                else pl.DataFrame()
            )
        else:
            group = pl.DataFrame()
    else:
        player, group = pl.DataFrame(), pl.DataFrame()
    if league == "nfl" and not _misses_have_air_yards(df):
        # ESPN's own air_yards are on completions only, so a per-target aDOT would really be air yards
        # per reception: leave the three null (aggregate_usage_box then nulls the season) instead
        no_air = [
            pl.lit(None, pl.Float64).alias("air_yards"),
            pl.lit(None, pl.Int64).alias("air_yards_targets"),
            pl.lit(None, pl.Float64).alias("adot"),
        ]
        player, group = (f.with_columns(no_air) if f.height else f for f in (player, group))
    return player, group


def _usage_by_tackler(
    plays: pl.DataFrame, participants: pl.DataFrame | None, positions: dict[str, Any], rosters: Any
) -> tuple[pl.DataFrame, pl.DataFrame]:
    tackles_long = (
        _tackle_rows(participants, plays, positions, _roster_teams(rosters))
        if participants is not None
        else pl.DataFrame()
    )
    if tackles_long.height:
        tackles = _tackle_agg(tackles_long, ["def_pos_team", "player_id"])
        names = tackles_long.group_by("player_id").agg(
            player_name=pl.col("player_name").drop_nulls().first(),
            position_group=pl.col("position_group").drop_nulls().first(),
        )
        tackles = tackles.join(names, on="player_id", how="left")
        grouped = tackles_long.filter(pl.col("position_group").is_not_null())
        group_tackles = _tackle_agg(grouped, ["def_pos_team", "position_group"]) if grouped.height else pl.DataFrame()
    else:
        tackles, group_tackles = pl.DataFrame(), pl.DataFrame()
    return tackles, group_tackles


def create_usage_box(
    plays: pl.DataFrame,
    participants: pl.DataFrame | None = None,
    *,
    league: str = "cfb",
    third_down_curve: pl.DataFrame | None = None,
    rosters: Any = None,
    official_players: list[dict[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Build the eleven usage / situational / special-teams sections for one game.

    Args:
        plays: the processed plays frame (``NFLPlayProcess`` / ``CFBPlayProcess``):
            every play of the game in feed order, special teams included. Points per
            drive read the field goals and the score after each play, so a frame cut
            to scrimmage plays misses points (and warns).
        participants: the wide per-play participants frame (tackles and
            position ids come from it); ``None`` yields empty tackle
            sections, and position groups only where ``rosters`` supplies
            them.
        league: ``"cfb"`` or ``"nfl"`` -- selects the bundled third-down curve.
        official_players: parsed ESPN box rows from the same NFL game. Check
            proposed mixed-foul, aborted snap and lateral yard credits against
            these counts and yards before applying them. Omit for play-only data.
        third_down_curve: override the bundled curve (``distance``, ``rate``).
        rosters: the game roster -- a frame, a list of athlete records or the
            stored ``{"data": [...]}`` envelope, read for ``athlete_id``,
            ``team_id`` and ``position_id`` (else ``position_href``). Fills the
            position group of any athlete the participants carry no
            ``{type}_position_id`` for -- e.g. participants stored before that
            column existed; a participant's own position always wins. Its
            ``team_id`` credits each tackle to the tackler's own team.

    Returns:
        ``{section: [row, ...]}`` for every name in :data:`SECTIONS`; a
        section with nothing to report is an empty list.

    Example:
        Quick start::

            from sportsdataverse.football.usage_box import create_usage_box
            box = create_usage_box(plays, participants, league="cfb")
            sorted(box["player_usage"], key=lambda r: -r["target_share"] or 0)[:5]
    """
    empty: dict[str, list[dict[str, Any]]] = {s: [] for s in SECTIONS}
    if not isinstance(plays, pl.DataFrame) or plays.height == 0:
        return empty
    curve = third_down_curve
    if curve is None:
        try:
            curve = load_third_down_curve(league, plays["season"].min() if "season" in plays.columns else None)
        except (FileNotFoundError, OSError, ValueError):
            curve = None
    df = _standing_scrimmage(plays)
    if df.height == 0 or "pos_team" not in df.columns:
        empty.update({k: _to_rows(v, k) for k, v in _special_teams(plays, league).items()})
        return empty
    positions = _position_map(participants, rosters)

    player, group = _usage_by_player(df, curve, positions, league, official_players)
    tackles, group_tackles = _usage_by_tackler(plays, participants, positions, rosters)

    drv = _drive_frame(df)
    team = _team_rows(df, drv, curve, _nfl_kneel_attempts(plays) if league == "nfl" else None)
    scripting = _drive_eff(drv, ["pos_team", "script"]) if drv.height else pl.DataFrame()
    st = _special_teams(plays, league)

    out = {
        "player_usage": _to_rows(player, "player_usage"),
        "position_group_usage": _to_rows(group, "position_group_usage"),
        "tackles": _to_rows(tackles, "tackles"),
        "position_group_tackles": _to_rows(group_tackles, "position_group_tackles"),
        "team_usage": _to_rows(team, "team_usage"),
        "drive_scripting": _to_rows(scripting, "drive_scripting"),
    }
    out.update({k: _to_rows(v, k) for k, v in st.items()})
    return out


# --------------------------------------------------------------------------
# season aggregation (leaderboards)
# --------------------------------------------------------------------------
_SUM_KEYS = {
    "player_usage": ["pos_team", "player_id", "player_name", "position_group"],
    "position_group_usage": ["pos_team", "position_group"],
    "tackles": ["def_pos_team", "player_id", "player_name", "position_group"],
    "position_group_tackles": ["def_pos_team", "position_group"],
    "team_usage": ["pos_team"],
    "drive_scripting": ["pos_team", "script"],
    "st_kickers": ["pos_team", "player_id", "player_name"],
    "st_punters": ["pos_team", "player_id", "player_name"],
    "st_returners": ["pos_team", "player_id", "player_name"],
    "st_blocks": ["def_pos_team", "player_id", "player_name"],
    "st_team": ["pos_team"],
}
#: identity columns a season row CARRIES but does not key on: a player is his team and
#: id, so a game with no position group (a roster gap) or a renamed player does not
#: split his season; each takes its most frequent non-null value
_PLAYER_LABELS = ("player_name", "position_group")
_RATE_COLS = {
    "fd_td_rate",
    "explosive_rate",
    "success_rate",
    "epa_per_opportunity",
    "epa_per_rush",
    "epa_per_target",
    "adot",
    "third_down_rate",
    "third_down_over_expected",
    "target_share",
    "first_down_share",
    "touch_share",
    "rz_touch_share",
    "rz_target_share",
    "tackle_share",
    "epa_per_play",
    "yards_per_play",
    "points_per_drive",
    "touchdown_rate",
    "scoring_opp_rate",
    "rz_touchdown_rate",
    "rz_points_per_trip",
    "rz_success_rate",
    "rz_epa_per_play",
    "so_touchdown_rate",
    "so_points_per_trip",
    "so_success_rate",
    "so_epa_per_play",
    "kickoff_avg",
    "kickoff_touchback_rate",
    "kickoff_return_avg_allowed",
    "fg_pct",
    "xp_pct",
    "punt_avg",
    "punt_net_avg",
    "punt_inside_20_rate",
    "punt_return_avg_allowed",
    "kick_return_avg",
    "punt_return_avg",
    "punt_net_yards",
}
#: count columns added after the first releases, in groups that arrive together, with the
#: dtype a padded legacy frame's all-null (``pl.Null``) column is cast to before summing. A
#: season row (one season, one key) with any game that lacks a group reports the whole group
#: as null, so its rates are null too: summing only the newer games would understate a total
#: and pair it with the wrong denominator (a share over every game's touches).
_LATE_GROUPS: tuple[tuple[tuple[str, Any], ...], ...] = (
    (("rush_epa", pl.Float64), ("target_epa", pl.Float64)),
    (("air_yards", pl.Float64), ("air_yards_targets", pl.Int64)),
    (("team_rz_touches", pl.Int64), ("team_rz_targets", pl.Int64)),
    (("touches", pl.Int64),),
    (("rz_touches", pl.Int64), ("so_touches", pl.Int64)),
)


def _late_groups(df: pl.DataFrame) -> tuple[pl.DataFrame, list[list[tuple[str, Any]]]]:
    """The :data:`_LATE_GROUPS` columns ``df`` carries, cast to their dtypes.

    Rows built before a late group (the rush / target split, aDOT's halves, the red-zone team
    totals) carry none of it: an output row (one season, one player) with any such game reports
    the group as null, and others keep it. Player rows have always carried touches / rz_touches /
    so_touches (only team_usage gained them), so those groups never fire on a player section.
    """
    late = [g for g in ([(c, dt) for c, dt in group if c in df.columns] for group in _LATE_GROUPS) if g]
    # an all-null column (pl.from_dicts on padded legacy rows) is dtype Null, which is not numeric
    # and would never be summed
    return (df.with_columns(pl.col(c).cast(dt) for g in late for c, dt in g) if late else df), late


def _season_counts(section: str, df: pl.DataFrame) -> tuple[pl.DataFrame, list[str]]:
    """Keep missing split counts null and group ID-less players by name."""
    if "scrimmage_tackle_points" in df.columns and df["scrimmage_tackle_points"].null_count():
        # rows built before scrimmage_tackle_points existed can't split their credits: a season
        # mixing them with newer rows aggregates as the old rows do, sharing on every credit
        df = df.drop("scrimmage_tackle_points")
    df, late = _late_groups(df)
    split_gap = [
        pl.any_horizontal([pl.col(c).is_null() for c, _ in g]).any().alias(f"_gap{i}") for i, g in enumerate(late)
    ]
    ident = [k for k in _SUM_KEYS[section] if k in df.columns]
    if "season" in df.columns:
        ident = ["season", *ident]
    labels = [c for c in _PLAYER_LABELS if c in ident and "player_id" in ident]
    keys = [k for k in ident if k not in labels]
    carried: list[pl.Expr] = []
    if labels:
        # an id-less row is keyed on its name, so two unnamed-id players never merge
        name = pl.col("player_name").cast(pl.Utf8) if "player_name" in df.columns else pl.lit(None, dtype=pl.Utf8)
        df = df.with_columns(_player=pl.coalesce(pl.col("player_id").cast(pl.Utf8), pl.lit("name:") + name))
        keys = [("_player" if k == "player_id" else k) for k in keys]
        carried = [pl.col("player_id").drop_nulls().first()] + [
            pl.col(c).drop_nulls().mode().sort().first().alias(c) for c in labels
        ]
    drop = {
        "game_id",
        "week",
        "nflverse_game_id",
        "season_type",
        *_RATE_COLS,
        "team_tackle_points",
        "team_scrimmage_tackle_points",
        *ident,
    }
    numeric = [c for c in df.columns if c not in keys and c not in drop and df.schema[c].is_numeric()]
    longs = [c for c in numeric if c.endswith("_long")]  # a season long is a max, not a sum
    sums = [c for c in numeric if c not in longs]
    g = df.group_by(keys, maintain_order=True).agg(
        carried
        + [pl.col(c).sum() for c in sums]
        + [pl.col(c).max() for c in longs]
        + split_gap
        + [pl.len().alias("games")]
    )
    for i, grp in enumerate(late):
        gap = pl.col(f"_gap{i}")
        g = g.with_columns(pl.when(gap).then(None).otherwise(pl.col(c)).alias(c) for c, _ in grp).drop(f"_gap{i}")
    if labels:
        g = g.select(*ident, pl.exclude(*ident, "_player"))
        keys = [k for k in ident if k not in labels]
    return g, keys


def _rate(num: str, den: str) -> pl.Expr:
    return pl.when(pl.col(den) > 0).then(pl.col(num) / pl.col(den)).otherwise(None)


def _season_player_rates(have: set[str]) -> list[pl.Expr]:
    exprs = []
    if {"fd_or_td", "opportunities"} <= have:
        exprs += [
            _rate("fd_or_td", "opportunities").alias("fd_td_rate"),
            _rate("explosive_plays", "opportunities").alias("explosive_rate"),
            _rate("successful_plays", "opportunities").alias("success_rate"),
            _rate("epa", "opportunities").alias("epa_per_opportunity"),
            _rate("rz_touchdowns", "rz_touches").alias("rz_touchdown_rate"),
            _rate("so_touchdowns", "so_touches").alias("so_touchdown_rate"),
            _rate("third_down_conversions", "third_down_opportunities").alias("third_down_rate"),
            (pl.col("third_down_conversions") - pl.col("third_down_expected")).alias("third_down_over_expected"),
        ]
        if {"rush_epa", "target_epa"} <= have:
            exprs += [
                _rate("rush_epa", "rushes").alias("epa_per_rush"),
                _rate("target_epa", "targets").alias("epa_per_target"),
            ]
        if {"air_yards", "air_yards_targets"} <= have:
            # aDOT from the season's summed air yards over its targets that carry them, never
            # a mean of game averages
            exprs.append(_rate("air_yards", "air_yards_targets").alias("adot"))
        if {"team_targets", "team_first_downs", "team_touches"} <= have:
            exprs += [
                _rate("targets", "team_targets").alias("target_share"),
                _rate("first_downs", "team_first_downs").alias("first_down_share"),
                _rate("touches", "team_touches").alias("touch_share"),
            ]
        if {"team_rz_touches", "team_rz_targets"} <= have:
            exprs += [
                _rate("rz_touches", "team_rz_touches").alias("rz_touch_share"),
                _rate("rz_targets", "team_rz_targets").alias("rz_target_share"),
            ]
    return exprs


def _season_kicking_rates(g: pl.DataFrame, have: set[str]) -> tuple[pl.DataFrame, list[pl.Expr]]:
    exprs = []
    if "kickoffs" in have or "fg_attempts" in have:
        for num, den, name in (
            ("kickoff_yards", "kickoffs", "kickoff_avg"),
            ("kickoff_touchbacks", "kickoffs", "kickoff_touchback_rate"),
            ("kickoff_return_yards_allowed", "kickoff_returns_allowed", "kickoff_return_avg_allowed"),
            ("fg_made", "fg_attempts", "fg_pct"),
            ("xp_made", "xp_attempts", "xp_pct"),
        ):
            if {num, den} <= have:
                exprs.append(_rate(num, den).alias(name))
    if {"punts", "punt_yards", "punt_return_yards_allowed", "punt_touchbacks"} <= have:
        g = g.with_columns(
            punt_net_yards=pl.col("punt_yards") - pl.col("punt_return_yards_allowed") - 20 * pl.col("punt_touchbacks")
        )
        have = set(g.columns)
        for num, den, name in (
            ("punt_yards", "punts", "punt_avg"),
            ("punt_net_yards", "punts", "punt_net_avg"),
            ("punt_inside_20", "punts", "punt_inside_20_rate"),
            ("punt_return_yards_allowed", "punt_returns_allowed", "punt_return_avg_allowed"),
        ):
            if {num, den} <= have:
                exprs.append(_rate(num, den).alias(name))
    for num, den, name in (
        ("kick_return_yards", "kick_returns", "kick_return_avg"),
        ("punt_return_yards", "punt_returns", "punt_return_avg"),
    ):
        if {num, den} <= have:
            exprs.append(_rate(num, den).alias(name))
    return g, exprs


def _season_team_rates(have: set[str]) -> list[pl.Expr]:
    exprs = []
    if {"plays", "successful_plays", "third_down_opportunities"} <= have and "drives" not in have:
        exprs += [
            _rate("successful_plays", "plays").alias("success_rate"),
            _rate("explosive_plays", "plays").alias("explosive_rate"),
            _rate("epa", "plays").alias("epa_per_play"),
            _rate("third_down_conversions", "third_down_opportunities").alias("third_down_rate"),
            (pl.col("third_down_conversions") - pl.col("third_down_expected")).alias("third_down_over_expected"),
        ]
        for pfx in ("rz", "so"):
            if f"{pfx}_trips" in have:
                exprs += [
                    _rate(f"{pfx}_touchdowns", f"{pfx}_trips").alias(f"{pfx}_touchdown_rate"),
                    _rate(f"{pfx}_points", f"{pfx}_trips").alias(f"{pfx}_points_per_trip"),
                    _rate(f"{pfx}_successes", f"{pfx}_plays").alias(f"{pfx}_success_rate"),
                    _rate(f"{pfx}_epa", f"{pfx}_plays").alias(f"{pfx}_epa_per_play"),
                ]
    return exprs


def aggregate_usage_box(section: str, frames: list[pl.DataFrame]) -> pl.DataFrame:
    """Sum per-game section rows over games and recompute every rate.

    The season leaderboard for a section is its per-game rows (with a
    ``season`` / ``game_id`` stamp) summed on the section's identity keys,
    rates recomputed from the sums so a leaderboard never averages averages:
    a season ``adot`` is the summed ``air_yards`` over the summed
    ``air_yards_targets``, and a season share is the player's count over the
    team totals of the games he played. A count added after the first
    releases (the rush / target EPA split, aDOT's halves, the red-zone team
    totals, ``team_usage``'s touches) is null on a season row whose games
    include one built before it, and so are the rates read from it.

    Args:
        section: one of :data:`SECTIONS`.
        frames: per-game frames of that section (the released
            ``espn_{league}_adv_*`` rows, or ``pl.from_dicts(box[section])``).

    Returns:
        One row per identity key with the summed counts and recomputed rates;
        an empty frame when nothing was passed.

    Raises:
        KeyError: ``section`` is not one of :data:`SECTIONS`.

    Example:
        Season target-share leaderboard::

            from sportsdataverse.football.usage_box import aggregate_usage_box
            lb = aggregate_usage_box("player_usage", season_frames)
            lb.sort("target_share", descending=True).head(10)
    """
    keep = [f for f in frames if f is not None and f.height]
    if not keep:
        return pl.DataFrame()
    df = pl.concat(keep, how="diagonal_relaxed")
    g, keys = _season_counts(section, df)
    have = set(g.columns)
    exprs = _season_player_rates(have)
    if {"tackles", "assists"} <= have:
        g = g.with_columns(tackle_points=pl.col("tackles") + 0.5 * pl.col("assists"))
        team_key = [k for k in keys if k != "player_id" and k != "player_name" and k != "position_group"]
        # rows built before scrimmage_tackle_points existed share on every credit, as they did
        share = "scrimmage_tackle_points" if "scrimmage_tackle_points" in have else "tackle_points"
        team = g.group_by(team_key).agg(
            team_tackle_points=pl.col("tackle_points").sum(), team_share_points=pl.col(share).sum()
        )
        g = g.join(team, on=team_key, how="left")
        if share != "tackle_points":
            g = g.rename({"team_share_points": "team_scrimmage_tackle_points"})
            exprs.append(_rate(share, "team_scrimmage_tackle_points").alias("tackle_share"))
        else:
            g = g.drop("team_share_points")
            exprs.append(_rate("tackle_points", "team_tackle_points").alias("tackle_share"))
    if {"drives", "plays", "points"} <= have:
        exprs += [
            _rate("epa", "plays").alias("epa_per_play"),
            _rate("successes", "plays").alias("success_rate"),
            _rate("yards", "plays").alias("yards_per_play"),
            _rate("points", "drives").alias("points_per_drive"),
            _rate("touchdowns", "drives").alias("touchdown_rate"),
            _rate("scoring_opps", "drives").alias("scoring_opp_rate"),
        ]
    g, kicking = _season_kicking_rates(g, have)
    exprs += kicking
    exprs += _season_team_rates(have)
    return g.with_columns(exprs) if exprs else g
