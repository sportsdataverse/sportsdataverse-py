"""ESPN WBB play-by-play producer -- polars port of ``wehoop:::helper_espn_wbb_pbp``.

Source: ``wehoop/R/espn_wbb_data.R`` lines 2763-3160 (wehoop 3.0.0). Takes one
game's stored ``final.json`` payload (the wehoop-wbb-raw scraper persists the
*processed* summary: plays are flat dicts with dotted/camelCase keys and the
engineered clock/spread/lead-lag features already baked in) and returns the
per-game plays frame published to the ``espn_womens_college_basketball_pbp``
release. NOT the same lineage as ``wbb_pbp.helper_wbb_pbp`` (the interactive
``espn_wbb_pbp`` pipeline) -- this is the release-parity producer.

The R-released parquet is the parity oracle: dtypes and column order mirror it
exactly (R integer == Int32), with ONE deliberate dtype improvement -- the play
``id`` is emitted Int64, not R's precision-losing Float64 (see ``_INT64_COLS``).
The four ``coordinate_*`` columns the creation script appends as season-level
NA fallback when a season ships no coordinates are added here per-game
(identical union outcome, no season-level special case needed).

Documented deviations from R (both on compat paths current payloads skip):
the R away-first ``id_vars`` branch plucks the DARK logo for ``homeTeamLogo``
(``logos[[2]]``, a copy-paste bug) and hard-errors on one-logo teams -- this
port normalizes both teams to ``logos[0]``/``logos[1]`` with null fallbacks;
and the nested-``participants`` compat unnest emits no ``play_id`` companion
column and tolerates 0-3 participants where R assumes exactly 2.

Running score: ``home_score``/``away_score`` are rebuilt from the scoring plays and kept
only when the rebuild reproduces the header final. When the feed is missing scoring plays and
ESPN's per-play score dips on its way to the final, the rebuild is filled up to that score
(``_fill_missing_points``); otherwise ESPN's per-play values are kept. ``score_source``
(``"rebuilt"``/``"patched"``/``"espn"``) says which. The same rule is ported to the hoopR /
wehoop R helpers; their PRs land before any producer republish (see ``_repair_running_score``).
"""

from __future__ import annotations

from typing import Any

import numpy as np
import numpy.typing as npt
import polars as pl

from sportsdataverse._espn_basketball_pbp import club_team_ids, hoopr_coordinates, pickcenter_odds
from sportsdataverse.basketball.espn_order_repairs import (
    ORDER_COLUMNS,
    SOURCE_SCORES_KEPT,
    repair_espn_pbp_order,
    scoring_points,
)
from sportsdataverse.basketball.espn_v3_placement import PLACEMENT_COLUMNS, _place_built_game
from sportsdataverse.dl_utils import underscore
from sportsdataverse.wbb.wbb_team_box import _game_datetime, _to_int

# Released-parquet dtype contract (union of the published seasons' schemas).
# Columns not listed pass through with their inferred dtype.
_INT32_COLS: tuple[str, ...] = (
    "game_play_number",
    "sequence_number",
    "type_id",
    "away_score",
    "home_score",
    "period_number",
    "score_value",
    "team_id",
    "athlete_id_1",
    "athlete_id_2",
    "athlete_id_3",
    "game_id",
    "season",
    "season_type",
    "home_team_id",
    "away_team_id",
    "qtr",
    "clock_minutes",
    "clock_seconds",
    "half",
    "game_half",
    "lead_qtr",
    "lead_half",
    "start_quarter_seconds_remaining",
    "start_half_seconds_remaining",
    "start_game_seconds_remaining",
    "end_quarter_seconds_remaining",
    "end_half_seconds_remaining",
    "end_game_seconds_remaining",
    "period",
    "lag_qtr",
    "lag_half",
    "points_attempted",
)
_FLOAT64_COLS: tuple[str, ...] = (
    "game_spread",
    "home_team_spread",
    "coordinate_x_raw",
    "coordinate_y_raw",
    "coordinate_x",
    "coordinate_y",
)
# DELIBERATE divergence from the R releases: R/jsonlite has no int64, so the
# published `id` is Float64 and LOSES PRECISION above 2^53 -- adjacent play ids
# (~4e17) round to the same double and collide. The stored payload carries the
# id as a true integer, so the Python producer emits Int64 and keeps it exact.
_INT64_COLS: tuple[str, ...] = ("id",)
# Pinned so a game with no betting line (MBB: null home_favorite on every play) stays Boolean, not Null.
_BOOLEAN_COLS: tuple[str, ...] = (
    "scoring_play",
    "shooting_play",
    "home_favorite",
    "game_spread_available",
    "home_timeout_called",
    "away_timeout_called",
)
_LINE_COLS: tuple[str, ...] = ("game_spread", "home_favorite", "home_team_spread")
# Detail only the cdn.nba.com / cdn.wnba.com live adapter (basketball.sources ``source="live"``) carries;
# an ESPN summary has none of these keys, so the plain-ESPN frame never has the columns.
_LIVE_DETAIL_DTYPES: dict[str, pl.DataType] = {
    "foul_drawn_player_id": pl.Int32(),
    "foul_drawn_player_name": pl.String(),
    "official_id": pl.Int32(),
    "shot_distance": pl.Float64(),
    "shot_area": pl.String(),
    "shot_area_detail": pl.String(),
    "possession_team_id": pl.Int32(),
    "points_in_paint": pl.Int8(),
    "from_turnover": pl.Int8(),
    "second_chance": pl.Int8(),
    "fast_break": pl.Int8(),
    "in_penalty": pl.Int8(),
}

# Appended (as all-null Float64) only when a payload ships no coordinates at
# all. Order matters: it is the order the R creation script's season-level
# fallback appends them in (espn_wnba_01_pbp_creation.R:100-106), and these
# land at the end of the frame.
_COORD_COLS: tuple[str, ...] = (
    "coordinate_x",
    "coordinate_y",
    "coordinate_x_raw",
    "coordinate_y_raw",
)

# Builder columns the running-score rebuild reads; a frame missing any keeps ESPN's scores.
_SCORE_INPUTS: tuple[str, ...] = ("scoring_play", "score_value", "team_id", "type_text", "home_score", "away_score")

__all__ = ["helper_wbb_play_by_play", "repair_espn_pbp_order"]


def _clean_name(name: str) -> str:
    """janitor::clean_names parity for the stored dotted/camelCase play keys."""
    return underscore(name.replace(".", "_"))


def _home_team_id(competitors: list[dict[str, Any]]) -> int | None:
    """The home competitor's team id (R: homeAway1-branched pluck chain)."""
    for c in competitors:
        if c.get("homeAway") == "home":
            return _to_int((c.get("team") or {}).get("id"))
    return None


def _id_vars(competitors: list[dict[str, Any]]) -> dict[str, Any]:
    """R id_vars fallback block -- only bound when plays lack homeTeamName.

    The wehoop-wbb-raw payloads always carry the team columns, so this is a
    compat path for pre-processed payload shapes.
    """
    home = next((c for c in competitors if c.get("homeAway") == "home"), {})
    away = next((c for c in competitors if c.get("homeAway") != "home"), {})
    out: dict[str, Any] = {}
    for prefix, c in (("home", home), ("away", away)):
        team = c.get("team") or {}
        logos = team.get("logos") or []
        records = c.get("record") or []
        out[f"{prefix}TeamId"] = _to_int(team.get("id"))
        out[f"{prefix}TeamMascot"] = team.get("name")
        out[f"{prefix}TeamName"] = team.get("location")
        out[f"{prefix}TeamAbbrev"] = team.get("abbreviation")
        out[f"{prefix}TeamLogo"] = (logos[0] or {}).get("href") if logos else None
        out[f"{prefix}TeamLogoDark"] = (logos[1] or {}).get("href") if len(logos) > 1 else None
        out[f"{prefix}TeamFullName"] = team.get("displayName")
        out[f"{prefix}TeamColor"] = team.get("color")
        out[f"{prefix}TeamAlternateColor"] = team.get("alternateColor")
        out[f"{prefix}TeamScore"] = _to_int(c.get("score"))
        out[f"{prefix}TeamWinner"] = c.get("winner")
        out[f"{prefix}TeamRecord"] = (records[0] or {}).get("summary") if records else None
    return out


def helper_wbb_play_by_play(final: dict, *, order_repairs: bool = False) -> pl.DataFrame:
    """Parse one game's stored payload into the released play-by-play frame.

    Faithful polars port of ``wehoop:::helper_espn_wbb_pbp``
    (``wehoop/R/espn_wbb_data.R:2763``). Returns one row per play whose
    column set, order, and dtypes match the R-released
    ``espn_womens_college_basketball_pbp`` parquet for that game's season.

    Args:
        final: One game's stored payload (the ``final.json`` the
            ``wehoop-wbb-raw`` scraper persists) as a dict.
        order_repairs: When True, apply the ESPN event-order repairs R1
            ``andone_ft_after_basket`` and R2 ``putback_rebound_before_basket``
            (:func:`~sportsdataverse.basketball.espn_order_repairs.repair_espn_pbp_order`):
            rows are sorted into the repaired order before the running score is
            rebuilt, and ``order_index``, ``order_repair`` and ``order_source`` are
            appended after ``score_source``. A game whose ESPN scores are kept or patched
            (``score_source`` ``"espn"`` / ``"patched"``) is left in array order, since moving a
            scoring row would make its posted score dip. Default False keeps ESPN's array order
            and the columns as released, until the releases are rebuilt together
            under the republish guard.

    Returns:
        pl.DataFrame: One row per play. Empty (zero-column) frame when the
        payload has 10 or fewer plays (R guard), or is marked
        ``playByPlaySource == "none"`` and is not a finished game whose plays
        reach the final score -- season builders skip empty frames.
        ``home_score`` / ``away_score`` are rebuilt from the scoring plays
        when that reproduces the header's official final, otherwise they are
        ESPN's per-play values; the last column, ``score_source``
        (``"rebuilt"`` / ``"patched"`` / ``"espn"``), says which: ``"patched"`` is a
        game whose feed is missing scoring plays and whose ESPN scores fall somewhere, the same sum
        with the missing points placed where ESPN's scores show them. Select it by name: a
        release built from this frame can carry columns after it.
        With ``order_repairs``, the rows come in the repaired order (``game_play_number``
        still the ESPN array position) and the empty frame carries the three order columns.

    Example:
        Quick start::

            import json
            from sportsdataverse.wbb import helper_wbb_play_by_play
            final = json.load(open("401700473.json", encoding="utf-8"))
            df = helper_wbb_play_by_play(final)
            print(df.shape)

        Pipeline next step (one line)::

            df.filter(pl.col("shooting_play") == True).height

    See Also:
        * `wehoop`_ -- the R producer this ports; retained as the parity oracle.

    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    return _basketball_play_by_play(
        final, int32_cols=_INT32_COLS, float64_cols=_FLOAT64_COLS, order_repairs=order_repairs
    )


def _basketball_play_by_play(
    final: dict,
    *,
    int32_cols: tuple[str, ...],
    float64_cols: tuple[str, ...],
    order_repairs: bool = False,
    v3_league: str | None = None,
) -> pl.DataFrame:
    """League-parameterized core shared by the WBB/WNBA release producers.

    The wehoop WBB and WNBA pbp helpers are semantically identical except for
    the released dtype contract: WNBA's sub-second game clocks keep
    ``clock_seconds`` and the six ``*_seconds_remaining`` columns Float64,
    where WBB releases them Int32 (and WNBA names a third participant athlete
    column, which this core already emits for both). Callers pass their
    league's cast tuples; everything else is shared verbatim. The last step is
    :func:`_score_and_order` (:func:`_repair_running_score`, shared by all four leagues, and ``order_repairs``).
    """
    header = final.get("header") or {}
    competitions = header.get("competitions") or []
    comp = competitions[0] if competitions else {}
    plays_raw = final.get("plays") or []
    if not competitions or len(plays_raw) <= 10:
        return _empty_play_by_play(order_repairs, v3_league is not None)
    competitors = comp.get("competitors") or []

    game_datetime = _game_datetime(comp["date"])
    season = header.get("season") or {}
    home_id = _home_team_id(competitors)

    plays = _play_records(plays_raw, final.get("pickcenter"))

    # First-seen key order across all plays (R: fromJSON record-union order).
    order: dict[str, None] = {}
    for p in plays:
        for k in p:
            order.setdefault(k, None)
    # R: select(-any_of(c("athlete.id", "athlete_id")))
    for drop in ("athlete.id", "athlete_id"):
        order.pop(drop, None)
    df = pl.DataFrame({k: [p.get(k) for p in plays] for k in order}, strict=False)

    # Coordinate transform (R lines 3058-3090), shared with the four pbp processors.
    has_coords = "coordinate.x" in df.columns and "coordinate.y" in df.columns
    df = hoopr_coordinates(club_team_ids(df, final), home_id)

    # R id_vars fallback: bound only when plays lack the team columns.
    if "homeTeamName" not in df.columns:
        df = df.with_columns([pl.lit(v).alias(k) for k, v in _id_vars(competitors).items()])

    # janitor::clean_names + game/season columns (overwrite in place; the two
    # date columns are new and append) + participants -> athlete_id renames.
    df = df.rename({c: _clean_name(c) for c in df.columns})
    df = df.with_columns(
        pl.lit(_to_int(header.get("id"))).alias("game_id"),
        pl.lit(season.get("year")).alias("season"),
        pl.lit(season.get("type")).alias("season_type"),
        pl.lit(game_datetime.date()).alias("game_date"),
        pl.lit(game_datetime).cast(pl.Datetime("us", "America/New_York")).alias("game_date_time"),
    )
    df = df.rename(
        {
            old: new
            for old, new in (
                ("participants_0_athlete_id", "athlete_id_1"),
                ("participants_1_athlete_id", "athlete_id_2"),
                ("participants_2_athlete_id", "athlete_id_3"),
            )
            if old in df.columns
        }
    )

    # Creation-script parity: seasons without coordinates ship the four
    # columns as all-null Float64 (appended after the date columns).
    if not has_coords:
        df = df.with_columns([pl.lit(None, dtype=pl.Float64).alias(c) for c in _COORD_COLS])

    # Released dtype contract (except `id` -- see _INT64_COLS).
    df = df.with_columns(
        [pl.col(c).cast(pl.Int32, strict=False) for c in int32_cols if c in df.columns]
        + [pl.col(c).cast(pl.Int64, strict=False) for c in _INT64_COLS if c in df.columns]
        + [pl.col(c).cast(pl.Float64, strict=False) for c in float64_cols if c in df.columns]
        + [pl.col(c).cast(pl.Boolean, strict=False) for c in _BOOLEAN_COLS if c in df.columns]
        # Flattening an all-null team abbreviation loses its string dtype.
        + [pl.col(c).cast(pl.String) for c in ("home_team_abbrev", "away_team_abbrev") if c in df.columns]
        + [pl.col(c).cast(t, strict=False) for c, t in _LIVE_DETAIL_DTYPES.items() if c in df.columns]
    )
    if comp.get("playByPlaySource") == "none" and not _reaches_final(df, comp):
        return _empty_play_by_play(order_repairs, v3_league is not None)
    return _score_and_order(df, competitors, order_repairs, v3_league)


def _play_records(plays_raw: list[dict[str, Any]], pickcenter: Any) -> list[dict[str, Any]]:
    """ESPN's plays as flat records: the line, dotted participant keys and rounded doubles.

    Args:
        plays_raw: The payload's ``plays``.
        pickcenter: The payload's ``pickcenter`` (see :func:`_with_pickcenter_line`).

    Returns:
        list[dict]: One record per play, in payload order.
    """
    # Compat: old nested participants[] -> dotted keys (R unnest_wider branch).
    plays: list[dict[str, Any]] = []
    for source in _with_pickcenter_line(plays_raw, pickcenter):
        p = source
        parts = source.get("participants")
        if isinstance(parts, list):
            p = {k: v for k, v in source.items() if k != "participants"}
            for i, part in enumerate(parts[:3]):
                p[f"participants.{i}.athlete.id"] = ((part or {}).get("athlete") or {}).get("id")
        # R round-trips game_json through jsonlite::toJSON (default digits = 4)
        # before plucking plays, so every double is rounded to 4 decimal
        # places. Visible on WNBA's fractional clocks, where the stored
        # payload carries float32-widened values (57.900001525878906 -> 57.9);
        # a no-op for WBB's integer clocks and one-decimal coordinates.
        plays.append({k: (round(v, 4) if isinstance(v, float) else v) for k, v in p.items()})
    return plays


def _reaches_final(df: pl.DataFrame, comp: dict[str, Any]) -> bool:
    """Whether a finished game's plays carry its score to the official final.

    Read only for a game ESPN marks ``playByPlaySource == "none"``. The R producers skip every such game, but
    ESPN still sends plays for some: of the 38 such NBA and WNBA games of 2009 to 2026 with a box score and no
    published plays, 26 reach the final and 12 stop early or miss baskets. A game still being played keeps
    the R rule and stays out, since its header and its last play need not agree yet.

    Args:
        df: The builder frame after the released dtype casts.
        comp: ``header.competitions[0]`` of the same payload.

    Returns:
        bool: True when the last row's score, after :func:`_repair_running_score`, is the header's final.
    """
    if not ((comp.get("status") or {}).get("type") or {}).get("completed"):
        return False
    competitors = comp.get("competitors") or []
    final = [
        next((_to_int(c.get("score")) for c in competitors if (c.get("homeAway") == "home") is home), None)
        for home in (True, False)
    ]
    if None in final or not {"home_score", "away_score"}.issubset(df.columns):
        return False
    scored = _repair_running_score(_fill_free_throw_value(_null_unavailable_line(df)), competitors)
    return list(scored.select("home_score", "away_score").row(-1)) == final


def _score_and_order(
    df: pl.DataFrame, competitors: list[dict[str, Any]], order_repairs: bool, v3_league: str | None = None
) -> pl.DataFrame:
    """The builder's last step: the running score, and under ``order_repairs`` the repaired order.

    ``v3_league`` (``"nba"`` / ``"wnba"``, from ``helper_<lg>_play_by_play(..., v3_placement=True)``) places
    the rows inside each tick by the stats.nba.com v3 event order instead
    (:func:`~sportsdataverse.basketball.espn_v3_placement.place_espn_by_v3`, falling back to R1 / R2), after
    the rebuild in array order, re-summing a rebuilt score inside each moved tick; ``order_repairs`` is
    then not read.

    ``order_repairs=True`` sorts the rows into the order
    :func:`~sportsdataverse.basketball.espn_order_repairs.repair_espn_pbp_order` gives (the named in-tick
    repairs R1 and R2) before the running score is rebuilt, so a rebuilt score follows the repaired order,
    and appends its ``order_index``, ``order_repair`` and ``order_source`` columns after ``score_source``.
    Only a game whose score is rebuilt is repaired: a game that keeps ESPN's posted scores, or is patched up
    to them, keeps the array order, since that score rides with its row and moving a basket keyed after its
    free throw ahead of it would make the score dip. Its ``order_source`` is ``"espn_array+scores_kept"`` when
    a repair would have moved a row, else ``"espn_array"``. The rebuild's outcome does not depend on row
    order (its check is the final), so it is read from the array-order pass.
    """
    out = _repair_running_score(_fill_free_throw_value(_null_unavailable_line(df)), competitors)
    if v3_league is not None:
        return _place_built_game(out, v3_league)
    if not order_repairs:
        return out
    if out.height > 0 and out["score_source"][0] == "rebuilt":
        df = repair_espn_pbp_order(df)
    else:
        df = repair_espn_pbp_order(df, games=[])
        if repair_espn_pbp_order(df)["order_repair"].is_not_null().any():
            df = df.with_columns(pl.lit(SOURCE_SCORES_KEPT).alias("order_source"))
    out = _repair_running_score(_fill_free_throw_value(_null_unavailable_line(df)), competitors)
    return out.select(pl.exclude(*ORDER_COLUMNS), *ORDER_COLUMNS)


def _empty_play_by_play(order_repairs: bool, v3_placement: bool = False) -> pl.DataFrame:
    """The builder's empty frame: no columns, or only the order (and, under v3 placement, v3) columns."""
    if v3_placement:
        return pl.DataFrame(schema=PLACEMENT_COLUMNS)
    return pl.DataFrame(schema=ORDER_COLUMNS) if order_repairs else pl.DataFrame()


def _with_pickcenter_line(plays: list[dict[str, Any]], pickcenter: Any) -> list[dict[str, Any]]:
    """The plays, with the game's ``pickcenter`` line on every play whose stored keys say there is none.

    The per-play line keys are baked in when the game is captured, and newer captures bake
    ``gameSpreadAvailable`` False (or no keys at all) even when ``pickcenter`` has a line (#1088).
    Same convention as the ``helper_*_pbp`` producers: ``gameSpread`` is ESPN's home line (negative =
    home favored) and ``homeTeamSpread`` the expected home margin, ``-gameSpread``. A stored available
    line is kept (it is what the releases and the R oracle carry), except that
    :func:`_null_unavailable_line` restores ``gameSpread``'s sign where a capture stored it unsigned
    (ACC-0214). Existing keys keep their place in the column order;
    absent ones append. With no spread in ``pickcenter`` the plays are returned as stored, and
    :func:`_null_unavailable_line` nulls a line they say is unavailable: never a default line.
    """
    if all(p.get("gameSpreadAvailable") is True for p in plays):
        return plays  # every play keeps its stored line: nothing to parse
    odds = pickcenter_odds(pickcenter, None)
    if odds["gameSpreadAvailable"] is not True:
        return plays
    spread = abs(odds["gameSpread"])
    home_favorite = bool(odds["homeFavorite"])
    line = {
        "gameSpread": odds["gameSpread"],  # ESPN's home line, negative = home favored
        "homeFavorite": home_favorite,
        "gameSpreadAvailable": True,
        "homeTeamSpread": spread if home_favorite else -spread,
    }
    return [p if p.get("gameSpreadAvailable") is True else {**p, **line} for p in plays]


def _null_unavailable_line(df: pl.DataFrame) -> pl.DataFrame:
    """Null ``game_spread`` / ``home_favorite`` / ``home_team_spread`` where ``game_spread_available`` is False.

    A game with no betting line has no line columns, never an invented one: stored payloads processed
    before the pickcenter fix carry a 2.5-point home-favored line with ``gameSpreadAvailable`` False.
    ``game_spread`` is ESPN's home line, negative = home favored (owner 2026-12-15, ACC-0214), in every
    season: older payloads baked it signed, newer ones unsigned, so it is rebuilt as
    ``-home_team_spread`` (the expected home margin, positive = home favored, consistent in every
    season), or signed by ``home_favorite`` where the margin is missing. A nonzero margin also writes
    ``home_favorite`` (a pick'em keeps the stored flag).
    """
    if "game_spread" in df.columns:
        gs = pl.col("game_spread")
        branches: list[tuple[pl.Expr, pl.Expr]] = [(gs == 0, pl.lit(0.0))]  # a pick'em is 0.0, not -0.0
        if "home_team_spread" in df.columns:
            hts = pl.col("home_team_spread")
            branches.append((hts == 0, pl.lit(0.0)))
            branches.append((hts.is_not_null(), -hts))
        if "home_favorite" in df.columns:
            fav = pl.col("home_favorite")
            branches += [(fav == True, -gs.abs()), (fav == False, gs.abs())]  # noqa: E712
        if len(branches) > 1:
            (cond, val), *rest = branches
            signed = pl.when(cond).then(val)
            for cond, val in rest:
                signed = signed.when(cond).then(val)
            df = df.with_columns(signed.otherwise(gs).alias("game_spread"))
    if "home_team_spread" in df.columns and "home_favorite" in df.columns:
        hts = pl.col("home_team_spread")
        df = df.with_columns(
            pl.when(hts.is_not_null() & (hts != 0))
            .then(hts > 0)
            .otherwise(pl.col("home_favorite"))
            .alias("home_favorite")
        )
    if "game_spread_available" not in df.columns:
        return df
    no_line = pl.col("game_spread_available").fill_null(False) == False
    return df.with_columns(
        [pl.when(no_line).then(None).otherwise(pl.col(c)).alias(c) for c in _LINE_COLS if c in df.columns]
    )


def _fill_free_throw_value(df: pl.DataFrame) -> pl.DataFrame:
    """``score_value`` 1 on a made free throw ESPN shipped with ``scoreValue`` 0.

    NBA and WNBA 2013-2019 feeds, part of WNBA 2012 and part of NBA 2020 do that on every such row, so summing
    ``score_value`` over scoring plays missed every free throw. Same rule as :func:`scoring_points`.
    """
    if not {"scoring_play", "score_value", "type_text"}.issubset(df.columns):
        return df
    unset = (
        (pl.col("scoring_play") == True)  # noqa: E712
        & (pl.col("score_value").fill_null(0) == 0)
        & pl.col("type_text").str.contains(r"(?i)free[ _]?throw")
    )
    value = pl.when(unset).then(1).otherwise(pl.col("score_value"))
    return df.with_columns(value.cast(df.schema["score_value"]).alias("score_value"))


def _fill_missing_points(
    posted: npt.NDArray[np.int32], summed: npt.NDArray[np.int32], final: int
) -> npt.NDArray[np.int64]:
    """One side's running score when the feed is missing some of its scoring plays.

    ``summed`` ends ``final - summed[-1]`` points short, so the true score is ``summed`` plus the points missed
    so far: a count that starts at 0 or more, never falls and ends at that shortfall. ESPN's ``posted`` score
    says when the points went missing (``posted - summed``), with rows that lag or run backwards. The count
    returned is the one with the smallest total absolute difference from that, so a few bad rows cannot move
    it; on a tie the later, larger count wins.

    Args:
        posted: ESPN's per-play score for the side, in array order.
        summed: The running sum of the side's scoring plays, same rows.
        final: The side's official final, at least ``summed[-1]``.

    Returns:
        np.ndarray: Int64 score per row, never falling and ending at ``final``.
    """
    levels = np.arange(final - int(summed[-1]) + 1)
    gap = posted.astype(np.int64) - summed
    best: npt.NDArray[np.int64] = np.zeros(len(levels), dtype=np.int64)
    cost: npt.NDArray[np.int64] = np.empty((len(gap), len(levels)), dtype=np.int64)
    for row, value in enumerate(gap):
        best = np.minimum.accumulate(best) + np.abs(levels - value)
        cost[row] = best
    missed: npt.NDArray[np.int64] = np.empty(len(gap), dtype=np.int64)
    level = len(levels) - 1
    missed[-1] = level
    for row in range(len(gap) - 2, -1, -1):
        level -= int(np.argmin(cost[row, level::-1]))
        missed[row] = level
    return summed + missed


def _repair_running_score(df: pl.DataFrame, competitors: list[dict[str, Any]]) -> pl.DataFrame:
    """Rebuild the running score from the scoring plays when that reproduces the official final.

    ESPN writes each play's ``homeScore``/``awayScore`` from the live scoreboard at the moment
    the row is keyed. A play keyed late (a technical free throw entered after play resumed)
    gets the right score on its own row, but rows already written are never re-based, so the
    feed runs backwards and can end short of the final (NBA 401766458: 119-95 against 120-95).
    College neutral-site feeds can carry the away team's score in ``homeScore`` for a whole game.

    The rebuild sums each scoring play's points in the frame's row order: ESPN's array order (never
    re-sorted by ``sequence_number``, which is not chronological), or under ``order_repairs`` the
    repaired order :func:`_score_and_order` sorts into first, crediting the header's home or away team by
    ``team_id``. A made free throw shipped with ``scoreValue`` 0 (NBA/WNBA 2013-2019) counts 1.
    The rebuilt pair replaces ESPN's on every row when its last row equals the header final
    (``score_source`` ``"rebuilt"``).

    When the rebuild ends short of the final the feed is missing scoring plays. If ESPN's own score then
    dips somewhere but still ends on the final, :func:`_fill_missing_points` adds the missing points to the
    rebuild where ESPN's score says they came (``"patched"``: never dips, ends on the final). Taking ESPN's
    running maximum instead leaves more rows wrong than ESPN's own score does, because a score posted too
    high then stays. Checked on such games against the leagues' own play-by-play (share of rows off by any
    amount, three seconds of slack; "right" is games with no such row): NBA 2013 (394 games) 0.57% against
    0.69% for ESPN's score, 92% right against 65%; NBA 2016 (589) 0.38% / 0.88%, 95% / 68%; WNBA 2013 (38)
    0.53% / 1.76%, 92% / 63%. Against stats.ncaa.org in 2022, 58 of 391 college games improve, one gets
    worse and the rest do not change.

    Every other game keeps ESPN's value on every row (``"espn"``): no final, a rebuild over the final, a
    score that never dips, or one that misses the final too.

    Args:
        df: The builder frame after the released dtype casts.
        competitors: ``header.competitions[0].competitors`` of the same payload.

    Returns:
        pl.DataFrame: ``df`` with ``home_score`` / ``away_score`` (Int32) rebuilt or untouched,
        plus ``score_source`` (String, last column: ``"rebuilt"``, ``"patched"`` or ``"espn"``).
    """
    home = next((c for c in competitors if c.get("homeAway") == "home"), {})
    away = next((c for c in competitors if c.get("homeAway") != "home"), {})
    home_id = _to_int((home.get("team") or {}).get("id"))
    away_id = _to_int((away.get("team") or {}).get("id"))
    home_final, away_final = _to_int(home.get("score")), _to_int(away.get("score"))
    espn = df.with_columns(pl.lit("espn").alias("score_source"))
    if home_id is None or away_id is None or home_final is None or away_final is None:
        return espn
    if not set(_SCORE_INPUTS).issubset(df.columns):
        return espn
    final = (home_final, away_final)
    points = scoring_points()
    rebuilt = df.select(
        pl.when(pl.col("team_id") == home_id).then(points).otherwise(0).cum_sum().cast(pl.Int32).alias("home_score"),
        pl.when(pl.col("team_id") == away_id).then(points).otherwise(0).cum_sum().cast(pl.Int32).alias("away_score"),
    )
    ends = rebuilt.row(rebuilt.height - 1)
    if ends == final:
        return df.with_columns([*rebuilt.get_columns(), pl.lit("rebuilt").alias("score_source")])
    posted = df.select("home_score", "away_score")
    if (
        any(total > official for total, official in zip(ends, final, strict=True))
        or posted.row(posted.height - 1) != final
        or sum(posted.null_count().row(0)) > 0
        or not any((col.diff() < 0).any() for col in posted)
    ):
        return espn
    patched = [
        pl.Series(col, _fill_missing_points(posted[col].to_numpy(), rebuilt[col].to_numpy(), official), pl.Int32)
        for col, official in zip(posted.columns, final, strict=True)
    ]
    return df.with_columns([*patched, pl.lit("patched").alias("score_source")])
