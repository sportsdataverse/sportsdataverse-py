"""Spring-football EP/WP port: ESPN summary -> nflverse-shape pbp -> NFL scorers.

``build_spring_football_pbp`` unrolls an ``espn_{ufl,xfl}_summary(return_parsed=False)``
payload's ``drives.previous[].plays[]`` (via the shared
``sportsdataverse._common_espn_parsers.parse_summary_drive_plays``) into the
minimal ``NFLVERSE_FRAME_CONTRACT`` column set. ``enrich_spring_football_pbp``
then scores that frame with ``sportsdataverse.nfl.ep_wp.enrich_nfl_pbp`` --
the already-shipped, parity-validated NFL EP/WP/CP/xYAC pipeline -- unchanged.
Neither function re-implements any model or derivation logic (see
``spring_football_constants`` for the documented rule-delta downscope).

**Capture finding (Task 0.1 / 1.2):** ESPN publishes no play-by-play for UFL
games as of this port -- verified empty (``drives.previous`` absent/empty
AND the Core v2 ``.../events/{id}/competitions/{id}/plays`` endpoint returns
zero items) across every completed 2024 + 2025 UFL game probed. XFL DOES
carry full drives/plays. ``build_spring_football_pbp(..., league="ufl")``
therefore correctly returns a zero-row contract frame on today's data --
this is real data, not a bug -- and will pick up real rows automatically
once/if ESPN backfills UFL play-by-play. See
``tests/fixtures/league_ports/FEASIBILITY.md``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._common_espn_parsers import parse_summary_drive_plays
from sportsdataverse.football.spring_football_constants import get_sf_constants
from sportsdataverse.nfl.ep_wp import enrich_nfl_pbp
from sportsdataverse.nfl.model_vars import NFLVERSE_FRAME_CONTRACT

if TYPE_CHECKING:
    import pandas as pd

#: dtype for every ``NFLVERSE_FRAME_CONTRACT`` column produced by this module.
_SF_CONTRACT_SCHEMA: dict[str, pl.PolarsDataType] = {
    "game_id": pl.Utf8,
    "play_id": pl.Utf8,
    "season": pl.Int64,
    "game_half": pl.Utf8,
    "posteam": pl.Utf8,
    "defteam": pl.Utf8,
    "home_team": pl.Utf8,
    "half_seconds_remaining": pl.Float64,
    "yardline_100": pl.Int64,
    "ydstogo": pl.Int64,
    "down": pl.Int64,
    "posteam_timeouts_remaining": pl.Int64,
    "defteam_timeouts_remaining": pl.Int64,
    "home": pl.Int8,
    "retractable": pl.Int8,
    "dome": pl.Int8,
    "outdoors": pl.Int8,
    "score_differential": pl.Int64,
    "game_seconds_remaining": pl.Float64,
    "spread_line": pl.Float64,
    "receive_2h_ko": pl.Int8,
    "posteam_score": pl.Int64,
    "defteam_score": pl.Int64,
    "roof": pl.Utf8,
}

assert set(_SF_CONTRACT_SCHEMA) == set(NFLVERSE_FRAME_CONTRACT)

#: Columns :func:`build_spring_football_pbp` adds for overtime attempts and realized scores.
_RESULT_COLUMNS: tuple[str, ...] = ("overtime_attempt", "td_team", "field_goal_result", "sp")


def _check_scorable(league: str) -> None:
    """Validate ``league`` and refuse the ones no EP/WP pipeline ships for (CFL)."""
    get_sf_constants(league)  # validates league; raises ValueError on unknown
    if league == "cfl":
        raise ValueError(
            "league='cfl' is not supported: no CFL EP/WP pipeline ships. The CFL plays 3 downs on a "
            "110-yard field, and the NFL boosters these functions score with only cover yardline_100 1-99; "
            "get_sf_constants('cfl') is descriptive metadata only."
        )


def _empty_sf_frame() -> pl.DataFrame:
    return pl.DataFrame(schema=_SF_CONTRACT_SCHEMA)


def _overtime_roles(play: dict, off_id: str | None, def_id: str | None) -> tuple[str | None, str | None]:
    """``(attempting team, other team)`` of an overtime attempt.

    Overtime is a shootout of attempts from the 5, and ESPN does not label them like plays: some carry
    no offense/defense role, and one the offense scored is typed "Defensive 2pt Conversion" with the
    roles swapped. ``end.team`` names the attempting team on every overtime row of the three 2023 XFL
    overtime games. Without it, ESPN's roles stand.
    """
    end_team = ((play.get("end") or {}).get("team") or {}).get("id")
    if end_team is None:
        return off_id, def_id
    ids = [str(tp["id"]) for tp in play.get("teamParticipants") or [] if isinstance(tp, dict) and tp.get("id")]
    return str(end_team), next((i for i in ids if i != str(end_team)), def_id)


def _play_team_roles(payload: dict) -> dict[str, tuple[str | None, str | None]]:
    """``{play_id: (offense_team_id, defense_team_id)}`` from the raw
    ``drives.previous[].plays[].teamParticipants``.

    ``parse_summary_drive_plays`` stringifies list-valued cells (including
    ``teamParticipants``) so its output frame can't carry this; walked here
    directly off the raw JSON instead.
    """
    out: dict[str, tuple[str | None, str | None]] = {}
    drives = ((payload or {}).get("drives") or {}).get("previous") or []
    for drive in drives:
        if not isinstance(drive, dict):
            continue
        for play in drive.get("plays") or []:
            if not isinstance(play, dict):
                continue
            pid = play.get("id")
            off_id: str | None = None
            def_id: str | None = None
            for tp in play.get("teamParticipants") or []:
                if not isinstance(tp, dict):
                    continue
                tid = tp.get("id")
                if tp.get("type") == "offense":
                    off_id = str(tid) if tid is not None else None
                elif tp.get("type") == "defense":
                    def_id = str(tid) if tid is not None else None
            if ((play.get("period") or {}).get("number") or 0) > 4:
                off_id, def_id = _overtime_roles(play, off_id, def_id)
            out[str(pid)] = (off_id, def_id)
    return out


def _half2_receiver(payload: dict, home_id: str | None, away_id: str | None) -> str | None:
    """Team id receiving the 2nd-half opening kickoff (the OTHER team from
    whoever received the game-opening kickoff), or ``None`` if undetermined.
    """
    drives = ((payload or {}).get("drives") or {}).get("previous") or []
    for drive in drives:
        if not isinstance(drive, dict):
            continue
        for play in drive.get("plays") or []:
            if not isinstance(play, dict):
                continue
            if play.get("type", {}).get("text") != "Kickoff":
                continue
            if play.get("period", {}).get("number") != 1:
                continue
            off = next(
                (
                    tp.get("id")
                    for tp in play.get("teamParticipants") or []
                    if isinstance(tp, dict) and tp.get("type") == "offense"
                ),
                None,
            )
            off = str(off) if off is not None else None
            if off == home_id:
                return away_id
            if off == away_id:
                return home_id
            return None
    return None


def _overtime_columns(type_text: pl.Expr, text: pl.Expr, period: pl.Expr, spot: int) -> list[pl.Expr]:
    """``overtime_attempt``, and the spot and play type ESPN leaves off an overtime attempt.

    An attempt is every overtime row but a penalty, a timeout and the end-of-game marker. ESPN puts
    some attempts at the 0; the rule puts them all at ``spot``.
    """
    attempt = (period > 4) & (type_text.is_in(["Penalty", "Official Timeout", "End of Game"]) == False)  # noqa: E712
    attempt = attempt.fill_null(period > 4)  # an attempt ESPN gives no type
    kind = pl.when(text.str.contains(r"(?i)\bpass\b")).then(pl.lit("pass"))
    kind = kind.when(text.str.contains(r"(?i)\b(?:run|rush)\b")).then(pl.lit("run"))
    return [
        attempt.cast(pl.Int8).alias("overtime_attempt"),
        pl.when(attempt).then(pl.lit(spot, dtype=pl.Int64)).otherwise(pl.col("yardline_100")).alias("yardline_100"),
        pl.when(attempt).then(kind.otherwise(None)).otherwise(pl.col("play_type")).alias("play_type"),
    ]


def _score_columns(type_text: pl.Expr, text: pl.Expr) -> list[pl.Expr]:
    """The nflverse result columns the EPA scoring overlays read: ``td_team``, ``field_goal_result``, ``sp``.

    A touchdown is typed as one, or typed as the pass it was with "TOUCHDOWN" in its text. It must also
    put six points up: ESPN types a run stopped at the 1 a "Rushing Touchdown" (event 401517749).
    """
    home_points = pl.col("_home_score_after") - pl.col("_home_score_before")
    away_points = pl.col("_away_score_after") - pl.col("_away_score_before")
    named = type_text.str.contains("Touchdown").fill_null(False) | text.str.contains("TOUCHDOWN").fill_null(False)
    away_team = pl.when(pl.col("posteam") == pl.col("home_team")).then(pl.col("defteam")).otherwise(pl.col("posteam"))
    return [
        pl.when(named & (home_points >= 6))
        .then(pl.col("home_team"))
        .when(named & (away_points >= 6))
        .then(away_team)
        .otherwise(None)
        .alias("td_team"),
        type_text.replace_strict(
            {"Field Goal Good": "made", "Field Goal Missed": "missed"}, default=None, return_dtype=pl.Utf8
        ).alias("field_goal_result"),
        # points on a plain kickoff are the try's, posted late
        ((pl.max_horizontal(home_points, away_points) > 0) & type_text.ne_missing("Kickoff")).cast(pl.Int8).alias("sp"),
    ]


def _spring_play_type(type_text: pl.Expr) -> pl.Expr:
    # nflverse `play_type` vocabulary, mapped from ESPN's `type.text` label.
    # Unmapped labels (markers like "Official Timeout" / "End of Game") stay
    # null, matching nflverse's own convention for non-play rows.
    return (
        pl.when(type_text.is_in(["Rush", "Rushing Touchdown"]))
        .then(pl.lit("run"))
        .when(type_text.is_in(["Pass Reception", "Pass Incompletion", "Passing Touchdown", "Interception", "Sack"]))
        .then(pl.lit("pass"))
        .when(type_text.is_in(["Punt", "Punt Return"]))
        .then(pl.lit("punt"))
        .when(type_text.is_in(["Field Goal Good", "Field Goal Missed"]))
        .then(pl.lit("field_goal"))
        .when(type_text.is_in(["Kickoff", "Kickoff Return Touchdown"]))
        .then(pl.lit("kickoff"))
        .when(type_text == "Penalty")
        .then(pl.lit("no_play"))
        .otherwise(None)
    )


def _normalize_spring_plays(raw: pl.DataFrame, summary: dict) -> pl.DataFrame:
    roles = _play_team_roles(summary)

    ids = raw["id"].cast(pl.Utf8).to_list()
    off_ids = [roles.get(i, (None, None))[0] for i in ids]
    def_ids = [roles.get(i, (None, None))[1] for i in ids]

    df = raw.with_columns(
        pl.Series("posteam", off_ids, dtype=pl.Utf8),
        pl.Series("defteam", def_ids, dtype=pl.Utf8),
    )

    def _col_or(name: str, dtype: pl.PolarsDataType) -> pl.Expr:
        return pl.col(name) if name in df.columns else pl.lit(None, dtype=dtype)

    # ESPN files some overtime attempts under the game's first drive, which put them before the opening
    # kickoff with the final score on the board. Overtime goes last, in sequence order.
    # The "End of Half" note a few games carry is not a play; left in, it hides the half's last play.
    is_ot = (_col_or("period_number", pl.Int64).cast(pl.Int64, strict=False) > 4).fill_null(False)
    return (
        df.filter(_col_or("type_text", pl.Utf8).cast(pl.Utf8).ne_missing("End of Half"))
        .with_columns(
            _ot=is_ot,
            _drive=pl.when(is_ot).then(None).otherwise(pl.col("drive_sequence")),
            _seq=_col_or("sequence_number", pl.Int64).cast(pl.Int64, strict=False),
        )
        .sort("_ot", "_drive", "_seq", maintain_order=True)
    )


def _spring_features(df: pl.DataFrame, game_id: str, season: int | None, home_id: str | None) -> pl.DataFrame:
    def _col_or(name: str, dtype: pl.PolarsDataType) -> pl.Expr:
        return pl.col(name) if name in df.columns else pl.lit(None, dtype=dtype)

    # ESPN marks kickoffs / non-play markers with start.down == 0 -- map to
    # null so `_apply_feature_substitution` / `_is_real_play_expr` in
    # `enrich_nfl_pbp` (both keyed on `down.is_null()`) fire correctly.
    down_raw = _col_or("start_down", pl.Int64).cast(pl.Int64, strict=False)
    period = _col_or("period_number", pl.Int64).cast(pl.Int64, strict=False).fill_null(1)
    clock_parts = _col_or("clock_display_value", pl.Utf8).cast(pl.Utf8).str.split(":")
    clock_secs = clock_parts.list.get(0).cast(pl.Int64, strict=False).fill_null(0) * 60 + clock_parts.list.get(1).cast(
        pl.Int64, strict=False
    ).fill_null(0)
    quarters_left = (pl.lit(4) - period).clip(0, 3)
    home_score_after = _col_or("home_score", pl.Int64).cast(pl.Int64, strict=False).fill_null(0)
    away_score_after = _col_or("away_score", pl.Int64).cast(pl.Int64, strict=False).fill_null(0)
    type_text = _col_or("type_text", pl.Utf8).cast(pl.Utf8)
    return df.with_columns(
        pl.lit(game_id, dtype=pl.Utf8).alias("game_id"),
        pl.col("id").cast(pl.Utf8).alias("play_id"),
        pl.lit(season, dtype=pl.Int64).alias("season"),
        pl.lit(home_id, dtype=pl.Utf8).alias("home_team"),
        pl.when(down_raw == 0).then(None).otherwise(down_raw).alias("down"),
        _spring_play_type(type_text).alias("play_type"),
        period.alias("qtr"),
        _col_or("start_distance", pl.Int64).cast(pl.Int64, strict=False).alias("ydstogo"),
        _col_or("start_yards_to_endzone", pl.Int64).cast(pl.Int64, strict=False).alias("yardline_100"),
        # Overtime has no clock (ESPN sends 0:00 on every overtime row), so nothing remains.
        pl.when(period <= 4)
        .then(clock_secs + quarters_left * 900)
        .otherwise(0)
        .cast(pl.Float64)
        .alias("game_seconds_remaining"),
        pl.when(period <= 4)
        .then(clock_secs + pl.when(period.is_in([1, 3])).then(900).otherwise(0))
        .otherwise(0)
        .cast(pl.Float64)
        .alias("half_seconds_remaining"),
        pl.when(period <= 2)
        .then(pl.lit("Half1"))
        .when(period <= 4)
        .then(pl.lit("Half2"))
        .otherwise(pl.lit("OT"))
        .alias("game_half"),
        pl.lit(3, dtype=pl.Int64).alias("posteam_timeouts_remaining"),
        pl.lit(3, dtype=pl.Int64).alias("defteam_timeouts_remaining"),
        pl.lit(None, dtype=pl.Float64).alias("spread_line"),
        pl.lit(None, dtype=pl.Utf8).alias("roof"),
        pl.lit(1, dtype=pl.Int8).alias("retractable"),
        pl.lit(0, dtype=pl.Int8).alias("dome"),
        pl.lit(0, dtype=pl.Int8).alias("outdoors"),
        # ESPN's spring-football drive/play object carries no air-yards
        # annotation -- `calculate_completion_probability` requires the
        # column to exist (non-optional) but every row being null degrades
        # gracefully to a null `cp`/`cpoe` for every play (documented
        # downscope; see module docstring).
        pl.lit(None, dtype=pl.Float64).alias("air_yards"),
        (type_text == "Kickoff").fill_null(False).cast(pl.Int8).alias("kickoff_attempt"),
        home_score_after.alias("_home_score_after"),
        away_score_after.alias("_away_score_after"),
        home_score_after.shift(1).fill_null(0).alias("_home_score_before"),
        away_score_after.shift(1).fill_null(0).alias("_away_score_before"),
    )


def _spring_score_state(df: pl.DataFrame, half2_receiver: str | None, league: str, season: int | None) -> pl.DataFrame:
    def _col_or(name: str, dtype: pl.PolarsDataType) -> pl.Expr:
        return pl.col(name) if name in df.columns else pl.lit(None, dtype=dtype)

    type_text = _col_or("type_text", pl.Utf8).cast(pl.Utf8)
    text = _col_or("text", pl.Utf8).cast(pl.Utf8)
    df = df.with_columns(
        pl.when(pl.col("posteam") == pl.col("home_team"))
        .then(pl.col("_home_score_before"))
        .otherwise(pl.col("_away_score_before"))
        .cast(pl.Int64)
        .alias("posteam_score"),
        pl.when(pl.col("posteam") == pl.col("home_team"))
        .then(pl.col("_away_score_before"))
        .otherwise(pl.col("_home_score_before"))
        .cast(pl.Int64)
        .alias("defteam_score"),
        (pl.col("posteam") == pl.col("home_team")).fill_null(False).cast(pl.Int8).alias("home"),
        # Mirrors nfl/ep_wp._add_wp_aux's nflfastR convention exactly: 1 only
        # when the play is in the FIRST half AND the posteam is the team that
        # receives the 2nd-half kickoff. The `qtr <= 2` clamp is load-bearing
        # -- the WP models were trained with receive_2h_ko == 0 for every
        # 2nd-half play, and _add_wp_aux never overrides an existing column.
        ((pl.col("qtr") <= 2) & (pl.col("posteam") == pl.lit(half2_receiver, dtype=pl.Utf8)))
        .fill_null(False)
        .cast(pl.Int8)
        .alias("receive_2h_ko"),
    )
    period = pl.col("qtr")
    spot = get_sf_constants(league, season=season).overtime_spot
    return df.with_columns(
        (pl.col("posteam_score") - pl.col("defteam_score")).alias("score_differential"),
        *_overtime_columns(type_text, text, period, spot),
        *_score_columns(type_text, text),
    )


def build_spring_football_pbp(summary: dict, *, league: str) -> pl.DataFrame:
    """Unroll an ESPN spring-football summary into an nflverse-shape pbp frame.

    Reuses ``parse_summary_drive_plays`` for the drive/play unroll, then maps
    ESPN's Site v2 field names (``start.down``, ``clock.displayValue``, ...)
    onto the ``NFLVERSE_FRAME_CONTRACT`` minimum ``sportsdataverse.nfl.ep_wp``
    needs. Overtime is a shootout, not a period (``overtime_rounds`` attempts a
    team from ``overtime_spot``): its rows come after the regulation ones
    wherever ESPN filed them, ``posteam`` is the attempting team, the clock is
    0 as in ESPN's feed, and ``overtime_attempt`` is 1 on each attempt. ESPN's
    list of attempts can be incomplete (it has one of event 401517784's).

    Timeouts remaining are not tracked by ESPN's spring-football summary and
    default to 3/3 (full) for every play; ``roof`` defaults to null (the
    contract's documented "unknown -> retractable" default).

    Args:
        summary: Raw dict from ``espn_{league}_summary(return_parsed=False)``.
        league: ``"ufl"`` or ``"xfl"`` -- validated against
            :func:`~sportsdataverse.football.spring_football_constants.get_sf_constants`.
            ``"cfl"`` is refused: no CFL pipeline ships.

    Returns:
        One row per play (and per timeout or end-of-game note) with every ``NFLVERSE_FRAME_CONTRACT`` column
        (ids ``Utf8``), plus ``qtr``, ``play_type``, ``kickoff_attempt``,
        ``air_yards`` (all null), ``overtime_attempt`` and the scoring results
        ``td_team``, ``field_goal_result`` and ``sp``. Zero rows, with the
        contract columns alone, when the payload carries no drives -- true
        today for every captured UFL game (see module docstring).

    Raises:
        ValueError: ``league`` is unknown, or is ``"cfl"`` (no CFL pipeline ships).

    Example:
        Quick start::

            from sportsdataverse.football.xfl import espn_xfl_summary
            from sportsdataverse.football.spring_football_ep_wp import build_spring_football_pbp

            summary = espn_xfl_summary(game_id, return_parsed=False)
            pbp = build_spring_football_pbp(summary, league="xfl")
            print(pbp.select("down", "ydstogo", "yardline_100").head())
    """
    _check_scorable(league)

    raw = parse_summary_drive_plays(summary)
    if raw.height == 0:
        return _empty_sf_frame()

    comp = ((summary.get("header") or {}).get("competitions") or [{}])[0]
    game_id = str(comp.get("id") or "")
    season = ((summary.get("header") or {}).get("season") or {}).get("year")

    home_id: str | None = None
    away_id: str | None = None
    for c in comp.get("competitors") or []:
        if c.get("homeAway") == "home":
            home_id = str(c.get("id")) if c.get("id") is not None else None
        elif c.get("homeAway") == "away":
            away_id = str(c.get("id")) if c.get("id") is not None else None

    half2_receiver = _half2_receiver(summary, home_id, away_id)
    df = _normalize_spring_plays(raw, summary)
    df = _spring_features(df, game_id, season, home_id)
    df = _spring_score_state(df, half2_receiver, league, season)

    # `air_yards` / `kickoff_attempt` / `play_type` / `qtr` and the results aren't part of
    # NFLVERSE_FRAME_CONTRACT (the contract is the documented *minimum*) but
    # `enrich_nfl_pbp`'s CP / xpass steps unconditionally require the first four
    # and its EPA overlays the last three -- kept alongside the contract columns.
    extra_cols = ["air_yards", "kickoff_attempt", "play_type", "qtr", *_RESULT_COLUMNS]
    return df.select(sorted(NFLVERSE_FRAME_CONTRACT) + extra_cols)


def enrich_spring_football_pbp(
    pbp: pl.DataFrame,
    *,
    league: str,
    return_as_pandas: bool = False,
) -> pl.DataFrame | "pd.DataFrame":
    """Score a spring-football pbp frame with the NFL EP/WP/CP/xYAC pipeline.

    Calls ``sportsdataverse.nfl.ep_wp.enrich_nfl_pbp`` -- this is the "by
    reference, do not re-implement" port: the same parity-validated NFL
    scorers, run on genuine league-native down/distance/yardline/clock/score
    state built by :func:`build_spring_football_pbp`, with the league-season
    rule constants of
    :func:`~sportsdataverse.football.spring_football_constants.get_sf_constants`
    threaded in: the kickoff-touchback spot (``touchback_yardline``) and the
    EP point vector (``ep_point_values``).  ``ep``, ``epa``, ``wp``, ``wpa`` and
    ``vegas_wp`` are null in overtime: it is a shootout of attempts from the 5,
    which no NFL model describes.  The play before it earns ``0 - ep`` unless it scored.

    Args:
        pbp: Output of :func:`build_spring_football_pbp`.
        league: ``"ufl"``, ``"xfl"``, or ``"nfl_parity"`` (``"cfl"`` is
            refused: no CFL pipeline ships) -- validated via
            :func:`~sportsdataverse.football.spring_football_constants.get_sf_constants`.
            The constants of the frame's season (first row's ``season``) are
            threaded into scoring; ``"nfl_parity"`` takes the plain NFL path.
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        ``pbp`` with the ``enrich_nfl_pbp`` output columns added. Unchanged
        (zero-row) passthrough when ``pbp`` is empty.

        **Not every output column is populated for spring football**, and the
        ones that are not are structurally empty rather than occasionally
        missing -- measured on the committed ``xfl_summary.json`` fixture
        (159 plays):

        * Populated: ``ep`` (158/159), ``epa`` (157), ``wp`` (158),
          ``wpa`` (157), ``vegas_wp`` (158).
        * **Always null**: ``cp``, ``cpoe``, every ``xyac_*`` column, and the
          fourth-down surface (``first_down_prob``, ``go_boost``,
          ``fourth_down_recommendation``).

        The cause is upstream of the scorers: :func:`build_spring_football_pbp`
        emits ``air_yards`` and ``spread_line`` as all-null, because these
        leagues publish no air-yards charting and carry no betting market. CP
        and xYAC are air-yards models and the fourth-down surface needs
        ``total_line``, so none of them has an input to score. They are not
        broken here and cannot be fixed here -- they would start working the
        day the builder gains real air yards, which is what
        ``test_spring_enrichment_output_contract`` is there to notice.
        The skipped steps emit a ``RuntimeWarning`` per call; that noise is
        kept on purpose, because suppressing it via ``add_fourth_down=False``
        would drop 15 columns and break the nfl_parity column-set equality.

    Raises:
        ValueError: ``league`` is unknown, or is ``"cfl"`` (no CFL pipeline ships).

    Example:
        Quick start::

            from sportsdataverse.football.spring_football_ep_wp import (
                build_spring_football_pbp, enrich_spring_football_pbp,
            )

            pbp = build_spring_football_pbp(summary, league="xfl")
            scored = enrich_spring_football_pbp(pbp, league="xfl")
            print(scored.select("play_id", "epa", "wp").head())
    """
    _check_scorable(league)

    if pbp.height == 0:
        return pbp.to_pandas() if return_as_pandas else pbp

    # League-season rule constants threaded into the NFL pipeline: the kickoff
    # touchback spot (EP feature substitution + overtime re-score) and the EP
    # point vector (rules/ufl.yaml ufl-2024-inaugural-ruleset,
    # ufl-2026-kick-pat-four-point-fg; rules/xfl.yaml xfl-2020-inaugural-ruleset).
    # ponytail: one season per frame (the first row's) -- a spring-football
    # frame is one game.  ``nfl_parity`` maps to the NFL path exactly (NFL
    # overtime formats, per-season NFL touchback) so the parity gate stays
    # byte-identical.
    if league == "nfl_parity":
        return enrich_nfl_pbp(pbp, return_as_pandas=return_as_pandas)
    season = pbp["season"].drop_nulls()
    constants = get_sf_constants(league, season=int(season[0]) if season.len() else None)

    # Deliberately no add_fourth_down=False here. Passing it would silence the
    # per-call warning, but it also drops 15 columns and breaks the column-set
    # equality the nfl_parity tests prove (test_nfl_parity_shared_core). The
    # warning is the cheaper cost; see the Returns note for why the fourth-down
    # and air-yards outputs are null for these leagues.
    return enrich_nfl_pbp(
        pbp,
        league=league,
        touchback_yardline=constants.touchback_yardline,
        ep_point_values=constants.ep_point_values,
        return_as_pandas=return_as_pandas,
    )
