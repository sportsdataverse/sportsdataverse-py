"""HockeyTech PWHL pbp + shifts -> the NHL player-impact column contract (task 2.13, C-NF-5).

The four stint models (``nhl_skater_rapm`` / ``nhl_unit_ratings`` / ``nhl_special_teams_value`` /
``nhl_skater_war``) read a ``load_nhl_pbp_full``-shaped pbp and a ``load_nhl_shifts``-shaped
CHANGE-event shift chart. ``load_pwhl_pbp`` / ``load_pwhl_shifts`` are HockeyTech-shaped: an
``event`` column in lower case, the shot type in ``event_type``, one row per player shift with
period-clock ``start_s`` / ``end_s``. :func:`adapt_pwhl_impact_inputs` maps one onto the other.

What the HockeyTech feed cannot supply, and how the adapter handles it:

- No missed shots: ``xg`` is :func:`sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg` on the on-net
  shots (the PWHL coordinate model ``pwhl_team_ratings`` uses), never the NHL boosters, which run
  ~1/3 low on PWHL shots (goals / sum(xg) on full 2025: 0.74 overall, 0.65 at 5v5). Penalty shots
  take ``nhl_xg``'s published penalty-shot constant. The engines are called with ``xg_scored=True``.
- Faceoffs: ``player_id`` is the home taker, ``player_two_id`` the away taker, ``home_win`` the result.
  Plays parsed before sportsdataverse-py read the away taker have it null; there the WAR faceoff
  component counts home takers only.
- Penalties: ``player_two_id`` took it and ``player_id`` served it (a teammate served 89 of 2,196 in
  2023-24 to 2026-27, 42 of them bench minors, which nobody took). The drawer is absent, so the WAR
  penalty component counts penalties taken only.
- Blocked shots: HockeyTech names the shooter's team; the output names the blocker's, as the NHL feed
  does, with the shooter in ``event_player_1_id`` and the blocker (when parsed) in ``event_player_2_id``.
- Goals: the assists are on the goal-summary row and move to the scoring shot's ``event_player_2_id`` /
  ``event_player_3_id`` when that row is in the frame.
- Season: ``game_season`` is the calendar year of the game, so the season's end year comes from
  ``game_date``.
- Strength (home v away) is replayed from the penalties, the goals that end them and the goalie changes
  (:func:`replay_strength`), on every play and every inserted ``CHANGE`` row. The feed's own
  ``strength_state`` is not read: it counts a shift chart that lacks skaters.

``secondary_type`` is kept for symmetry with the NHL contract. The adapter supplies PWHL
probabilities, so use ``xg_scored=True``. It does not construct NHL booster geometry.

A required source column that is absent raises ``ValueError`` naming it; the output is checked
against :data:`IMPACT_PBP_CONTRACT` / :data:`IMPACT_SHIFTS_CONTRACT` before it is returned.
"""

from __future__ import annotations

from typing import Any

import polars as pl

from sportsdataverse.nhl.nhl_xg import _PS_DEFAULT
from sportsdataverse.pwhl.pwhl_xg_proxy import _assert_rink_feet, pwhl_shot_xg

#: Columns (and dtypes) the NHL impact engines read off the pbp; asserted on the adapter output.
IMPACT_PBP_CONTRACT: dict[str, pl.DataType] = {
    "game_id": pl.Int64(),
    "event_id": pl.Int64(),
    "event_idx": pl.Int64(),
    "season": pl.Int64(),
    "period": pl.Int64(),
    "period_type": pl.Utf8(),
    "game_seconds": pl.Int64(),
    "event_type": pl.Utf8(),
    "secondary_type": pl.Utf8(),
    "event_team_abbr": pl.Utf8(),
    "home_abbr": pl.Utf8(),
    "away_abbr": pl.Utf8(),
    "x": pl.Float64(),
    "y": pl.Float64(),
    "x_fixed": pl.Float64(),
    "y_fixed": pl.Float64(),
    "xg": pl.Float64(),
    "empty_net": pl.Boolean(),
    "strength_state": pl.Utf8(),
    "home_skaters": pl.Int64(),
    "away_skaters": pl.Int64(),
    "event_player_1_id": pl.Int64(),
    "event_player_2_id": pl.Int64(),
    "event_player_3_id": pl.Int64(),
    "penalty_minutes": pl.Int64(),
    # the goalie who faced an on-net shot (HockeyTech's shot `goalie_id`), on the defending side;
    # null on every other row and on empty-net shots, which `nhl_goalie_gsax` reads as "no goalie"
    "home_goalie_id": pl.Int64(),
    "away_goalie_id": pl.Int64(),
    "home_goalie": pl.Utf8(),
    "away_goalie": pl.Utf8(),
}

#: Columns (and dtypes) ``build_stints`` reads off the shift chart.
IMPACT_SHIFTS_CONTRACT: dict[str, pl.DataType] = {
    "game_id": pl.Int64(),
    "period": pl.Int64(),
    "game_seconds": pl.Int64(),
    "team_abbr": pl.Utf8(),
    "ids_on": pl.Utf8(),
    "ids_off": pl.Utf8(),
}

_PBP_SOURCE = (
    "game_id", "event", "event_type", "team_id", "period_of_game", "time_of_period", "x_coord", "y_coord",
    "x_coord_fixed", "y_coord_fixed", "player_id", "player_two_id", "goal", "goalie_id", "home_win", "empty_net",
    "game_season", "home_team", "home_team_id", "away_team", "away_team_id", "penalty_length",
)  # fmt: skip
#: Columns :func:`replay_strength` reads.
STRENGTH_SOURCE = (
    "game_id", "event", "team_id", "period_of_game", "time_of_period", "goal", "goalie_id",
    "player_two_id", "penalty_length", "home_team", "home_team_id", "away_team",
)  # fmt: skip
#: The feed's columns the replay takes the place of.
_REPLAYED = ("skaters_home", "skaters_away", "strength_state", "strength_state_valid")
_SHIFTS_SOURCE = ("game_id", "player_id", "home", "period", "start_s", "end_s")

_EVENT_TYPE = {
    "faceoff": "FACEOFF",
    "hit": "HIT",
    "blocked_shot": "BLOCKED_SHOT",
    "penalty": "PENALTY",
    "goalie_change": "GOALIE_CHANGE",
}
# HockeyTech shot types -> the NHL api-web spellings `nhl_xg` normalizes ("Default" / null -> null).
_SHOT_TYPE = {"Wrist": "wrist", "Snap": "snap", "Slap": "slap", "Backhand": "backhand", "Tip": "tip-in"}
_REGULATION_PERIOD_SECONDS = 1200
_OVERTIME_SECONDS = 300  # a regular-season overtime
_OPEN_SHIFT_MAX = 90  # seconds; 95% of closed shifts are shorter than 86


def _require(frame: pl.DataFrame, columns: tuple[str, ...], what: str) -> None:
    missing = [c for c in columns if c not in frame.columns]
    if missing:
        raise ValueError(f"{what} lacks {missing}: the HockeyTech feed cannot supply the impact contract without them")


def _check_contract(frame: pl.DataFrame, contract: dict[str, pl.DataType], what: str) -> pl.DataFrame:
    bad = {c: str(frame.schema.get(c)) for c, t in contract.items() if frame.schema.get(c) != t}
    if bad:
        raise ValueError(f"{what} breaks the impact contract (column: actual dtype): {bad}")
    return frame


def is_hockeytech_pbp(pbp: pl.DataFrame) -> bool:
    """True when ``pbp`` is ``load_pwhl_pbp``-shaped (HockeyTech ``event`` column), not NHL-shaped."""
    return "event" in pbp.columns and "event_id" not in pbp.columns


def _period_clock() -> tuple[pl.Expr, pl.Expr]:
    """A HockeyTech row's period number (``OT1`` is 4) and the seconds played in it."""
    raw = pl.col("period_of_game")
    period = (
        pl.when(raw.str.starts_with("OT"))
        .then(raw.str.slice(2).cast(pl.Int64, strict=False) + 3)
        .otherwise(raw.cast(pl.Int64, strict=False))
    )
    clock = pl.col("time_of_period").str.split(":")
    return period, clock.list.get(0).cast(pl.Int64) * 60 + clock.list.get(1).cast(pl.Int64)


def replay_strength(pbp: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The plays with the skaters the penalties leave each side, and the same counts as a timeline.

    The feed's own ``strength_state`` counts the shift chart, which lacks a skater on about a tenth of the shots and
    has the next line on at the second of a goal. On the 1,100 goals of 2024-25 and 2025-26 with skater lists, the
    replay (:func:`~sportsdataverse.hockeytech._strength.game_strength`) has a power play at 223 of the league's 225
    power-play goals. The chart has one at 55, and at 201 two seconds before the goal.

    Args:
        pbp: a ``load_pwhl_pbp``-shaped frame of whole games.

    Returns:
        tuple[polars.DataFrame, polars.DataFrame]: ``pbp`` with ``skaters_home``, ``skaters_away`` (an extra attacker
        included), ``strength_state`` and ``strength_state_valid`` replaced, null on shootout rows; and ``game_id``,
        ``game_seconds``, ``strength_state``, ``home_skaters`` and ``away_skaters`` at each change of either count.
    """
    from sportsdataverse.hockeytech._strength import game_strength, with_clock  # it reads this module's clock

    state = pl.concat_str(["skaters_home", "skaters_away"], separator="v")
    plays = pbp.drop(_REPLAYED, strict=False).with_row_index("_source")
    replayed, chart = game_strength(with_clock(plays), _OVERTIME_SECONDS, jailbreak=True)
    found = replayed.select("_source", "skaters_home", "skaters_away", strength_state=state)
    plays = plays.join(found, on="_source", how="left", maintain_order="left").drop("_source")

    def men(column: str) -> pl.Expr:
        return pl.col(column).str.count_matches(r"[^,]+").cast(pl.Int64)

    teams = pbp.group_by(pl.col("game_id").cast(pl.Int64)).agg(pl.col("home_team").first())
    moves = (
        chart.filter(pl.col("is_goalie") == False)
        .join(teams, on="game_id")
        .select(
            "game_id",
            "game_seconds",
            _by=men("ids_on") - men("ids_off"),
            _home=pl.col("team_abbr") == pl.col("home_team"),
        )
        .group_by("game_id", "game_seconds")
        .agg(
            home_skaters=pl.col("_by").filter(pl.col("_home")).sum(),
            away_skaters=pl.col("_by").filter(pl.col("_home").not_()).sum(),
        )
        .sort("game_id", "game_seconds")
        .with_columns(pl.col("home_skaters", "away_skaters").cum_sum().over("game_id"))
    )
    timeline = moves.with_columns(strength_state=pl.concat_str(["home_skaters", "away_skaters"], separator="v"))
    return plays.with_columns(strength_state_valid=pl.col("strength_state").is_not_null()), timeline


def pwhl_game_state(pbp: pl.DataFrame) -> pl.DataFrame:
    """Every play of a ``load_pwhl_pbp`` frame as the game state the NHL live win probability reads.

    The score counts each scoring ``shot`` / ``penaltyshot`` once (the ``goal`` row after it repeats it) and includes
    the play itself, as the NHL plays do. The skaters and the nets are replayed from the penalties and goalie changes
    (:func:`~sportsdataverse.hockeytech._strength.game_strength`): the feed marks a power play and an empty net only on
    goals, where they would give the goal away. A shootout row carries the score after overtime, and the shootout is
    never decided here.

    In a game so far, the rows of the latest second can still change (a second goalie or penalty of that second is on the
    next row), and a playoff overtime reads as 3 on 3 instead of 5 on 5 until a play passes 5:00.

    Args:
        pbp: a ``load_pwhl_pbp``-shaped frame of whole games, or of a game so far, in feed order.

    Returns:
        polars.DataFrame: one row per row of ``pbp``, in its order: ``game_id``, ``period`` (overtimes from 4, the
        shootout one past the last), ``period_type``, ``game_seconds_remaining`` (regulation time left, 0 from
        overtime on), ``home_score``, ``away_score``, ``home_skaters``, ``away_skaters`` (an extra attacker included),
        ``home_goalie_in`` and ``away_goalie_in``.

    Raises:
        ValueError: a column the replay needs is missing.
    """
    from sportsdataverse.hockeytech._strength import game_strength, with_clock  # it reads this module's clock

    _require(pbp, (*STRENGTH_SOURCE, "away_team_id"), "PWHL pbp")
    plays = pbp.drop(_REPLAYED, strict=False).with_columns(pl.col("game_id").cast(pl.Int64)).with_row_index("_source")
    found, _ = game_strength(with_clock(plays), _OVERTIME_SECONDS, jailbreak=True)
    ice = ["skaters_home", "skaters_away", "_home_in", "_away_in"]
    # null, not an empty net, on a play the replay skipped: the fill below gives it the state before it
    replayed = pl.when(pl.col("skaters_home").is_not_null())
    in_net = [
        replayed.then(pl.col(f"_{side}_net").is_not_null().cast(pl.Int64)).alias(f"_{side}_in")
        for side in ("home", "away")
    ]
    state = found.with_columns(in_net).select("_source", "_period", "_t", *ice)
    scored = pl.col("event").is_in(["shot", "penaltyshot"]) & (pl.col("goal") == True)
    team = pl.col("team_id").cast(pl.Int64)
    shootout = pl.col("event") == "shootout"

    def goals(side: str) -> pl.Expr:
        by = (scored & (team == pl.col(f"{side}_team_id").cast(pl.Int64))).fill_null(False)
        return by.cast(pl.Int64).cum_sum().over("game_id")

    # the two goalies who start a game, or swap, are plays of one second: the first of them does not empty a net
    settled = pl.when(pl.col("event") == "goalie_change").then(pl.col(ice).last().over("game_id", "_period", "_t"))
    return (
        plays.join(state, on="_source", how="left", maintain_order="left")
        .with_columns(pl.col(ice).forward_fill().over("game_id"))  # the replay skips a change that changes nothing
        .with_columns(settled.otherwise(pl.col(ice)).name.keep(), _last=pl.col("_period").max().over("game_id"))
        .select(
            "game_id",
            period=pl.when(shootout).then(pl.max_horizontal("_last", 4) + 1).otherwise("_period"),
            period_type=pl.when(shootout)
            .then(pl.lit("SHOOTOUT"))
            .when(pl.col("_period") > 3)
            .then(pl.lit("OVERTIME"))
            .when(pl.col("_period") <= 3)
            .then(pl.lit("REGULAR")),
            game_seconds_remaining=pl.when(shootout | (pl.col("_period") > 3))
            .then(0)
            .otherwise(3 * _REGULATION_PERIOD_SECONDS - pl.col("_t")),
            home_score=goals("home"),
            away_score=goals("away"),
            home_skaters=pl.when(shootout).then(3).otherwise("skaters_home"),
            away_skaters=pl.when(shootout).then(3).otherwise("skaters_away"),
            home_goalie_in=pl.when(shootout).then(1).otherwise("_home_in"),
            away_goalie_in=pl.when(shootout).then(1).otherwise("_away_in"),
        )
    )


def adapt_pwhl_pbp(pbp: pl.DataFrame, *, xg_model: Any = None) -> pl.DataFrame:
    """Map a ``load_pwhl_pbp`` frame onto :data:`IMPACT_PBP_CONTRACT`.

    Shot rows become ``SHOT`` / ``GOAL`` by their ``goal`` flag; the HockeyTech goal-summary row that
    follows every scoring shot is dropped after lending the shot its ``empty_net`` flag, so each goal
    is counted once. Shootout rows are dropped (the engines never score them). ``xg`` is
    :func:`pwhl_shot_xg` on the on-net shots.

    Args:
        pbp: a ``load_pwhl_pbp``-shaped frame in rink feet (a raw 0-600 canvas frame raises).
        xg_model: a fitted ``PwhlCoordXGModel`` passed to :func:`pwhl_shot_xg`; ``None`` fits one
            on ``pbp`` (pass a model fit on a full season when adapting a few games).

    Returns:
        polars.DataFrame: ``pbp`` reduced to the contract columns, in feed order.

    Raises:
        ValueError: a source column is missing, or the output breaks the contract.
    """
    _require(pbp, _PBP_SOURCE, "PWHL pbp")
    return _adapted_plays(replay_strength(pbp)[0], xg_model)


def _check_shot_alignment(on_net: pl.DataFrame, scored: pl.DataFrame) -> None:
    """Check the positional join before attaching xG to ordered events."""
    assert scored.height == on_net.height, f"pwhl_shot_xg scored {scored.height} of {on_net.height} shots"
    # A single shooter can have consecutive attempts in the same game.
    for key in ("game_id", "player_id", "team_id", "goalie_id", "sec_from_start"):
        if key == "sec_from_start" and key not in on_net.columns:
            continue
        aligned = on_net[key].cast(pl.Int64).eq_missing(scored[key].cast(pl.Int64)).all()
        assert aligned, f"pwhl_shot_xg rows are not in pbp order ({key})"


def _adapted_plays(pbp: pl.DataFrame, xg_model: Any) -> pl.DataFrame:
    """:func:`adapt_pwhl_pbp` of plays that have their :func:`replay_strength`."""
    _assert_rink_feet(pbp)
    pbp = pbp.with_row_index("_row")
    # pwhl_shot_xg scores the `event == "shot"` rows and returns them in pbp order.
    on_net = pbp.filter(pl.col("event") == "shot")
    scored = pwhl_shot_xg(pbp.drop("_row"), model=xg_model)
    _check_shot_alignment(on_net, scored)
    return hockeytech_contract(pbp.join(on_net.select("_row").with_columns(_xg=scored["xg"]), on="_row", how="left"))


def _season_end_year(pbp: pl.DataFrame) -> pl.Expr:
    # `game_season` is the calendar year of the game, so an autumn game carries the year before its season's end:
    # read the season off the date where there is one
    end_year = pl.col("game_season").cast(pl.Int64)
    if "game_date" in pbp.columns:
        year, month = (
            pl.col("game_date").cast(pl.Utf8).str.slice(a, n).cast(pl.Int64, strict=False) for a, n in ((0, 4), (5, 2))
        )
        end_year = pl.coalesce(year + (month >= 9).cast(pl.Int64), end_year)
    return end_year


def hockeytech_contract(pbp: pl.DataFrame, what: str = "adapted PWHL pbp") -> pl.DataFrame:
    """The mapping behind :func:`adapt_pwhl_pbp`, for a frame that already carries ``_row`` and each shot's ``_xg``."""
    period, elapsed = _period_clock()
    end_year = _season_end_year(pbp)
    is_home = pl.col("team_id") == pl.col("home_team_id")
    side_abbr = pl.when(is_home).then(pl.col("home_team")).otherwise(pl.col("away_team"))
    shot = pl.col("event").is_in(["shot", "penaltyshot"])
    valid = pl.col("strength_state_valid") == True
    next_is_goal = pl.col("event").shift(-1).over("game_id") == "goal"
    home_won = pl.col("home_win") == "1"
    second = pl.when(pl.col("player_two_id").cast(pl.Int64, strict=False) != 0).then(
        pl.col("player_two_id")
    )  # 0: nobody
    goalie_name = (
        pl.concat_str([pl.col("goalie_first"), pl.col("goalie_last")], separator=" ")
        if {"goalie_first", "goalie_last"} <= set(pbp.columns)
        else pl.lit(None, dtype=pl.Utf8)
    )

    def from_goal(column: str) -> pl.Expr:
        """What the goal-summary row after a scoring shot says; null on any other row or without the column."""
        if column not in pbp.columns:
            return pl.lit(None, dtype=pl.Utf8)
        return pl.when(next_is_goal).then(pl.col(column).shift(-1).over("game_id"))

    minutes = pl.col("penalty_length") if "penalty_length" in pbp.columns else pl.lit(None, dtype=pl.Utf8)

    out = (
        pbp.with_columns(
            _empty_net=from_goal("empty_net"),
            _assist_1=from_goal("player_two_id").cast(pl.Int64),
            _assist_2=from_goal("player_three_id").cast(pl.Int64),
        )
        .filter(pl.col("event").is_in(["goal", "shootout"]) == False)
        .with_columns(_period=period)
        .with_columns(
            event_idx=pl.int_range(pl.len(), dtype=pl.Int64),
            event_id=pl.int_range(pl.len(), dtype=pl.Int64).over("game_id"),
            season=(end_year - 1) * 10000 + end_year,
            period=pl.col("_period"),
            period_type=pl.when(pl.col("_period") <= 3).then(pl.lit("REGULAR")).otherwise(pl.lit("OVERTIME")),
            game_seconds=(pl.col("_period") - 1) * _REGULATION_PERIOD_SECONDS + elapsed,
            event_type=pl.when(shot)
            .then(pl.when(pl.col("goal") == True).then(pl.lit("GOAL")).otherwise(pl.lit("SHOT")))
            .otherwise(pl.col("event").replace_strict(_EVENT_TYPE, default=None)),
            secondary_type=pl.when(pl.col("event") == "penaltyshot")
            .then(pl.lit("Penalty Shot"))
            .when(shot)
            .then(pl.col("event_type").replace_strict(_SHOT_TYPE, default=None)),
            event_team_abbr=pl.when(pl.col("event") == "faceoff")
            .then(pl.when(home_won).then(pl.col("home_team")).when(home_won.not_()).then(pl.col("away_team")))
            .when((pl.col("event") == "blocked_shot") & pl.col("team_id").is_not_null())
            .then(pl.when(is_home).then(pl.col("away_team")).otherwise(pl.col("home_team")))
            .when(pl.col("team_id").is_not_null())
            .then(side_abbr),
            home_abbr=pl.col("home_team"),
            away_abbr=pl.col("away_team"),
            x=pl.col("x_coord").cast(pl.Float64),
            y=pl.col("y_coord").cast(pl.Float64),
            x_fixed=pl.col("x_coord_fixed").cast(pl.Float64),
            y_fixed=pl.col("y_coord_fixed").cast(pl.Float64),
            xg=pl.when(pl.col("event") == "penaltyshot")
            .then(pl.coalesce(pl.col("_xg"), pl.lit(_PS_DEFAULT)))
            .otherwise(pl.col("_xg")),
            empty_net=(pl.col("_empty_net") == "1").fill_null(False),
            _faced=shot & ((pl.col("_empty_net") == "1").fill_null(False) == False),
            strength_state=pl.when(valid).then(pl.col("strength_state")),
            home_skaters=pl.when(valid).then(pl.col("skaters_home").cast(pl.Int64)),
            away_skaters=pl.when(valid).then(pl.col("skaters_away").cast(pl.Int64)),
            # FACEOFF: winner / loser (nobody when the feed gives no result); PENALTY: taker / (drawer absent);
            # BLOCKED_SHOT: shooter / blocker; GOAL: scorer / first assist / second assist.
            event_player_1_id=pl.when(pl.col("event") == "faceoff")
            .then(pl.when(home_won).then(pl.col("player_id")).when(home_won.not_()).then(second))
            .when(pl.col("event") == "penalty")
            .then(second)
            .otherwise(pl.col("player_id"))
            .cast(pl.Int64),
            event_player_2_id=pl.when(pl.col("event") == "faceoff")
            .then(pl.when(home_won).then(second).when(home_won.not_()).then(pl.col("player_id")))
            .when(pl.col("event") == "blocked_shot")
            .then(second)
            .otherwise(pl.when(pl.col("_assist_1") != 0).then(pl.col("_assist_1")))
            .cast(pl.Int64),
            event_player_3_id=pl.when(pl.col("_assist_2") != 0).then(pl.col("_assist_2")),
            penalty_minutes=pl.when(pl.col("event") == "penalty").then(
                minutes.cast(pl.Float64, strict=False).cast(pl.Int64)
            ),
        )
        .with_columns(
            home_goalie_id=pl.when(pl.col("_faced") & is_home.not_()).then(pl.col("goalie_id")).cast(pl.Int64),
            away_goalie_id=pl.when(pl.col("_faced") & is_home).then(pl.col("goalie_id")).cast(pl.Int64),
            home_goalie=pl.when(pl.col("_faced") & is_home.not_()).then(goalie_name),
            away_goalie=pl.when(pl.col("_faced") & is_home).then(goalie_name),
        )
        .sort("_row")
        .with_columns(pl.col("game_id").cast(pl.Int64))
        .select(list(IMPACT_PBP_CONTRACT))
    )
    return _check_contract(out, IMPACT_PBP_CONTRACT, what)


def _recovered_open_shifts(work: pl.DataFrame, pbp: pl.DataFrame) -> pl.DataFrame:
    """The never-closed regulation shifts that were really skated, each with the second it ended.

    1,151 of the 186,033 shifts of 2025 and 2026 have no end, and the league's box score gives them no ice time.
    Most are not ice time: of the 450 player-goals after one began and before its period ended, the league lists
    the player on the ice for 31. Two kinds are, and are kept while the team is short of five charted skaters:

    * a shift dated the last second of a period: the group that opens the next one. Its period otherwise opens
      with too few skaters. Kept this way, the players act (shoot, hit, block, take a faceoff) 0.47 times a
      minute, as often as in closed shifts (0.46), and 16 of the 17 on for a goal are in the league's own list.
    * a shift inside a period in which the player acts: it ends at the last such act, 38 shifts in two seasons.

    The rest are dropped. ``_OPEN_SHIFT_MAX`` caps both.
    """
    regulation = work.filter(pl.col("period") <= 3)
    lost = regulation.filter(pl.col("_off").is_null())
    out: list[dict[str, Any]] = []
    if lost.height:
        acts = _acts_by_player(pbp)
        closed: dict[tuple[int, int, str], list[tuple[int, int, int]]] = {}
        for g, p, team, who, on, off in (
            regulation.filter(pl.col("_on") < pl.col("_off"))
            .select("game_id", "period", "team_abbr", "player_id", "_on", "_off")
            .iter_rows()
        ):
            closed.setdefault((g, p, team), []).append((who, on, off))
        opened: dict[tuple[int, int, str], list[dict[str, Any]]] = {}
        for row in lost.sort("game_id", "period", "_on", "player_id").iter_rows(named=True):
            carried = row["_on"] == row["period"] * _REGULATION_PERIOD_SECONDS
            row["period"] += carried
            row["_opens"] = carried
            if row["period"] <= 3:
                opened.setdefault((row["game_id"], row["period"], row["team_abbr"]), []).append(row)
        for key, rows in opened.items():
            out += _closed_by_play(rows, closed.get(key, []), acts, key)
    keep = [{k: r[k] for k in work.columns} for r in out]
    return pl.DataFrame(keep, schema=work.schema)


def _acts_by_player(pbp: pl.DataFrame) -> dict[tuple[int, int, int], list[int]]:
    """``(game, period, player)`` -> the seconds at which the player shot, hit, blocked or took a faceoff."""
    period, elapsed = _period_clock()
    did = pbp.filter(pl.col("event").is_in(["shot", "hit", "blocked_shot", "faceoff"])).with_columns(
        pl.col("game_id").cast(pl.Int64), _period=period, _at=(period - 1) * _REGULATION_PERIOD_SECONDS + elapsed
    )
    acts: dict[tuple[int, int, int], list[int]] = {}
    for c in [c for c in ("player_id", "player_two_id") if c in pbp.columns]:
        for g, p, who, at in did.select("game_id", "_period", pl.col(c).cast(pl.Int64), "_at").drop_nulls().rows():
            acts.setdefault((g, p, who), []).append(at)
    return acts


def _closed_by_play(
    rows: list[dict[str, Any]],
    chart: list[tuple[int, int, int]],
    acts: dict[tuple[int, int, int], list[int]],
    key: tuple[int, int, str],
) -> list[dict[str, Any]]:
    """One team's never-closed shifts in one period that were skated, each with its ``_off``."""
    for row in rows:
        mine = [on for who, on, _ in chart if who == row["player_id"] and on >= row["_on"]]
        row["_until"] = min([*mine, row["_on"] + _OPEN_SHIFT_MAX, key[1] * _REGULATION_PERIOD_SECONDS])
        seen = acts.get((key[0], key[1], row["player_id"]), [])
        row["_acts"] = [at for at in seen if row["_on"] <= at <= row["_until"]]
    stay = [r for r in rows if r["_until"] > r["_on"] and (r["_opens"] or r["_acts"])]
    stay.sort(key=lambda r: (r["_until"], r["player_id"]))  # the first with a next shift left first
    for at in range(min((r["_on"] for r in stay), default=0), max((r["_until"] for r in stay), default=0) + 1):
        charted = sum(on <= at < off for _, on, off in chart)
        on_now = [r for r in stay if r["_off"] is None and r["_on"] <= at]
        for r in on_now:
            if at >= r["_until"] or charted + sum(x["_off"] is None for x in on_now) > 5:
                r["_off"] = at
    for row in stay:
        if not row["_opens"]:
            row["_off"] = max([at for at in row["_acts"] if at <= row["_off"]], default=row["_on"])
    return [r for r in stay if r["_on"] < r["_off"]]


def pwhl_goalie_changes(pbp: pl.DataFrame) -> pl.DataFrame:
    """The ``goalie_change`` plays as :data:`IMPACT_SHIFTS_CONTRACT` line changes: who went in goal, who came out.

    ``is_goalie`` marks them, for a goalie who never faced a shot. In plays without ``goalie_out_id`` the goalie who
    comes out is the one who went in at that team's change before. Not part of :func:`adapt_pwhl_shifts`, whose
    readers want skaters only.
    """
    period, elapsed = _period_clock()
    came_in, side, when = pl.col("goalie_id").cast(pl.Int64), ["game_id", "team_id"], ["_period", "_elapsed"]
    if "goalie_out_id" in pbp.columns:
        came_out = pl.col("goalie_out_id").cast(pl.Int64)
    else:  # a swap can take two rows of one second
        now = came_in.max().over(*side, *when)
        first = pl.int_range(pl.len()).over(*side, *when) == 0
        came_out = pl.when(first).then(now.shift(1).over(side, order_by=when))
    return (
        pbp.filter(pl.col("event") == "goalie_change")
        .with_columns(_period=period, _elapsed=elapsed)
        .select(
            pl.col("game_id").cast(pl.Int64),
            period=pl.col("_period"),
            game_seconds=(pl.col("_period") - 1) * _REGULATION_PERIOD_SECONDS + pl.col("_elapsed"),
            team_abbr=pl.when(pl.col("team_id") == pl.col("home_team_id")).then("home_team").otherwise("away_team"),
            ids_on=came_in.cast(pl.Utf8).fill_null(""),
            is_goalie=pl.lit(True),
            ids_off=came_out.cast(pl.Utf8).fill_null(""),
        )
    )


def adapt_pwhl_shifts(shifts: pl.DataFrame, pbp: pl.DataFrame) -> pl.DataFrame:
    """Fold ``load_pwhl_shifts`` per-player rows into ``load_nhl_shifts``-style CHANGE events.

    Each shift contributes an "on" at its start and an "off" at its end; both are grouped per
    (game, second, team) so a player whose shifts abut is taken off before being put back on. A shift the feed never
    closed is dropped, with three exceptions: the group that opens a period, a player with a play in the shift
    (:func:`_recovered_open_shifts`), and an overtime goal, where it ends.
    ``start_s`` / ``end_s`` are seconds left on the period clock; ``game_seconds`` uses the same
    1200 s period base as :func:`adapt_pwhl_pbp`. Goalies (any ``goalie_id`` in that game's pbp)
    are dropped so the stints carry skaters only.

    Args:
        shifts: a ``load_pwhl_shifts``-shaped frame.
        pbp: the matching ``load_pwhl_pbp``-shaped frame (team names and goalie ids per game).

    Returns:
        polars.DataFrame: :data:`IMPACT_SHIFTS_CONTRACT` columns, one row per (game, second, team).

    Raises:
        ValueError: a source column is missing, or the output breaks the contract.
    """
    _require(shifts, _SHIFTS_SOURCE, "PWHL shifts")
    _require(
        pbp,
        ("game_id", "goalie_id", "home_team", "away_team", "event", "period_of_game", "time_of_period"),
        "PWHL pbp",
    )
    games = pbp.group_by("game_id").agg(pl.col("home_team").first(), pl.col("away_team").first())
    goalies = pbp.select("game_id", pl.col("goalie_id").alias("player_id")).drop_nulls().unique()
    work = shifts.with_columns(pl.col("game_id", "player_id", "period").cast(pl.Int64))
    for key in ("game_id", "player_id"):
        assert work.schema[key] == goalies.schema[key], (
            f"{key} dtype mismatch: {work.schema[key]} vs {goalies.schema[key]}"
        )
    assert work.schema["game_id"] == games.schema["game_id"]
    period, elapsed = _period_clock()
    winner = (
        pbp.filter(pl.col("event") == "goal")
        .select(pl.col("game_id").cast(pl.Int64), period=period, _winner=elapsed)
        .filter(pl.col("period") > 3)
    )
    period_len = (
        pl.when(pl.col("period") <= 3)
        .then(pl.lit(_REGULATION_PERIOD_SECONDS, dtype=pl.Int64))
        .otherwise(pl.col("start_s").max().over("game_id", "period"))
    )
    base = (pl.col("period").cast(pl.Int64) - 1) * _REGULATION_PERIOD_SECONDS
    work = (
        work.join(winner, on=["game_id", "period"], how="left")
        .join(goalies, on=["game_id", "player_id"], how="anti")
        .join(games, on="game_id", how="inner")
        .with_columns(
            team_abbr=pl.when(pl.col("home") == 1).then(pl.col("home_team")).otherwise(pl.col("away_team")),
            _on=base + period_len - pl.col("start_s"),
            _id=pl.col("player_id").cast(pl.Utf8),
        )
        # overtime winner: the feed often leaves that group's shifts open (7 of 47), and they end at the goal
        .with_columns(_off=pl.coalesce(base + period_len - pl.col("end_s"), base + pl.col("_winner")))
    )
    work = pl.concat(
        [work.filter(pl.col("_on") < pl.col("_off")), _recovered_open_shifts(work, pbp)], how="diagonal_relaxed"
    )
    keys = ["game_id", "period", "game_seconds", "team_abbr"]
    ons = work.select("game_id", "period", pl.col("_on").alias("game_seconds"), "team_abbr", pl.col("_id").alias("on"))
    offs = work.select(
        "game_id", "period", pl.col("_off").alias("game_seconds"), "team_abbr", pl.col("_id").alias("off")
    )
    events = pl.concat([ons, offs], how="diagonal_relaxed")
    out = (
        events.group_by(["game_id", "game_seconds", "team_abbr"], maintain_order=True)
        .agg(
            pl.col("period").max(),
            ids_on=pl.col("on").drop_nulls().str.join(", "),
            ids_off=pl.col("off").drop_nulls().str.join(", "),
        )
        .select(*keys, "ids_on", "ids_off")
        .sort("game_id", "game_seconds", maintain_order=True)
    )
    return _check_contract(out, IMPACT_SHIFTS_CONTRACT, "adapted PWHL shifts")


def with_stated_strength(chart: pl.DataFrame, pbp: pl.DataFrame) -> pl.DataFrame:
    """The line changes with ``home_skaters`` / ``away_skaters`` from their second on, by :func:`replay_strength`.

    A second where only the count changes gets a row of its own, with nobody coming or going.
    """
    strength = replay_strength(pbp)[1].drop("strength_state")
    return (
        pl.concat([chart, strength.select("game_id", "game_seconds")], how="diagonal")
        .sort("game_seconds", maintain_order=True)
        .join_asof(strength.sort("game_seconds"), on="game_seconds", by="game_id", check_sortedness=False)
        .sort("game_id", "game_seconds", maintain_order=True)
    )


def adapt_pwhl_impact_inputs(
    pbp: pl.DataFrame, shifts: pl.DataFrame, *, xg_model: Any = None
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Adapt a HockeyTech pbp + shift pair for the NHL impact engines; NHL-shaped input passes through.

    Args:
        pbp: a ``load_pwhl_pbp``-shaped (or already ``load_nhl_pbp_full``-shaped) frame.
        shifts: the matching ``load_pwhl_shifts``-shaped (or ``load_nhl_shifts``-shaped) frame.
        xg_model: forwarded to :func:`adapt_pwhl_pbp`.

    Returns:
        tuple: ``(pbp, shifts)`` on the NHL contract. Like ``load_nhl_pbp_full``, the pbp carries a
        ``CHANGE`` row at every line change, with the strength from that second on, so a stint with
        no other event still gets a ``strength_state`` (``build_stints`` reads it off the events
        inside the stint).
    """
    if not is_hockeytech_pbp(pbp):
        return pbp, shifts
    _require(pbp, _PBP_SOURCE, "PWHL pbp")
    plays, strength = replay_strength(pbp)
    events, chart = _adapted_plays(plays, xg_model), adapt_pwhl_shifts(shifts, pbp)
    games = events.group_by("game_id").agg(pl.col("season", "home_abbr", "away_abbr").first())
    changes = (
        chart.select("game_id", "period", "game_seconds", pl.col("team_abbr").alias("event_team_abbr"))
        .join(games, on="game_id", how="inner")
        .with_columns(
            event_type=pl.lit("CHANGE"),
            period_type=pl.when(pl.col("period") <= 3).then(pl.lit("REGULAR")).otherwise(pl.lit("OVERTIME")),
            empty_net=pl.lit(False),
        )
        .sort("game_seconds")
        .join_asof(strength.sort("game_seconds"), on="game_seconds", by="game_id", check_sortedness=False)
    )
    out = (
        pl.concat([events, changes], how="diagonal_relaxed")
        .sort("game_id", "game_seconds", maintain_order=True)
        .with_columns(
            event_idx=pl.int_range(pl.len(), dtype=pl.Int64),
            event_id=pl.int_range(pl.len(), dtype=pl.Int64).over("game_id"),
        )
        .select(list(IMPACT_PBP_CONTRACT))
    )
    return _check_contract(out, IMPACT_PBP_CONTRACT, "adapted PWHL pbp"), chart
