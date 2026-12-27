"""HockeyTech's play-by-play and shifts as the tables of the shared play-by-play record.

The map is data: ``_common/data/canon/map_hockey_hockeytech.yaml`` says what each event, shot type and penalty is called in the
record, and where each column goes or why it has no place. :func:`hockeytech_record` applies it to what
``{league}_pbp`` and ``{league}_game_shifts`` return, and to the published PWHL files. Pass its tables to
:func:`sportsdataverse._common.canon_record.make_record` for a full hockey record. The NHL's own feed goes into the same
tables through ``sportsdataverse/nhl/_canon_adapt.py``.
"""

from __future__ import annotations

from functools import lru_cache
from importlib import resources
from typing import Any, NamedTuple

import polars as pl
import yaml

from sportsdataverse._common.canon_vocab import sources
from sportsdataverse.hockeytech._leagues import LEAGUES
from sportsdataverse.hockeytech._shot_model import SHOT_LEAGUES
from sportsdataverse.hockeytech._strength import _five_a_side, game_strength, with_clock
from sportsdataverse.pwhl._impact_contract import _period_clock

__all__ = ["hockeytech_map", "hockeytech_record"]

_PERIOD = 1200
_REGULATION = 3600
_GOAL_LINE = 89.0
_EVENT = ["game_key", "event_key"]
_NUMBERS = ("one", "two", "three", "four", "five")
#: The leagues whose penalties the strength replay was checked on. The others get no skater counts.
_REPLAYED = (*SHOT_LEAGUES, "pwhl")

#: Columns this module reads and a feed answer can lack: one without a goal has no assists, one without a penalty no length.
_AT_TIMES: dict[str, Any] = {
    **dict.fromkeys(
        ["player_id", "player_two_id", "player_three_id", "goalie_id", "goalie_out_id", "game_season_id"], pl.Int64()
    ),
    **dict.fromkeys((f"{sign}_player_{n}_id" for sign in ("plus", "minus") for n in _NUMBERS), pl.Int64()),
    **dict.fromkeys(
        (f"player_{n}{part}" for n in ("", "two_", "three_") for part in ("name_first", "name_last", "position")),
        pl.Utf8(),
    ),
    **dict.fromkeys((f"{who}_{part}" for who in ("goalie", "goalie_out") for part in ("first", "last")), pl.Utf8()),
    **dict.fromkeys(
        [
            "event_type",
            "shot_quality",
            "penalty_length",
            "empty_net",
            "home_win",
            "power_play",
            "on_ice_home",
            "on_ice_away",
        ],
        pl.Utf8(),
    ),
}


class _Role(NamedTuple):
    """Where a role's player is in a play's row."""

    events: tuple[str, ...]
    role: str
    slot: int
    player: str  # the id column without "_id"
    side: str  # whose player: "own" for the event's team, "other", "home" or "away"
    when: pl.Expr | None = None


_SHOTS = ("shot", "blocked_shot", "penaltyshot", "shootout")
_HOME_WON = pl.col("home_win") == "1"
_AWAY_WON = pl.col("home_win") == "0"
_ROLES = (
    _Role(_SHOTS, "shooter", 1, "player", "own"),
    # a goal into an empty net can still name the goalie who had left it
    _Role(_SHOTS, "goalie", 1, "goalie", "other", pl.col("empty_net").ne_missing(pl.lit("1"))),
    _Role(("blocked_shot",), "blocker", 1, "player_two", "other"),
    _Role(("shot",), "assist", 1, "assist_one", "own"),
    _Role(("shot",), "assist", 2, "assist_two", "own"),
    _Role(("hit",), "hitter", 1, "player", "own"),
    _Role(("hit",), "hittee", 1, "player_two", "other"),
    _Role(("faceoff",), "faceoff_winner", 1, "player", "home", _HOME_WON),
    _Role(("faceoff",), "faceoff_loser", 1, "player_two", "away", _HOME_WON),
    _Role(("faceoff",), "faceoff_winner", 1, "player_two", "away", _AWAY_WON),
    _Role(("faceoff",), "faceoff_loser", 1, "player", "home", _AWAY_WON),
    _Role(("penalty",), "penalty_on", 1, "player_two", "own"),
    _Role(("penalty",), "served_by", 1, "player", "own"),
    _Role(("goalie_change",), "goalie_in", 1, "goalie", "own"),
    _Role(("goalie_change",), "goalie_out", 1, "goalie_out", "own"),
)


@lru_cache(maxsize=1)
def hockeytech_map() -> dict[str, Any]:
    """The map file, read once."""
    path = resources.files("sportsdataverse._common") / "data" / "canon" / "map_hockey_hockeytech.yaml"
    loaded: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return loaded


def _key(league: str, column: str) -> pl.Expr:
    """An id as a key. A league numbers its own players, teams and games, so the league is part of it."""
    return pl.lit(f"hockeytech:{league}:") + pl.col(column).cast(pl.Int64).cast(pl.Utf8)


def _is_goal() -> pl.Expr:
    return pl.col("goal").fill_null(False)


def _one_row_per_goal(pbp: pl.DataFrame) -> pl.DataFrame:
    """The plays with every goal as one row: the shot that scored, with what only the feed's goal row says.

    The goal row comes after its shot, most often at once, but a penalty can stand between them.
    """
    absent = [pl.lit(None, dtype=t).alias(c) for c, t in _AT_TIMES.items() if c not in pbp.columns]
    plays = pbp.drop("_row", strict=False).with_columns(absent)
    plays = plays.with_columns(_source=pl.int_range(1, pl.len() + 1).over("game_id"))
    play = ["game_id", "period_of_game", "time_of_period", "player_id"]
    nth = pl.int_range(pl.len()).over(play).alias("_nth")
    only_there = ["empty_net", *(f"{sign}_player_{n}_id" for sign in ("plus", "minus") for n in _NUMBERS)]
    assists = {
        f"assist_{to}{part}": f"player_{of}{part}"
        for to, of in (("one", "two"), ("two", "three"))
        for part in ("_id", "_name_first", "_name_last", "_position")
    }
    goals = plays.filter(pl.col("event") == "goal").select(
        *play, *only_there, *(pl.col(of).alias(to) for to, of in assists.items()), nth, _goal_row="_source"
    )
    scored = plays.filter(pl.col("event").is_in(["shot", "penaltyshot"]) & _is_goal())
    found = scored.select(*play, "event", "_source", nth).join(goals, on=[*play, "_nth"], nulls_equal=True)
    alone = goals.join(found, on=["game_id", "_goal_row"], how="anti").with_columns(_source="_goal_row", _alone=True)
    found = found.with_columns(_alone=False)
    told = ["game_id", "_source", "_goal_row", "_alone", *only_there, *assists]
    here = ["game_id", "_source"]
    pair = pl.concat_str("_source", "_goal_row", separator=",")
    return (
        plays.drop(only_there)
        .join(found.select("game_id", _source="_goal_row"), on=here, how="anti", maintain_order="left")
        .join(pl.concat([found.select(told), alone.select(told)]), on=here, how="left", maintain_order="left")
        .with_columns(
            # a goal row without its shot is a shot on goal like any other
            event=pl.when("_alone").then(pl.lit("shot")).otherwise("event"),
            _rows=pl.when(~pl.col("_alone")).then(pair).otherwise(pl.col("_source").cast(pl.Utf8)),
        )
    )


def _strength(pbp: pl.DataFrame, plays: pl.DataFrame, league: str) -> pl.DataFrame:
    """``plays`` with the skaters, the goalies in the net and each shot's goalie, replayed from the penalties."""
    ours = ["skaters_home", "skaters_away", "_home_net", "_away_net"]
    plays = plays.drop("skaters_home", "skaters_away", strict=False)
    if league not in _REPLAYED:
        return plays.with_columns(pl.lit(None, dtype=pl.Int64).alias(c) for c in ours)
    feed = pbp.drop("_row", "skaters_home", "skaters_away", strict=False)
    absent = [pl.lit(None, dtype=t).alias(c) for c, t in _AT_TIMES.items() if c not in feed.columns]
    feed = feed.with_columns(*absent, _source=pl.int_range(1, pl.len() + 1).over("game_id"))
    timed = with_clock(feed)
    replayed = game_strength(timed, LEAGUES[league].ot_period_length, jailbreak=league == "pwhl")[0]
    faced = pl.col("goalie_id").cast(pl.Int64)
    found = replayed.select("game_id", "_source", *ours, _faced=faced, _seen=pl.col("skaters_home").is_not_null())
    empty = -1  # an empty net has no goalie, which is not the same as not knowing

    def last_known(column: str) -> pl.Expr:
        """The replay skips a goalie called off after another took the net: nothing changes, so the last play's holds."""
        known = (
            pl.when("_seen").then(pl.col(column).fill_null(empty)).forward_fill().over("game_id").replace(empty, None)
        )
        return pl.when(pl.col("event") != "shootout").then(known).alias(column)

    return (
        plays.join(found, on=["game_id", "_source"], how="left", maintain_order="left")
        .with_columns(*(last_known(c) for c in ours), goalie_id=pl.coalesce("_faced", faced))
        .drop("_faced", "_seen")
    )


def _penalty_subtype() -> pl.Expr:
    words = pl.col("event_type").str.to_lowercase()
    minutes = pl.col("penalty_length").cast(pl.Float64, strict=False)
    subtype = pl.lit(None, dtype=pl.Utf8)
    for rule in reversed(hockeytech_map()["penalties"]):
        fits = words.str.contains(rule["text"]) if "text" in rule else minutes == rule["minutes"]
        subtype = pl.when(fits).then(pl.lit(rule["subtype"])).otherwise(subtype)
    return subtype


def _with_keys(plays: pl.DataFrame, league: str) -> pl.DataFrame:
    """``plays`` with the keys, the clock and the score before each play."""
    period, elapsed = _period_clock()
    is_home = pl.col("team_id").cast(pl.Int64) == pl.col("home_team_id").cast(pl.Int64)
    # the feed gives a faceoff no team: it is the winner's
    is_home = (
        pl.when(pl.col("event") == "faceoff")
        .then(pl.when(_HOME_WON).then(True).when(_AWAY_WON).then(False))
        .otherwise(is_home)
    )
    counts = _is_goal() & (pl.col("event") != "shootout") & (pl.col("event") != "blocked_shot")
    plays = plays.with_columns(
        game_key=_key(league, "game_id"),
        _home_key=_key(league, "home_team_id"),
        _away_key=_key(league, "away_team_id"),
        _home=is_home,
        _period=period,
        _elapsed=elapsed,
        _counts=counts,
    ).with_columns(
        event_key=pl.format("{}:{}", "game_key", "_source"),
        _own=pl.when("_home").then("_home_key").when(~pl.col("_home")).then("_away_key"),
        _other=pl.when("_home").then("_away_key").when(~pl.col("_home")).then("_home_key"),
        _t=(pl.col("_period") - 1) * _PERIOD + pl.col("_elapsed"),
    )
    goals = {
        side: (pl.col("_counts") & (pl.col("_home") == home)).cast(pl.Int64).cum_sum().over("game_id")
        for side, home in (("_home_score", True), ("_away_score", False))
    }
    return plays.with_columns(**goals)


def _games(plays: pl.DataFrame, league: str, five: set[int]) -> pl.DataFrame:
    """One row per game. The feed does not mark a game still being played: its row has the score so far."""
    overtime = LEAGUES[league].ot_period_length
    year, month = (pl.col("game_date").str.slice(a, n).cast(pl.Int64, strict=False) for a, n in ((0, 4), (5, 2)))
    of_the_game = ["game_date", "game_season_id", "_home_key", "_away_key"]
    shootout = pl.col("event") == "shootout"
    in_it = {
        side: (shootout & _is_goal() & (pl.col("_home") == home)).sum()
        for side, home in (("_so_h", True), ("_so_a", False))
    }
    games = plays.group_by("game_id", "game_key", maintain_order=True).agg(
        *(pl.col(c).first() for c in of_the_game),
        _last=pl.col("_period").max(),
        _shootout=shootout.any(),
        _h=pl.col("_home_score").last(),
        _a=pl.col("_away_score").last(),
        **in_it,
    )
    late, level = pl.col("_last") > 3, pl.col("_h") == pl.col("_a")
    playoff = pl.col("game_id").cast(pl.Int64).is_in(list(five))
    known = pl.lit(league in _REPLAYED)
    return games.select(
        "game_id",
        "game_key",
        sport=pl.lit("hockey"),
        league=pl.lit(league),
        season=year + (month >= 9).cast(pl.Int64),
        source_season_id=pl.col("game_season_id").cast(pl.Int64).cast(pl.Utf8),
        game_date=pl.col("game_date").str.to_date(strict=False),
        home_team_key="_home_key",
        away_team_key="_away_key",
        regulation_periods=pl.lit(3, dtype=pl.Int64),
        period_seconds=pl.lit(float(_PERIOD)),
        ot_period_seconds=pl.when(late & known)
        .then(pl.when(playoff).then(_PERIOD).otherwise(overtime))
        .cast(pl.Float64),
        ot_format=pl.when(late & known).then(pl.when(playoff).then(pl.lit("5v5")).otherwise(pl.lit("3v3"))),
        home_final=pl.col("_h") + (pl.col("_so_h") > pl.col("_so_a")).cast(pl.Int64),
        away_final=pl.col("_a") + (pl.col("_so_a") > pl.col("_so_h")).cast(pl.Int64),
        final_source=pl.lit("hockeytech"),
        decided_by=pl.when(pl.col("_so_h") != pl.col("_so_a"))
        .then(pl.lit("so"))
        .when(~level & late)
        .then(pl.lit("ot"))
        .when(~level)
        .then(pl.lit("regulation")),
        has_participants=pl.lit(True),
        has_text=pl.lit(False),
        has_coords=pl.lit(True),
        has_box_official=pl.lit(False),
        sources=pl.concat_list(pl.lit("hockeytech")),
    )


def _events(plays: pl.DataFrame) -> pl.DataFrame:
    kinds = {event: kind.split(".") for event, kind in hockeytech_map()["events"].items()}
    event = pl.col("event")
    shot_type = pl.col("event_type").replace_strict(hockeytech_map()["shot_types"], default=None, return_dtype=pl.Utf8)
    missed = pl.when(event == "shot").then(pl.lit("saved")).otherwise(pl.lit("no_goal"))
    outcome = (
        pl.when(event == "blocked_shot").then(pl.lit("blocked")).when(_is_goal()).then(pl.lit("goal")).otherwise(missed)
    )
    after = {side: pl.col(f"_{side}_score") for side in ("home", "away")}
    mine = {side: (pl.col("_counts") & (pl.col("_home") == (side == "home"))).cast(pl.Int64) for side in after}
    left = pl.when(pl.col("_period") <= 3).then(_REGULATION - pl.col("_t"))
    length = pl.when(pl.col("_period") <= 3).then(pl.lit(float(_PERIOD))).otherwise("ot_period_seconds")
    return plays.select(
        *_EVENT,
        event_seq=pl.int_range(1, pl.len() + 1).over("game_key"),
        source=pl.lit("hockeytech"),
        source_row_key="_rows",
        source_seq="_source",
        source_mask=pl.lit(1 << sources()["hockeytech"]["bit"], dtype=pl.Int64),
        period="_period",
        period_type=pl.when(event == "shootout")
        .then(pl.lit("shootout"))
        .when(pl.col("_period") > 3)
        .then(pl.lit("overtime"))
        .when(pl.col("_period").is_not_null())
        .then(pl.lit("regulation")),
        clock_s=length - pl.col("_elapsed"),
        game_s_remaining=left.cast(pl.Float64),
        game_s_elapsed=pl.col("_t").cast(pl.Float64),
        team_key="_own",
        event_family=event.replace_strict({e: k[0] for e, k in kinds.items()}, default="unknown"),
        event_type=event.replace_strict({e: k[1] for e, k in kinds.items()}, default="unknown"),
        event_subtype=pl.when(event.is_in(["shot", "blocked_shot"]))
        .then(shot_type)
        .when(event == "penalty")
        .then(_penalty_subtype()),
        outcome=pl.when(event.is_in(_SHOTS)).then(outcome),
        points=pl.when(event.is_in(_SHOTS)).then(pl.col("_counts").cast(pl.Int64)),
        scoring_team_key=pl.when("_counts").then("_own"),
        **{f"{side}_score_before": after[side] - mine[side] for side in after},
        **{f"{side}_score_after": after[side] for side in after},
        source_type_text=pl.when("_alone").then(pl.lit("goal")).otherwise(event),
    )


def _on_ice(league: str) -> dict[str, pl.Expr]:
    """The skaters of both sides: those a goal names, else those of the shift chart."""

    def keys(ids: pl.Expr) -> pl.Expr:
        goalie = pl.col("_goalies").list.eval(pl.element().cast(pl.Utf8))
        skaters = ids.list.set_difference(goalie).list.sort()
        return skaters.list.eval(pl.lit(f"hockeytech:{league}:") + pl.element())

    def named(sign: str) -> pl.Expr:
        return pl.concat_list(
            pl.col(f"{sign}_player_{n}_id").cast(pl.Int64).cast(pl.Utf8) for n in _NUMBERS
        ).list.drop_nulls()

    is_named = (named("plus").list.len() + named("minus").list.len()) > 0
    chart = {side: pl.col(f"on_ice_{side}").replace("", None).str.split(",") for side in ("home", "away")}
    at_goal = {
        "home": pl.when("_home").then(named("plus")).otherwise(named("minus")),
        "away": pl.when("_home").then(named("minus")).otherwise(named("plus")),
    }
    charted = chart["home"].is_not_null() | chart["away"].is_not_null()
    return {
        **{
            f"on_ice_{side}": pl.when(is_named).then(keys(at_goal[side])).otherwise(keys(chart[side])) for side in chart
        },
        "on_ice_source": pl.when(is_named).then(pl.lit("goal")).when(charted).then(pl.lit("shifts")),
    }


def _hockey_events(plays: pl.DataFrame, league: str) -> pl.DataFrame:
    x, y = (pl.col(f"{axis}_coord_fixed").cast(pl.Float64) for axis in "xy")
    out = _GOAL_LINE - pl.when("_home").then(x).otherwise(-x)  # from the goal line the team attacks
    is_shot = pl.col("event").is_in(_SHOTS)
    penalty = pl.col("event") == "penalty"
    goalies = pl.concat_list(
        pl.col(c).cast(pl.Int64).filter(pl.col("event") == "goalie_change").unique().implode().over("game_id")
        for c in ("goalie_id", "goalie_out_id")
    )
    return plays.with_columns(_goalies=goalies.list.drop_nulls()).select(
        *_EVENT,
        "skaters_home",
        "skaters_away",
        home_goalie_key=_key(league, "_home_net"),
        away_goalie_key=_key(league, "_away_net"),
        **_on_ice(league),
        x_ft=x,
        y_ft=y,
        shot_distance_ft=pl.when(is_shot).then((out**2 + y**2).sqrt()),
        shot_angle_deg=pl.when(is_shot).then(pl.arctan2(y.abs(), out).degrees()),
        coord_source_frame=pl.when(x.is_not_null()).then(pl.lit("hockeytech_600x300")),
        shot_quality="shot_quality",
        empty_net=pl.col("empty_net") == "1",
        shootout_round=pl.when(pl.col("event") == "shootout").then(
            pl.int_range(1, pl.len() + 1).over("game_id", "event", "_home")
        ),
        penalty_name=pl.when(penalty).then("event_type"),
        penalty_minutes=pl.when(penalty).then(pl.col("penalty_length").cast(pl.Float64, strict=False)),
        is_bench=pl.when(penalty).then(pl.col("player_two_id").is_null()),
    )


def _participants(plays: pl.DataFrame, league: str) -> pl.DataFrame:
    sides = {"own": "_own", "other": "_other", "home": "_home_key", "away": "_away_key"}
    frames = []
    for spec in _ROLES:
        rows = plays.filter(pl.col("event").is_in(spec.events) & pl.col(f"{spec.player}_id").is_not_null())
        if spec.when is not None:
            rows = rows.filter(spec.when)
        first, last = (
            f"{spec.player}_{part}" if spec.player.startswith("goalie") else f"{spec.player}_name_{part}"
            for part in ("first", "last")
        )
        position = pl.lit("G") if spec.player.startswith("goalie") else pl.col(f"{spec.player}_position")
        frames.append(
            rows.select(
                *_EVENT,
                "_source",
                role=pl.lit(spec.role),
                slot=pl.lit(spec.slot, dtype=pl.Int64),
                player_key=_key(league, f"{spec.player}_id"),
                team_key=sides[spec.side],
                position=position.cast(pl.Utf8),
                name_text=pl.concat_str(first, last, separator=" ", ignore_nulls=True).replace("", None),
                source=pl.lit("hockeytech"),
                source_player_id=pl.col(f"{spec.player}_id").cast(pl.Int64).cast(pl.Utf8),
            )
        )
    return pl.concat(frames).sort("game_key", "_source", maintain_order=True).drop("_source")


def _shifts(shifts: pl.DataFrame, games: pl.DataFrame, league: str) -> pl.DataFrame:
    """The chart's shifts in seconds played. An overtime is as long as its first shift says, or the league's."""
    overtime = LEAGUES[league].ot_period_length
    shifts = shifts.with_columns(pl.col("game_id").cast(pl.Int64)).join(
        games.select(pl.col("game_id").cast(pl.Int64), "game_key", "home_team_key", "away_team_key"), on="game_id"
    )
    longest = pl.col("start_s").max().over("game_id", "period")
    length = pl.when((pl.col("period") > 3) & (longest <= overtime)).then(overtime).otherwise(_PERIOD)
    return (
        shifts.sort("game_id", "player_id", "period", pl.col("start_s").neg(), maintain_order=True)
        .with_columns(_length=length)
        .select(
            "game_key",
            team_key=pl.when(pl.col("home") == 1).then("home_team_key").otherwise("away_team_key"),
            player_key=_key(league, "player_id"),
            shift_seq=pl.int_range(1, pl.len() + 1).over("game_id", "player_id"),
            period=pl.col("period").cast(pl.Int64),
            start_s=(pl.col("_length") - pl.col("start_s")).cast(pl.Float64),
            end_s=(pl.col("_length") - pl.col("end_s")).cast(pl.Float64),
            source=pl.lit("hockeytech"),
        )
    )


def hockeytech_record(pbp: pl.DataFrame, league: str, shifts: pl.DataFrame | None = None) -> dict[str, pl.DataFrame]:
    """HockeyTech's rows as the tables of the shared play-by-play record.

    A goal is one event here and two rows in the feed. ``events.source_row_key`` lists the rows of the feed each event
    stands for, so none is lost. The skaters and goalies of a play are replayed from the penalties and the goalie
    changes for the PWHL, AHL, OHL, QMJHL and ECHL, the leagues that replay was checked on, and are null for the others.

    Args:
        pbp: One or more whole games of one league, from its ``{league}_pbp`` or ``load_pwhl_pbp``.
        league: The league's code in :data:`sportsdataverse.hockeytech.LEAGUES`, for example ``"ahl"``.
        shifts: The same games' ``{league}_game_shifts`` or ``load_pwhl_shifts``, where the league has a shift chart.

    Returns:
        dict[str, pl.DataFrame]: ``games``, ``events`` (one row per shot, faceoff, hit, penalty, goalie change or
        timeout), ``event_participants``, ``hockey_events`` (the skaters, the goalies and the place of each event) and,
        with ``shifts``, ``hockey_shifts``. Every id is text that starts with ``hockeytech:{league}:``, because each
        league numbers its own players.

    Raises:
        ValueError: ``league`` is not a HockeyTech league.

    Example:
        Quick start::

            from sportsdataverse.hockeytech._canon_adapt import hockeytech_record
            from sportsdataverse._common.canon_record import make_record, validate_record
            from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
            tables = hockeytech_record(load_pwhl_pbp([2026]), "pwhl", load_pwhl_shifts([2026]))
            record = validate_record(make_record("hockey", tables))
    """
    if league not in LEAGUES:
        raise ValueError(f"{league!r} is not a HockeyTech league; expected one of {sorted(LEAGUES)}")
    plays = _with_keys(_strength(pbp, _one_row_per_goal(pbp), league), league)
    five = _five_a_side(with_clock(plays.drop("_t", "_period", "_home")), LEAGUES[league].ot_period_length)
    games = _games(plays, league, five)
    plays = plays.join(games.select("game_key", "ot_period_seconds"), on="game_key", maintain_order="left")
    record = {
        "games": games.drop("game_id").with_columns(has_lineups=pl.lit(shifts is not None)),
        "events": _events(plays),
        "event_participants": _participants(plays, league),
        "hockey_events": _hockey_events(plays, league),
    }
    if shifts is not None:
        record["hockey_shifts"] = _shifts(shifts, games, league)
    return record
