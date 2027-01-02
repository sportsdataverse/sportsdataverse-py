"""College basketball season products: RPI, a NET-style estimate, bracketology and the season Monte Carlo.

BB-D17. The league-agnostic core behind three daily tables (``wbb`` shims pass
``league="womens"``):

* :func:`season_resume` -- the ``strength_of_schedule`` table: records, SoS, the quad
  résumé, WAB, :func:`rating_percentage_index` and :func:`net_estimate`.
* :func:`season_bracketology` -- the ``bracketology`` table: the as-of projected field and
  seeds, auto-bids, at-large probability and the bubble.
* :func:`simulate_season` -- the ``season_sim`` table: projected W-L, conference standings,
  regular-season and conference-tournament title %, auto-bid / at-large / bid %, and the
  seed distribution, from a seeded Monte Carlo.

Everything reads one normalized ESPN schedule (:func:`normalize_college_schedule`) plus the
team box the ratings engine needs. Division I membership and conferences come from the
schedule itself (:func:`college_teams`), because the women's standings release has gaps.

Sources for the fixed rules (no fitted numbers here):

* **RPI.** ``RPI = 0.25 * WP + 0.50 * OWP + 0.25 * OOWP`` over Division I games only. WP
  weights a home win 0.6, a road win 1.4, a home loss 1.4, a road loss 0.6 and a neutral game
  1.0. OWP is each opponent's unweighted winning percentage with its games against the team
  removed, averaged over the team's games; OOWP is the opponents' OWP, averaged the same way.
  NCAA News, "Misunderstood metric" (2006-12-18), and "Division I women's basketball announces
  RPI revision" (2010-09):
  https://s3.amazonaws.com/ncaanewsarchive/2006/Association-wide/misunderstood-metric---12-18-06-ncaa-news.html
  https://ncaanewsarchive.s3.amazonaws.com/2010-news-stories/september-latest-news/division-i-womens-basketball-announces-rpi-revision.html
  The men's location weights start in 2004-05 (season 2005); the women's in 2011-12 (season
  2012). Earlier seasons weight every game 1.0.
* **Quads** are in ``LEAGUE_CONSTANTS[league].quad_thresholds``
  (:mod:`sportsdataverse.mbb.mbb_prediction_constants`), from the NCAA's selection-criteria
  explainer (2025-03-05). The men's and women's ranges differ.
* **Field.** 68 teams, 76 from 2027 (:func:`tournament_field_size`): every conference-tournament
  champion (the auto-bid) plus the best at-large résumés. The lowest at-large teams and the lowest
  auto-bid teams, four of each in a 68-team field and 12 in a 76-team field, play the opening games
  in pairs, so 64 seed slots fill four per seed line.

Fitted numbers (``tools/fit_preseason_prior.py``, in
:data:`~sportsdataverse.mbb.mbb_prediction_constants.PRESEASON_PRIOR`):

* **Preseason prior** (:func:`season_prior`). The ratings engine shrinks each team toward last
  season's final rating, regressed toward the mean, as if the prior were ``weight`` extra games;
  a program new to Division I starts at a low quantile of last season's Division I AdjEM. One
  game in, a team is no longer rated on that game alone. The NET estimate does not use the prior.
* **Rating noise** (:func:`simulate_season`). The as-of AdjEM is an estimate whose error is
  shared by all of a team's remaining games. Each simulated season draws one AdjEM shift per
  team, ``N(0, rating_sd ** 2 / (games + weight))`` (:func:`rating_shift_sd`), applied to its
  regular-season and conference-tournament games, and shrinks each game's own noise so its
  margin variance stays ``margin_sd ** 2`` (:func:`game_noise_sd`). A game's win chance is
  unchanged on average; a team's season totals get the spread a fixed rating understates. The
  résumé (SoS, the bubble's WAB chances, opponent ranks) keeps the unshifted ratings; the AdjEM
  term of the selection score moves toward the shifted rating by the share of its season a team
  has left to play, so it is the as-of rating once the regular season is over.
"""

from __future__ import annotations

import datetime
import math
import numbers
from collections.abc import Iterable
from typing import Any, Literal, NamedTuple, overload

import numpy as np
import polars as pl
from scipy.stats import norm

from sportsdataverse._common.league_context import MIN_COHORT_TEAMS, attach_ranks, attach_sample_sizes
from sportsdataverse._common.ratings import id_text
from sportsdataverse.errors import InsufficientInputError
from sportsdataverse.mbb.mbb_ncaa_tournament import (
    _OPENING_TEAMS,
    _SEED_LINES,
    TOURNAMENT_ROUNDS,
    _bracket_order,
    _ncaa_tournament_started,
    _round_columns,
    _select_field,
    _tally_seeds,
    _tournament_rounds,
    tournament_field_size,
)
from sportsdataverse.mbb.mbb_net_formula import (
    NET_METHODS,
    NET_FORMULA_FIRST_SEASON,
    NetMethod,
    as_calendar_date,
    net_auto_method,
    net_formula_components,
    net_formula_weight,
)
from sportsdataverse.mbb.mbb_prediction_constants import get_constants

__all__ = [
    "NET_ESTIMATE_WEIGHTS",
    "NET_METHODS",
    "RPI_LOCATION_WEIGHTS",
    "RPI_WEIGHTS",
    "SeasonInputs",
    "college_teams",
    "conference_auto_bids",
    "game_noise_sd",
    "load_season_inputs",
    "net_estimate",
    "normalize_college_schedule",
    "rating_percentage_index",
    "rating_shift_sd",
    "season_bracketology",
    "season_inputs",
    "season_prior",
    "season_resume",
    "simulate_season",
    "split_season",
    "tournament_field_size",
    "with_conf_games",
]

#: RPI component weights: (WP, OWP, OOWP).
RPI_WEIGHTS = (0.25, 0.50, 0.25)
#: WP location weights (NCAA, men's 2004-05+, women's 2011-12+).
RPI_LOCATION_WEIGHTS = {"home_win": 0.6, "road_win": 1.4, "home_loss": 1.4, "road_loss": 0.6, "neutral": 1.0}
_RPI_WEIGHTED_FROM = {"mens": 2005, "womens": 2012}

#: NET-style estimate: the NET's two published halves, an efficiency score and a results
#: score, stood in for by AdjEM and WAB (each z-scored over Division I). The NCAA does not
#: publish its blend. 0.8 / 0.2 maximizes the rank correlation with the men's 2024 final NET
#: (Spearman 0.996, vs 0.991 at 0.5 / 0.5 and 0.994 for AdjEM alone); the women's 2024 NET,
#: not used in the fit, agrees (0.998 at 0.8, vs 0.989 at 0.5). Grid of 0.1 steps over the
#: committed WarrenNolan mirror in tests/fixtures/bb_college_season.
NET_ESTIMATE_WEIGHTS = {"adj_em": 0.8, "wab": 0.2}


#: The normalized schedule every function here reads.
SCHEDULE_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Utf8(),
    "season": pl.Int64(),
    "season_type": pl.Int64(),
    "date": pl.Date(),
    "home_team_id": pl.Utf8(),
    "away_team_id": pl.Utf8(),
    "home_team": pl.Utf8(),
    "away_team": pl.Utf8(),
    "home_conference_id": pl.Utf8(),
    "away_conference_id": pl.Utf8(),
    "home_score": pl.Int64(),
    "away_score": pl.Int64(),
    "neutral_site": pl.Boolean(),
    "conference_competition": pl.Boolean(),
    "type_abbreviation": pl.Utf8(),
    "groups_id": pl.Utf8(),
    "groups_short_name": pl.Utf8(),
    "notes_headline": pl.Utf8(),
    "completed": pl.Boolean(),
}

_MIN_CONF_OPP_GAMES = 10

_TEAMS_SCHEMA = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "team": pl.Utf8,
    "conference_id": pl.Utf8,
    "conference": pl.Utf8,
    "eligible": pl.Boolean,
}


def _sid(c: str) -> pl.Expr:
    return pl.col(c).cast(pl.Int64).cast(pl.Utf8)


def normalize_college_schedule(raw: pl.DataFrame) -> pl.DataFrame:
    """Project an ESPN ``load_mbb_schedule`` / ``load_wbb_schedule`` frame to :data:`SCHEDULE_SCHEMA`.

    Ids become Utf8 (``Int -> Int64 -> Utf8``, so never ``"123.0"``) and a game repeated in
    the release keeps its first row.

    Args:
        raw: The schedule release for one or more seasons.

    Returns:
        One row per game with the :data:`SCHEDULE_SCHEMA` columns, sorted by date.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule
            from sportsdataverse.mbb.mbb_college_season import normalize_college_schedule
            sched = normalize_college_schedule(load_mbb_schedule([2024]))
    """
    return (
        raw.select(
            _sid("game_id").alias("game_id"),
            pl.col("season").cast(pl.Int64),
            pl.col("season_type").cast(pl.Int64),
            pl.col("game_date").cast(pl.Date).alias("date"),
            _sid("home_id").alias("home_team_id"),
            _sid("away_id").alias("away_team_id"),
            pl.col("home_location").cast(pl.Utf8).alias("home_team"),
            pl.col("away_location").cast(pl.Utf8).alias("away_team"),
            _sid("home_conference_id").alias("home_conference_id"),
            _sid("away_conference_id").alias("away_conference_id"),
            pl.col("home_score").cast(pl.Int64),
            pl.col("away_score").cast(pl.Int64),
            pl.col("neutral_site").cast(pl.Boolean),
            pl.col("conference_competition").cast(pl.Boolean),
            pl.col("type_abbreviation").cast(pl.Utf8),
            _sid("groups_id").alias("groups_id"),
            pl.col("groups_short_name").cast(pl.Utf8),
            pl.col("notes_headline").cast(pl.Utf8),
            pl.col("status_type_completed").cast(pl.Boolean).alias("completed"),
        )
        .unique("game_id", keep="first", maintain_order=True)
        .sort("date", "game_id")
    )


def _is_conf_tourney() -> pl.Expr:
    # A conference tournament game is a regular-season-type conference game from Feb 20 on that ESPN types as a
    # tournament or whose note says so. The type alone is wrong both ways: ESPN typed the Big 12, ACC, Atlantic 10,
    # America East and ASUN tournaments "STD" through 2023, and types early-season events between two members of a
    # conference (Players Era, November 2026) "TRNMNT". Some notes name only the round ("... CONFERENCE - FINAL").
    # In every season since 2014, both leagues, the earliest real one is Feb 25 and nothing else after Feb 1 matches.
    kind = pl.col("type_abbreviation").fill_null("")
    note = pl.col("notes_headline").fill_null("")
    named = note.str.contains(r"(?i)tournament|championship|playoffs") | note.str.contains(
        r"(?i)-\s*((quarter|semi)?-?finals?|(1st|2nd|3rd|first|second|third|opening) round)\s*$"
    )
    return (
        (pl.col("date") >= pl.date(pl.col("season").cast(pl.Int32), 2, 20))
        & (pl.col("season_type") == 2)
        & (pl.col("conference_competition") == True)  # noqa: E712
        & ((kind == "TRNMNT") | named)
    )


def college_teams(schedule: pl.DataFrame, ineligible: Iterable[str] = ()) -> pl.DataFrame:
    """Division I teams and their conferences, read off the schedule.

    A team is Division I when ESPN gives it a conference id. The id is the team's own most
    common ``*_conference_id``; else the most common ``groups_id`` of its conference games;
    else, when ESPN strips every conference field (Dayton in the 2024 women's release), the
    conference it played 10 or more games against. Independents keep their id with a null
    ``conference`` name and get no auto-bid.

    Args:
        schedule: A :func:`normalize_college_schedule` frame.
        ineligible: Team ids barred from the NCAA tournament that season (programs
            reclassifying to Division I, postseason bans). They count in every rating and
            résumé but get no bid; ESPN does not flag them, so the caller lists them.

    Returns:
        One row per Division I ``(season, team_id)``: ``season, team_id, team,
        conference_id, conference, eligible``.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import college_teams
            teams = college_teams(sched)
    """
    sides = [
        schedule.select(
            "season",
            pl.col(f"{s}_team_id").alias("team_id"),
            pl.col(f"{s}_team").alias("team"),
            pl.col(f"{s}_conference_id").alias("own"),
            pl.when(pl.col("conference_competition") == True)  # noqa: E712
            .then(pl.col("groups_id"))
            .alias("grp"),
            pl.col(f"{o}_conference_id").alias("opp"),
        )
        for s, o in (("home", "away"), ("away", "home"))
    ]
    first_mode = lambda c: pl.col(c).drop_nulls().mode().sort().first()  # noqa: E731
    # last resort: a team ESPN strips of every conference field (Dayton, 2024 women) but that
    # played a conference schedule -- _MIN_CONF_OPP_GAMES or more games against one conference
    opp = (
        pl.concat(sides)
        .drop_nulls("opp")
        .group_by("season", "team_id", "opp")
        .len()
        .filter(pl.col("len") >= _MIN_CONF_OPP_GAMES)
        .sort("len", "opp", descending=[True, False])
        .group_by("season", "team_id", maintain_order=True)
        .agg(pl.col("opp").first())
    )
    per = (
        pl.concat(sides)
        .group_by("season", "team_id")
        .agg(first_mode("team").alias("team"), first_mode("own").alias("own"), first_mode("grp").alias("grp"))
        .join(opp, on=["season", "team_id"], how="left", validate="1:1")
        .with_columns(pl.coalesce("own", "grp", "opp").alias("conference_id"))
        .filter(pl.col("conference_id").is_not_null())
    )
    names = (
        schedule.filter(pl.col("conference_competition") == True)  # noqa: E712
        .group_by("season", pl.col("groups_id").alias("conference_id"))
        .agg(first_mode("groups_short_name").alias("conference"))
    )
    assert per.schema["conference_id"] == names.schema["conference_id"]
    return (
        per.join(names, on=["season", "conference_id"], how="left", validate="m:1")
        .with_columns(~pl.col("team_id").is_in(sorted(set(ineligible))).alias("eligible"))
        .select(list(_TEAMS_SCHEMA))
        .cast(_TEAMS_SCHEMA)
        .sort("season", "team_id")
    )


def _division_one_ids(raw: pl.DataFrame) -> pl.DataFrame:
    """The Division I ``(season, team_id)`` pairs of a raw ``load_{mbb,wbb}_schedule`` frame, ids Int64.

    :func:`college_teams` on the release rows, for callers that join on the release's integer ids.
    """
    return college_teams(normalize_college_schedule(raw)).select("season", pl.col("team_id").cast(pl.Int64))


def _has_result(schedule: pl.DataFrame) -> pl.Expr:
    """Pre-filtered result tables may omit the completion flag, but still need both scores."""
    scored = pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null()
    return scored & pl.col("completed").fill_null(False) if "completed" in schedule.columns else scored


def split_season(schedule: pl.DataFrame, as_of_date: datetime.date | None = None) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Split a season into the games played before ``as_of_date`` and the ones left to simulate.

    Args:
        schedule: A :func:`normalize_college_schedule` frame.
        as_of_date: Games strictly before this date count as played. ``None`` takes every
            completed game.

    Returns:
        ``(played, remaining)``. ``played`` is every completed game with both scores.
        ``remaining`` is the regular-season games (``season_type == 2``) not yet played,
        without the conference tournaments, which :func:`simulate_season` draws itself, and
        without the postseason.

    Example:
        Quick start::

            import datetime
            from sportsdataverse.mbb.mbb_college_season import split_season
            played, remaining = split_season(sched, datetime.date(2024, 2, 1))
    """
    done = _has_result(schedule)
    if as_of_date is not None:
        done = done & (pl.col("date") < as_of_date)
    played = schedule.filter(done)
    remaining = schedule.filter(~done.fill_null(False) & (pl.col("season_type") == 2) & ~_is_conf_tourney())
    if as_of_date is not None:
        remaining = remaining.filter(pl.col("date") >= as_of_date)
    return played, remaining


def _long(results: pl.DataFrame) -> pl.DataFrame:
    """Two rows per game: the team, its opponent, the venue and the result."""
    out = []
    for s, o in (("home", "away"), ("away", "home")):
        out.append(
            results.select(
                "game_id",
                "season",
                pl.col(f"{s}_team_id").alias("team_id"),
                pl.col(f"{o}_team_id").alias("opp_team_id"),
                pl.when(pl.col("neutral_site").eq(True)).then(pl.lit("neutral")).otherwise(pl.lit(s)).alias("venue"),
                (pl.col(f"{s}_score") > pl.col(f"{o}_score")).alias("won"),
                pl.col("conf_game") if "conf_game" in results.columns else pl.lit(False).alias("conf_game"),
            )
        )
    return pl.concat(out)


def with_conf_games(games: pl.DataFrame, teams: pl.DataFrame) -> pl.DataFrame:
    """Add ``conf_game``: a regular-season conference game, the standings' denominator.

    Both teams are in the same conference (as :func:`college_teams` assigns them), the game is
    not a tournament (conference tournaments and multi-team events are ``TRNMNT``), and ESPN
    flags it a conference game -- or cannot, because it left a side's conference id null.

    Args:
        games: Games with the :data:`SCHEDULE_SCHEMA` columns.
        teams: The Division I teams (:func:`college_teams`).

    Returns:
        ``games`` with a Boolean ``conf_game``.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import with_conf_games
            games = with_conf_games(played, teams)
    """
    assert games.schema["home_team_id"] == teams.schema["team_id"]
    conf = teams.filter(pl.col("conference").is_not_null()).select("season", "team_id", "conference_id")
    out = games.join(
        conf.rename({"team_id": "home_team_id", "conference_id": "_hc"}), on=["season", "home_team_id"], how="left"
    ).join(conf.rename({"team_id": "away_team_id", "conference_id": "_ac"}), on=["season", "away_team_id"], how="left")
    flagged = (
        (pl.col("conference_competition") == True)
        | pl.col("home_conference_id").is_null()
        | pl.col(  # noqa: E712
            "away_conference_id"
        ).is_null()
    )
    return out.with_columns(
        ((pl.col("_hc") == pl.col("_ac")) & (pl.col("type_abbreviation") != "TRNMNT") & flagged)
        .fill_null(False)
        .alias("conf_game")
    ).drop("_hc", "_ac")


def _d1_games(results: pl.DataFrame, teams: pl.DataFrame) -> pl.DataFrame:
    assert results.schema["home_team_id"] == teams.schema["team_id"] == pl.Utf8
    d1 = teams.get_column("team_id").implode()
    return results.filter(pl.col("home_team_id").is_in(d1) & pl.col("away_team_id").is_in(d1))


_RPI_SCHEMA = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "rpi_games": pl.Int64,
    "rpi_wp": pl.Float64,
    "rpi_owp": pl.Float64,
    "rpi_oowp": pl.Float64,
    "rpi": pl.Float64,
}


def rating_percentage_index(results: pl.DataFrame, teams: pl.DataFrame, *, league: str = "mens") -> pl.DataFrame:
    """The NCAA Rating Percentage Index over Division I games.

    ``RPI = 0.25 * WP + 0.50 * OWP + 0.25 * OOWP`` (NCAA, see the module docstring for the
    sources). WP is location weighted from the league's first weighted season (men's 2005,
    women's 2012): a home win counts 0.6, a road win 1.4, a home loss 1.4, a road loss 0.6, a
    neutral game 1.0. OWP is each opponent's unweighted winning percentage without its games
    against the team, averaged over the team's games (an opponent met twice counts twice);
    OOWP averages the opponents' OWP the same way. Games against non-Division I teams are left
    out of every term.

    Args:
        results: Played games (:func:`split_season`).
        teams: The Division I teams (:func:`college_teams`).
        league: ``"mens"`` or ``"womens"`` (sets the first location-weighted season).

    Returns:
        One row per Division I team with a Division I game: ``season, team_id, rpi_games,
        rpi_wp, rpi_owp, rpi_oowp, rpi``.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import rating_percentage_index
            rpi = rating_percentage_index(played, teams)
    """
    games = _long(_d1_games(results, teams))
    if games.height == 0:
        return pl.DataFrame(schema=_RPI_SCHEMA)
    lw = RPI_LOCATION_WEIGHTS
    weighted = pl.col("season") >= _RPI_WEIGHTED_FROM[league]
    w = (
        pl.when(~weighted | (pl.col("venue") == "neutral"))
        .then(lw["neutral"])
        .when(pl.col("won") & (pl.col("venue") == "home"))
        .then(lw["home_win"])
        .when(pl.col("won"))
        .then(lw["road_win"])
        .when(pl.col("venue") == "home")
        .then(lw["home_loss"])
        .otherwise(lw["road_loss"])
    )
    games = games.with_columns(w.alias("w"), pl.col("won").cast(pl.Float64).alias("win"))
    keys = ["season", "team_id"]
    tot = games.group_by(keys).agg(pl.col("win").sum().alias("tw"), pl.len().cast(pl.Float64).alias("tg"))
    h2h = games.group_by("season", "team_id", "opp_team_id").agg(
        pl.col("win").sum().alias("hw"), pl.len().cast(pl.Float64).alias("hg")
    )
    # each opponent's record without its games against this team
    opp = (
        games.join(tot.rename({"team_id": "opp_team_id"}), on=["season", "opp_team_id"], how="left", validate="m:1")
        .join(
            h2h.rename({"team_id": "opp_team_id", "opp_team_id": "team_id"}),
            on=["season", "team_id", "opp_team_id"],
            how="left",
            validate="m:1",
        )
        .with_columns(
            pl.when(pl.col("tg") > pl.col("hg"))
            .then((pl.col("tw") - pl.col("hw")) / (pl.col("tg") - pl.col("hg")))
            .alias("opp_wp_ex")
        )
    )
    base = opp.group_by(keys).agg(
        pl.len().cast(pl.Int64).alias("rpi_games"),
        ((pl.col("w") * pl.col("win")).sum() / pl.col("w").sum()).alias("rpi_wp"),
        pl.col("opp_wp_ex").mean().alias("rpi_owp"),
    )
    oowp = (
        games.select("season", "team_id", "opp_team_id")
        .join(
            base.select("season", pl.col("team_id").alias("opp_team_id"), pl.col("rpi_owp").alias("opp_owp")),
            on=["season", "opp_team_id"],
            how="left",
            validate="m:1",
        )
        .group_by(keys)
        .agg(pl.col("opp_owp").mean().alias("rpi_oowp"))
    )
    a, b, c = RPI_WEIGHTS
    return (
        base.join(oowp, on=keys, how="left", validate="1:1")
        .with_columns((a * pl.col("rpi_wp") + b * pl.col("rpi_owp") + c * pl.col("rpi_oowp")).alias("rpi"))
        .select(list(_RPI_SCHEMA))
        .sort("season", "rpi", descending=[False, True], nulls_last=True)
    )


def _z(c: str) -> pl.Expr:
    return (pl.col(c) - pl.col(c).mean().over("season")) / pl.col(c).std().over("season")


_NET_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "team_id": pl.Utf8(),
    "net_estimate": pl.Float64(),
    "net_method": pl.Utf8(),
    "net_weight": pl.Float64(),
    "net_weight_source": pl.Utf8(),  # "bundled", "carried_forward" or "explicit"; null for the blend
    "net_efficiency": pl.Float64(),
    "net_value": pl.Float64(),
    "net_games": pl.Int64(),
    "net_box_games": pl.Int64(),
}


def _blend_expr() -> pl.Expr:
    return sum(wt * _z(c) for c, wt in NET_ESTIMATE_WEIGHTS.items()).cast(pl.Float64).alias("net_estimate")


def _check_net_options(net_method: str, net_weight: float | None) -> None:
    """Refuse an unknown method or a weight the method would ignore, before anything is read or fitted."""
    if net_method not in NET_METHODS:
        raise ValueError(f"net_method must be one of {list(NET_METHODS)}, got {net_method!r}")
    if net_weight is None:
        return
    if net_method == "blend":
        raise ValueError(
            "net_weight is the formula's weight and the blend has none: drop it, or pass net_method='formula' "
            "(or 'auto', which uses it from the day it switches to the formula)"
        )
    if (
        isinstance(net_weight, bool)
        or not isinstance(net_weight, numbers.Real)
        or not math.isfinite(net_weight)
        or net_weight <= 0
    ):
        raise ValueError(f"net_weight must be a positive number, got {net_weight!r}")


@overload
def net_estimate(*, net_method: Literal["auto", "blend"] = ...) -> pl.Expr: ...
@overload
def net_estimate(
    results: pl.DataFrame,
    team_box: pl.DataFrame,
    teams: pl.DataFrame,
    *,
    league: str = ...,
    net_method: NetMethod = ...,
    net_weight: float | None = ...,
    as_of_date: datetime.date | None = ...,
    prior: pl.DataFrame | None = ...,
) -> pl.DataFrame: ...
def net_estimate(
    results: pl.DataFrame | None = None,
    team_box: pl.DataFrame | None = None,
    teams: pl.DataFrame | None = None,
    *,
    league: str = "mens",
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
    as_of_date: datetime.date | None = None,
    prior: pl.DataFrame | None = None,
) -> pl.Expr | pl.DataFrame:
    """The estimate of the NCAA's NET ranking, by either of two methods.

    Called with the three frames it returns the estimate for every Division I team::

        net = net_estimate(played, team_box, teams)                          # net_method="auto"
        net = net_estimate(played, team_box, teams, net_method="formula")    # the NCAA's own arithmetic
        net = net_estimate(played, team_box, teams, net_method="blend")      # the early-season estimate

    * ``"formula"`` rebuilds the NET's two parts from results and box scores, adjusted net
      efficiency and the Team Value Index, and adds them with the season's weight
      (:mod:`sportsdataverse.mbb.mbb_net_formula`). On the released ESPN data it puts between a
      half and two thirds of the teams on their exact official rank (a third in the week of the
      season's first ranking) and 87 to 99 in 100 within two places; the average miss is 0.2 to
      1.3 places.
    * ``"blend"`` is ``0.8 * z(adj_em) + 0.2 * z(wab)`` (:data:`NET_ESTIMATE_WEIGHTS`), both rated
      without the preseason prior. It is what this function returned before the formula
      existed. It misses the official rank by five to seven places on average at the end of a
      season and by 12 to 20 in early December.
    * ``"auto"`` (default) is the blend before December 1 of the season and the formula from
      December 1 on, once teams average four Division I results
      (:func:`~sportsdataverse.mbb.mbb_net_formula.net_auto_method` is the whole rule). Men's
      seasons before 2024 and women's before 2021, which the formula was not checked on, are
      always the blend. The NCAA publishes no ranking before December, so there is nothing to
      check either method against until then.

    An explicit method is always honored on any date, and one that cannot run raises. ``"auto"``
    does not fall back either: once it has switched to the formula, a day the formula cannot
    run raises instead of returning the blend, so a daily table never flips back and forth.

    The switch is a visible step, not a blend of the two: the day ``"auto"`` changes method a
    team moves 15 places on average (2026-27 men: median 11, and 112 of 365 teams by 20 or
    more), against two or three places between ordinary days. ``net_method`` on every row says
    which method made it, and the two methods' ``net_estimate`` values are on different scales:
    compare ranks across the switch, not values.

    Called with no frames it returns the blend as an expression, as it always has, for a
    frame that already has ``adj_em`` and ``wab``. The expression carries no ``net_method``.

    Args:
        results: Played games (:func:`split_season`).
        team_box: The ESPN team box for the season.
        teams: The Division I teams (:func:`college_teams`).
        league: ``"mens"`` or ``"womens"``. It picks the weight and the first checked season;
            it is not checked against the frames.
        net_method: ``"auto"``, ``"blend"`` or ``"formula"``.
        net_weight: Your own weight on the Team Value Index, in place of the bundled one
            (:func:`~sportsdataverse.mbb.mbb_net_formula.fit_net_formula_weight` fits one from an
            official ranking). One season at a time. With ``"auto"`` it is used from the day the
            formula is; with ``"blend"`` it is refused.
        as_of_date: The date of the table, which ``"auto"`` compares with December 1. ``None``
            uses the day after the last played game. It does not filter ``results``.
        prior: A preseason prior (:func:`season_prior`). The blend rates a team with no box
            score yet by it; the formula never uses one.

    Returns:
        With frames: one row per team in ``teams``, best first, with ``season``, ``team_id``,
        ``net_estimate`` (higher is better; the formula's is z-scored within the season),
        ``net_method`` (the method used: ``"blend"`` or ``"formula"``, never ``"auto"``) and,
        for the formula, ``net_weight``, ``net_weight_source`` (``"bundled"``,
        ``"carried_forward"`` or ``"explicit"``), ``net_efficiency``, ``net_value``, ``net_games``
        and ``net_box_games``. ``net_estimate`` is null for a team the method cannot rate: no
        Division I result, or (formula) results but no usable box score. With no frames: a
        Float64 expression named ``net_estimate``.

    Raises:
        TypeError: If options other than ``net_method`` ``"auto"`` or ``"blend"`` are passed
            without the three frames.
        ValueError: For an unknown ``net_method``, a ``net_weight`` with ``"blend"`` or with
            several seasons, or the formula asked for a season with no weight to use.
        InsufficientInputError: If the formula is asked for (or picked by ``"auto"``) and
            cannot run: no decided Division I game, a box score column missing, or fewer than
            90% of the Division I results with a usable box score.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import net_estimate
            net = net_estimate(played, team_box, teams)
            net.select("net_method", "net_weight").unique()   # which method, and the formula's weight
            frame.with_columns(net_estimate())                # the blend expression, unchanged
    """
    if results is None and team_box is None and teams is None:
        if net_method == "formula":
            raise TypeError(
                "net_estimate() without frames is the blend expression: the formula needs results, team_box and teams"
            )
        _check_net_options(net_method, None)
        if league != "mens" or net_weight is not None or as_of_date is not None or prior is not None:
            raise TypeError(
                "net_estimate() without frames returns the blend expression and takes no other option: "
                "pass results, team_box and teams to choose a method"
            )
        return _blend_expr()
    if results is None or team_box is None or teams is None:
        raise TypeError("net_estimate needs results, team_box and teams together")
    _check_net_options(net_method, net_weight)
    from sportsdataverse.mbb.mbb_team_ratings import raw_game_efficiency

    results = results.filter(_has_result(results))
    d1 = _d1_games(results, teams)

    def rate(p: pl.DataFrame | None) -> pl.DataFrame:
        return _rated_teams(raw_game_efficiency(results, team_box), teams, league, p)

    net, stamp = _net_frame(
        results,
        team_box,
        teams,
        d1,
        league=league,
        net_method=net_method,
        net_weight=net_weight,
        as_of_date=as_of_date,
        blend_ratings=lambda: (rate(prior) if prior is not None else None, rate(None)),
    )
    keys = ["season", "team_id"]
    said = stamp.columns[1:]  # the method and weight of the season, on every row: also a team with no estimate
    return (
        teams.select(pl.col("season").cast(pl.Int64), id_text(teams, "team_id"))
        .unique(keys)
        .join(net.drop(said), on=keys, how="left", validate="1:1")
        .join(stamp, on="season", how="left", validate="m:1")
        .select(list(_NET_SCHEMA))
        .sort("season", "net_estimate", "team_id", descending=[False, True, False], nulls_last=True)
    )


def _with_net_method(resume: pl.DataFrame) -> pl.DataFrame:
    """``resume`` with a ``net_method`` column: null (not recorded) for one built before the column existed."""
    if "net_method" in resume.columns:
        return resume
    return resume.with_columns(pl.lit(None, dtype=pl.Utf8).alias("net_method"))


def _rated_teams(eff: pl.DataFrame, teams: pl.DataFrame, league: str, prior: pl.DataFrame | None) -> pl.DataFrame:
    """Opponent-adjusted ratings of the Division I teams, with the preseason prior at its fitted weight or without one."""
    from sportsdataverse.mbb.mbb_prediction_constants import PRESEASON_PRIOR
    from sportsdataverse.mbb.mbb_team_ratings import adjust_efficiency

    return adjust_efficiency(eff, league=league, prior=prior, prior_weight=PRESEASON_PRIOR[league].weight).join(
        teams.select("season", "team_id"), on=["season", "team_id"], how="semi"
    )


def _net_frame(
    results: pl.DataFrame,
    team_box: pl.DataFrame,
    teams: pl.DataFrame,
    d1: pl.DataFrame,
    *,
    league: str,
    net_method: str,
    net_weight: float | None,
    as_of_date: datetime.date | None,
    blend_ratings: Any,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The NET estimate per team (:data:`_NET_SCHEMA`) and the method and weight used per season.

    ``blend_ratings()`` returns ``(ratings with the prior or None, ratings without it)`` and is
    only called when a season uses the blend, which needs that second rating pass.
    """
    from sportsdataverse.mbb.mbb_strength_of_schedule import strength_of_schedule

    _check_net_options(net_method, net_weight)
    keys = ["season", "team_id"]
    seasons = sorted(teams.get_column("season").unique().to_list())
    if net_weight is not None and len(seasons) > 1:
        raise ValueError("net_weight belongs to one season: pass one season at a time with it")
    if net_method == "formula" and not seasons:
        raise InsufficientInputError("the NET formula needs at least one decided Division I game")
    stamp_day = None if as_of_date is None else as_calendar_date(as_of_date)
    n_teams = dict(teams.group_by("season").len().iter_rows())
    per = d1.group_by("season").agg(pl.len().alias("n"), pl.col("date").max().alias("last")) if d1.height else None
    n_games = {} if per is None else dict(per.select("season", "n").iter_rows())
    last = {} if per is None else dict(per.select("season", "last").iter_rows())
    chosen: dict[int, str] = {}
    for s in seasons:
        if net_method != "auto":
            chosen[s] = net_method
            continue
        # without a date the table is dated the day after its last game, as split_season counts games
        day = stamp_day if stamp_day is not None else (last[s] + datetime.timedelta(days=1) if last.get(s) else None)
        chosen[s] = (
            "blend"  # nothing played: there is nothing for the formula to read
            if day is None or not n_games.get(s)
            else net_auto_method(s, day, league=league, games_per_team=2.0 * n_games[s] / n_teams[s])
        )
    weights: dict[int, tuple[float, str]] = {}
    for s in seasons:  # before any fit: a season without a weight fails here, not after the work
        if chosen[s] == "formula":
            weights[s] = (
                (float(net_weight), "explicit") if net_weight is not None else net_formula_weight(s, league=league)
            )
    frames = []
    blend_seasons = [s for s in seasons if chosen[s] == "blend"]
    if blend_seasons or not seasons:
        ratings, net_ratings = blend_ratings()
        if ratings is not None:  # a team with no box score yet is rated by the prior alone: the blend keeps it
            net_ratings = pl.concat([net_ratings, ratings.join(net_ratings, on=keys, how="anti")])
        pre = strength_of_schedule(
            d1,
            net_ratings.with_columns(pl.col("adj_em").rank("ordinal", descending=True).over("season").alias("rank")),
            league=league,
        )
        blend = (
            net_ratings.select("season", "team_id", "adj_em")
            .join(pre.select("season", "team_id", "wab"), on=keys, how="inner", validate="1:1")
            .with_columns(_blend_expr())
        )
        if len(blend_seasons) != len(seasons):
            blend = blend.filter(pl.col("season").is_in(blend_seasons))
        frames.append(blend.select(*keys, "net_estimate", pl.lit("blend").alias("net_method")))
    formula_seasons = [s for s in seasons if chosen[s] == "formula"]
    if formula_seasons:
        one = len(formula_seasons) == len(seasons)
        try:
            parts = net_formula_components(
                results if one else results.filter(pl.col("season").is_in(formula_seasons)),
                team_box,
                teams if one else teams.filter(pl.col("season").is_in(formula_seasons)),
            )
        except InsufficientInputError as err:
            if net_method != "auto":
                raise
            # say who chose: the caller asked for "auto", and a bare "the formula needs ..." would read as a bug
            raise InsufficientInputError(
                f"net_method='auto' uses the NET formula for season(s) {formula_seasons} on this date, and it cannot "
                f"run: {err} 'auto' does not fall back to the blend once a season has switched, so a daily table "
                "never flips between the two; pass net_method='blend' to ask for the blend."
            ) from err
        used = pl.DataFrame(
            {
                "season": formula_seasons,
                "net_weight": [weights[s][0] for s in formula_seasons],
                "net_weight_source": [weights[s][1] for s in formula_seasons],
            },
            schema={"season": pl.Int64, "net_weight": pl.Float64, "net_weight_source": pl.Utf8},
        )
        frames.append(
            parts.join(used, on="season", how="left", validate="m:1")
            .with_columns((pl.col("net_efficiency") + pl.col("net_weight") * pl.col("net_value")).alias("_raw"))
            .with_columns(_z("_raw").cast(pl.Float64).alias("net_estimate"), pl.lit("formula").alias("net_method"))
            .drop("_raw")
        )
    net = pl.concat(frames, how="diagonal")
    net = net.select(
        [(pl.col(c) if c in net.columns else pl.lit(None)).cast(t).alias(c) for c, t in _NET_SCHEMA.items()]
    )
    stamp = pl.DataFrame(
        {
            "season": seasons,
            "net_method": [chosen[s] for s in seasons],
            "net_weight": [weights[s][0] if s in weights else None for s in seasons],
            "net_weight_source": [weights[s][1] if s in weights else None for s in seasons],
        },
        schema={"season": pl.Int64, "net_method": pl.Utf8, "net_weight": pl.Float64, "net_weight_source": pl.Utf8},
    )
    return net, stamp


def _records(results: pl.DataFrame, teams: pl.DataFrame) -> pl.DataFrame:
    """W-L overall (every opponent) and in conference games, per Division I team."""
    long = _long(with_conf_games(results, teams)).join(
        teams.select("season", "team_id"), on=["season", "team_id"], how="semi"
    )
    return long.group_by("season", "team_id").agg(
        pl.col("won").sum().cast(pl.Int64).alias("wins"),
        (~pl.col("won")).sum().cast(pl.Int64).alias("losses"),
        (pl.col("won") & pl.col("conf_game")).sum().cast(pl.Int64).alias("conf_wins"),
        (~pl.col("won") & pl.col("conf_game")).sum().cast(pl.Int64).alias("conf_losses"),
    )


RESUME_RANKED = ("adj_em", "sos", "wab", "rpi", "net_estimate")


def season_resume(
    results: pl.DataFrame,
    team_box: pl.DataFrame,
    teams: pl.DataFrame,
    *,
    league: str = "mens",
    as_of_date: datetime.date | None = None,
    prior: pl.DataFrame | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
) -> pl.DataFrame:
    """The ``strength_of_schedule`` table: records, ratings, SoS, quads, WAB, RPI and the NET estimate.

    The ratings come from :mod:`sportsdataverse.mbb.mbb_team_ratings` (every played game),
    shrunk toward ``prior`` when one is given (:func:`season_prior`). The NET estimate never uses
    the prior, as the real NET has none: the formula reads this season's games alone, and the blend's
    AdjEM and WAB are rated without it (a team with no box score yet keeps its prior), so with a
    prior they differ from ``adj_em``. ``net_method`` picks the estimate (:func:`net_estimate`).
    SoS, WAB and the quads come from
    :func:`~sportsdataverse.mbb.mbb_strength_of_schedule.strength_of_schedule` over Division I
    games, with the opponent ranked by :func:`net_estimate` as the NCAA ranks by NET.

    Args:
        results: Played games (:func:`split_season`).
        team_box: The ESPN team box (``load_mbb_team_boxscore``) for the season.
        teams: The Division I teams (:func:`college_teams`).
        league: ``"mens"`` or ``"womens"``.
        as_of_date: Stamped on every row (null when ``None``), and the date ``net_method="auto"``
            compares with December 1 (``None``: the day after the last played game). It does not
            filter ``results``: a full season stamped with a November date is a blend table.
        prior: A preseason prior (:func:`season_prior`); ``None`` rates on this season's games
            alone.
        net_method: How the NET estimate (and so the quads) is made. ``"auto"`` (default) uses
            the early-season blend before December 1 of the season and the NCAA's formula from
            December 1 on; men's seasons before 2024 and women's before 2021 always use the
            blend. ``"blend"`` or ``"formula"`` forces one on any date and raises if it cannot
            run. ``"blend"`` gives the numbers this function returned before the formula
            existed. See :func:`net_estimate`.
        net_weight: Your own weight for the formula, in place of the bundled one
            (:func:`net_estimate`); one season at a time, refused with ``"blend"``.

    Returns:
        One row per Division I team, ordered by ``net_estimate_rank``. The ``_rank`` /
        ``_pct`` columns follow BB-D2's grammar (1 is best, average ties, within the season);
        ``_n`` is the Division I games behind the number (all games for ``adj_em``).
        ``net_method`` names the method behind ``net_estimate`` on every row (``"blend"`` or
        ``"formula"``, never ``"auto"``), ``net_weight`` the formula's weight and
        ``net_weight_source`` where it came from (``"bundled"``, ``"carried_forward"`` for a season
        not yet checked against an official ranking, or ``"explicit"``); both are null for the blend.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import season_resume
            resume = season_resume(played, team_box, teams)
    """
    from sportsdataverse.mbb.mbb_strength_of_schedule import strength_of_schedule
    from sportsdataverse.mbb.mbb_team_ratings import raw_game_efficiency

    _check_net_options(net_method, net_weight)
    results = results.filter(_has_result(results))
    eff, d1 = raw_game_efficiency(results, team_box), _d1_games(results, teams)

    def rate(p: pl.DataFrame | None) -> pl.DataFrame:
        return _rated_teams(eff, teams, league, p).with_columns(_z("adj_em").alias("adj_em_z"))

    ratings = rate(prior)
    # the NET has no preseason prior: the blend's half is rated on this season alone, and only when
    # a season uses the blend (the formula needs no second rating pass)
    net, stamp = _net_frame(
        results,
        team_box,
        teams,
        d1,
        league=league,
        net_method=net_method,
        net_weight=net_weight,
        as_of_date=as_of_date,
        blend_ratings=lambda: (ratings, rate(None)),
    )
    net = attach_ranks(net, ["net_estimate"], min_cohort=MIN_COHORT_TEAMS)
    sos = strength_of_schedule(
        d1,
        ratings.join(
            net.select("season", "team_id", pl.col("net_estimate_rank").alias("rank")), on=["season", "team_id"]
        ),
        league=league,
    ).drop("sos_rank")
    rpi = rating_percentage_index(results, teams, league=league)
    keys = ["season", "team_id"]
    out = (
        teams.join(_records(results, teams), on=keys, how="left", validate="1:1")
        .join(
            ratings.select(*keys, "adj_o", "adj_d", "adj_em", "adj_em_z", "games"), on=keys, how="left", validate="1:1"
        )
        .join(sos, on=keys, how="left", validate="1:1")
        .join(rpi, on=keys, how="left", validate="1:1")
        .join(net.select(*keys, "net_estimate"), on=keys, how="left", validate="1:1")
        .join(stamp, on="season", how="left", validate="m:1")
        .with_columns(pl.col("wins", "losses", "conf_wins", "conf_losses", "rpi_games").fill_null(0))
    )
    out = attach_ranks(out, list(RESUME_RANKED), min_cohort=MIN_COHORT_TEAMS)
    out = attach_sample_sizes(
        out,
        {
            "adj_em": pl.col("games"),
            "sos": pl.col("rpi_games"),
            "wab": pl.col("rpi_games"),
            "rpi": pl.col("rpi_games"),
            "net_estimate": pl.col("rpi_games"),
        },
    )
    return (
        out.with_columns(pl.lit(as_of_date, dtype=pl.Date).alias("as_of_date"))
        .select(list(RESUME_SCHEMA))
        .sort("season", "net_estimate_rank", nulls_last=True)
    )


RESUME_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "as_of_date": pl.Date(),
    "team_id": pl.Utf8(),
    "team": pl.Utf8(),
    "conference_id": pl.Utf8(),
    "conference": pl.Utf8(),
    "eligible": pl.Boolean(),
    "wins": pl.Int64(),
    "losses": pl.Int64(),
    "conf_wins": pl.Int64(),
    "conf_losses": pl.Int64(),
    "games": pl.Int64(),
    "adj_o": pl.Float64(),
    "adj_d": pl.Float64(),
    "adj_em": pl.Float64(),
    "adj_em_z": pl.Float64(),
    "sos": pl.Float64(),
    "wab": pl.Float64(),
    **{f"quad{q}_{r}": pl.Int64() for q in (1, 2, 3, 4) for r in ("w", "l")},
    "quality_wins": pl.Int64(),
    "rpi_games": pl.Int64(),
    "rpi_wp": pl.Float64(),
    "rpi_owp": pl.Float64(),
    "rpi_oowp": pl.Float64(),
    "rpi": pl.Float64(),
    "net_estimate": pl.Float64(),
    **{f"{m}_{s}": (pl.Int64() if s == "n" else pl.Float64()) for m in RESUME_RANKED for s in ("rank", "pct", "n")},
    "net_method": pl.Utf8(),  # appended 2027-01: which method made net_estimate ("blend" or "formula")
    "net_weight": pl.Float64(),  # the formula's weight on the Team Value Index; null for the blend
    "net_weight_source": pl.Utf8(),  # "bundled", "carried_forward" (unchecked) or "explicit"; null for the blend
}


def _final_played() -> pl.Expr:
    return pl.col("notes_headline").str.contains(r"(?i)-\s*final\s*$")


def conference_auto_bids(results: pl.DataFrame, teams: pl.DataFrame, resume: pl.DataFrame) -> pl.DataFrame:
    """One auto-bid team per conference, as of the played games.

    The auto-bid goes to the conference-tournament champion: the winner of the conference's
    last tournament game, once that game's ESPN note ends in "Final" -- or the runner-up when
    the champion is ineligible (Southern Indiana won the 2024 women's OVC final; UT Martin took
    the bid), and the eligible member with the best conference record when both finalists are.
    The ASUN and WAC give it to the regular-season leader instead (Bellarmine 2022, California
    Baptist women 2021); that rule is not modeled. Before the final the projected auto-bid is the conference leader among eligible
    teams still alive in the tournament (no tournament loss): best conference winning
    percentage, ties to the higher ``net_estimate``. Independents get none.

    Args:
        results: Played games (:func:`split_season`).
        teams: The Division I teams (:func:`college_teams`, with ``eligible``).
        resume: :func:`season_resume` (``conf_wins``, ``conf_losses``, ``net_estimate``).

    Returns:
        ``season, conference_id, team_id, champion`` -- ``champion`` is True when the final has
        been played.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import conference_auto_bids
            bids = conference_auto_bids(played, teams, resume)
    """
    status = _conference_status(results, teams)
    lead = (
        resume.join(
            status.select("season", "conference_id", "alive", "winner_id"), on=["season", "conference_id"], how="inner"
        )
        .filter(
            (pl.col("alive").list.contains(pl.col("team_id")) | pl.col("winner_id").is_not_null())
            & (pl.col("eligible") == True)  # noqa: E712
        )
        .with_columns(
            (pl.col("conf_wins") / pl.max_horizontal(pl.col("conf_wins") + pl.col("conf_losses"), pl.lit(1))).alias(
                "_pct"
            )
        )
        .sort("_pct", "net_estimate", descending=True, nulls_last=True)
        .group_by("season", "conference_id", maintain_order=True)
        .agg(pl.col("team_id").first().alias("leader"))
    )
    return (
        status.join(lead, on=["season", "conference_id"], how="left", validate="1:1")
        .select(
            "season",
            "conference_id",
            pl.coalesce("champion_id", "leader").alias("team_id"),
            pl.col("winner_id").is_not_null().alias("champion"),
        )
        .filter(pl.col("team_id").is_not_null())
        .sort("season", "conference_id")
    )


def _conference_status(results: pl.DataFrame, teams: pl.DataFrame) -> pl.DataFrame:
    """Per conference: once the final is played, its winner and the auto-bid holder; the members still alive.

    Ineligible members play the tournament, so they are members and can be alive or win it; the
    auto-bid then goes to the final's loser.
    """
    barred = teams.filter(pl.col("eligible") == False).get_column("team_id").implode()  # noqa: E712
    members = (
        teams.filter(pl.col("conference").is_not_null())
        .group_by("season", "conference_id")
        .agg(pl.col("team_id").alias("members"))
    )
    ct = results.filter(_is_conf_tourney()).with_columns(pl.col("groups_id").alias("conference_id"))
    final = (
        ct.sort("date", "game_id")
        .group_by("season", "conference_id")
        .agg(pl.all().last())
        .filter(_final_played())
        .select(
            "season",
            "conference_id",
            pl.when(pl.col("home_score") > pl.col("away_score"))
            .then(pl.col("home_team_id"))
            .otherwise(pl.col("away_team_id"))
            .alias("_w"),
            pl.when(pl.col("home_score") > pl.col("away_score"))
            .then(pl.col("away_team_id"))
            .otherwise(pl.col("home_team_id"))
            .alias("_l"),
        )
        .with_columns(
            pl.when(~pl.col("_w").is_in(barred))
            .then(pl.col("_w"))
            .when(~pl.col("_l").is_in(barred))
            .then(pl.col("_l"))
            .alias("champion_id")  # null when both finalists are barred: the best eligible record takes it
        )
        .rename({"_w": "winner_id"})
        .drop("_l")
    )
    losers = (
        ct.select(
            "season",
            "conference_id",
            pl.when(pl.col("home_score") > pl.col("away_score"))
            .then(pl.col("away_team_id"))
            .otherwise(pl.col("home_team_id"))
            .alias("loser"),
        )
        .group_by("season", "conference_id")
        .agg(pl.col("loser"))
    )
    return (
        members.join(final, on=["season", "conference_id"], how="left", validate="1:1")
        .join(losers, on=["season", "conference_id"], how="left", validate="1:1")
        .with_columns(
            pl.when(pl.col("loser").is_null())
            .then(pl.col("members"))
            .otherwise(pl.col("members").list.set_difference(pl.col("loser")))
            .alias("alive")
        )
        .select("season", "conference_id", "members", "alive", "winner_id", "champion_id")
    )


# --- field selection and seeding -----------------------------------------------------------


def _bubble_labels(at_large_rank: pl.Expr, slots: int, opening: int) -> pl.Expr:
    """Bracketology's bubble: the last four byes / in and the first / next four out.

    The last ``opening`` at-large teams play an opening game, so the last four byes are the four above
    them. With 12 there, the eight between the byes and the last four in carry no label.
    """
    byes = slots - max(opening, 4)
    return (
        pl.when(at_large_rank.is_between(byes - 3, byes))
        .then(pl.lit("last_four_byes"))
        .when(at_large_rank.is_between(slots - 3, slots))
        .then(pl.lit("last_four_in"))
        .when(at_large_rank.is_between(slots + 1, slots + 4))
        .then(pl.lit("first_four_out"))
        .when(at_large_rank.is_between(slots + 5, slots + 8))
        .then(pl.lit("next_four_out"))
    )


BRACKETOLOGY_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "as_of_date": pl.Date(),
    "team_id": pl.Utf8(),
    "team": pl.Utf8(),
    "conference": pl.Utf8(),
    "eligible": pl.Boolean(),
    "wins": pl.Int64(),
    "losses": pl.Int64(),
    "net_estimate_rank": pl.Float64(),
    "rpi_rank": pl.Float64(),
    "wab": pl.Float64(),
    "quad1_w": pl.Int64(),
    "quad1_l": pl.Int64(),
    "resume_score": pl.Float64(),
    "auto_bid": pl.Boolean(),
    "conf_champion": pl.Boolean(),
    "at_large_rank": pl.Int64(),
    "bid": pl.Boolean(),
    "projected_seed": pl.Int64(),
    "at_large_prob": pl.Float64(),
    "bubble": pl.Utf8(),
    "net_method": pl.Utf8(),  # the method behind net_estimate_rank and the quads (appended 2027-01)
}


def season_bracketology(
    resume: pl.DataFrame, auto_bids: pl.DataFrame, *, league: str = "mens", field_size: int | None = None
) -> pl.DataFrame:
    """The ``bracketology`` table: the projected field, seeds and bubble from one résumé.

    Args:
        resume: :func:`season_resume` for one season.
        auto_bids: :func:`conference_auto_bids`.
        league: ``"mens"`` or ``"womens"``.
        field_size: Teams in the field; ``None`` (default) is the season's own (:func:`tournament_field_size`).

    Returns:
        One row per Division I team, best ``resume_score`` first. ``at_large_rank`` orders the
        teams without an auto-bid; ``bubble`` labels at-large ranks around the cut
        (``last_four_byes``, ``last_four_in``, ``first_four_out``, ``next_four_out``). The last four byes are the
        last at-large teams that skip the opening games.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import season_bracketology
            field = season_bracketology(resume, bids)
    """
    from sportsdataverse.mbb.mbb_bracketology import project_bracket

    if field_size is None:
        field_size = tournament_field_size(int(resume.get_column("season")[0]), league) if resume.height else 68
    resume = _with_net_method(resume)
    auto_ids = set(auto_bids.get_column("team_id").to_list())
    champs = set(auto_bids.filter(pl.col("champion") == True).get_column("team_id").to_list())  # noqa: E712
    proj = project_bracket(
        resume.filter(pl.col("eligible") == True)  # noqa: E712
        .select("season", "team_id", "adj_em_z", "sos", "wab", "quad1_w")
        .drop_nulls(),
        auto_ids,
        league=league,
        field_size=field_size,
    )
    slots = field_size - len(auto_ids)
    return (
        resume.join(proj, on=["season", "team_id"], how="left", validate="1:1")
        .with_columns(
            pl.col("auto_bid", "bid").fill_null(False),
            pl.col("team_id").is_in(sorted(champs)).alias("conf_champion"),
            _bubble_labels(pl.col("at_large_rank"), slots, _OPENING_TEAMS.get(field_size, (0, 0))[0]).alias("bubble"),
        )
        .select(list(BRACKETOLOGY_SCHEMA))
        .sort("season", "resume_score", descending=[False, True], nulls_last=True)
    )


# --- season Monte Carlo --------------------------------------------------------------------


SEASON_SIM_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "as_of_date": pl.Date(),
    "team_id": pl.Utf8(),
    "team": pl.Utf8(),
    "conference_id": pl.Utf8(),
    "conference": pl.Utf8(),
    "wins": pl.Int64(),
    "losses": pl.Int64(),
    "conf_wins": pl.Int64(),
    "conf_losses": pl.Int64(),
    "proj_wins": pl.Float64(),
    "proj_losses": pl.Float64(),
    "proj_conf_wins": pl.Float64(),
    "proj_conf_losses": pl.Float64(),
    "proj_conf_win_pct": pl.Float64(),
    "proj_conf_win_pct_rank": pl.Float64(),
    "proj_conf_win_pct_pct": pl.Float64(),
    "reg_season_title_prob": pl.Float64(),
    "conf_tourney_title_prob": pl.Float64(),
    "auto_bid_prob": pl.Float64(),
    "at_large_prob": pl.Float64(),
    "bid_prob": pl.Float64(),
    "seed_mean": pl.Float64(),
    **{f"seed_{k}_prob": pl.Float64() for k in range(1, _SEED_LINES + 1)},
    **dict.fromkeys(TOURNAMENT_ROUNDS, pl.Float64()),
    "n_sims": pl.Int64(),
    "net_method": pl.Utf8(),  # the method behind the résumé the simulation starts from (appended 2027-01)
}


def rating_shift_sd(
    games: np.ndarray, league: str, rating_sd: float | None = None, weight: float | None = None
) -> np.ndarray:
    """Per-team sd of the season sim's AdjEM shift: ``rating_sd / sqrt(games + weight)``.

    Capped so two teams' shifts carry at most 3/4 of a game's margin variance, which the per-game
    noise (:func:`game_noise_sd`) then tops back up to ``margin_sd``.

    Args:
        games: Games rated so far, per team.
        league: ``"mens"`` or ``"womens"``; selects
            :data:`~sportsdataverse.mbb.mbb_prediction_constants.PRESEASON_PRIOR`.
        rating_sd: Override the fitted per-game scale (the fitting script scans it).
        weight: Override the prior's weight in pseudo-games.

    Returns:
        The shift sd per team, AdjEM points.
    """
    from sportsdataverse.mbb.mbb_prediction_constants import PRESEASON_PRIOR

    c, pp = get_constants(league), PRESEASON_PRIOR[league]
    scale = pp.rating_sd if rating_sd is None else rating_sd
    w = pp.weight if weight is None else weight
    cap = np.sqrt(0.375) * c.margin_sd / c.em_scale
    exposure = np.maximum(np.asarray(games, dtype=np.float64) + w, 1.0)
    shifts: np.ndarray[tuple[int, ...], np.dtype[np.float64]] = np.minimum(scale / np.sqrt(exposure), cap)
    return shifts


def game_noise_sd(tau_home: np.ndarray, tau_away: np.ndarray, league: str) -> np.ndarray:
    """Per-game noise sd once both teams' rating shifts are drawn, so each game's margin keeps ``margin_sd``.

    The game model's ``em_scale`` and ``margin_sd`` are fit on as-of ratings, so a game's
    marginal win chance already prices the rating error; the shift only makes a team's games
    share it.
    """
    c = get_constants(league)
    var = c.margin_sd**2 - c.em_scale**2 * (tau_home**2 + tau_away**2)
    noise: np.ndarray = np.sqrt(np.maximum(var, 0.25 * c.margin_sd**2))
    return noise


def _selection_score(base: np.ndarray, t: dict[str, np.ndarray], seen: np.ndarray | None) -> np.ndarray:
    """``project_bracket``'s résumé score per sim; the AdjEM term moves by its change in z under ``seen``."""
    from sportsdataverse.mbb.mbb_bracketology import _RESUME_WEIGHTS as w

    pop = t["pop"]
    score: np.ndarray = base[None, :] + w["wab"] * _zscore(t["wab"], pop) + w["quad1_w"] * _zscore(t["q1"], pop)
    if seen is not None:  # the AdjEM the committee sees has moved toward the shifted rating
        score = score + w["adj_em_z"] * (_zscore(seen, pop) - t["em_z"][None, :])
    return score


def _sim_state(
    res: pl.DataFrame, sched: dict[str, np.ndarray], em: np.ndarray, net_rank: np.ndarray, league: str
) -> tuple[np.ndarray, dict[str, np.ndarray]]:
    """The fixed part of every simulated selection score, and the per-team arrays the batches share."""
    from sportsdataverse.mbb.mbb_bracketology import _RESUME_WEIGHTS as w

    c = get_constants(league)
    col = lambda name: res.get_column(name).fill_null(0).to_numpy().astype(np.float64)  # noqa: E731
    g0 = col("rpi_games")
    # SoS over every scheduled Division I game, not only the played ones
    sos = (col("sos") * g0 + sched["opp_em_left"]) / np.maximum(g0 + sched["d1_left"], 1)
    # standardized on the teams season_bracketology scores: nothing left to play reproduces resume_score
    pop = _selection_population(res, sched["d1_left"])
    base = w["adj_em_z"] * col("adj_em_z") + w["sos"] * _zscore(sos, pop)
    return base, {
        "pop": pop,
        "em_z": _zscore(em, pop),
        "em": em,
        "eligible": res.get_column("eligible").to_numpy(),
        "pb_neutral": norm.cdf((c.em_scale * (c.bubble_adj_em - em)) / c.margin_sd),
        "q1_neutral": net_rank <= c.quad_thresholds["neutral"]["q1"],
        "title": np.zeros(res.height),
    }


def _rating_noise(games: np.ndarray, sched: dict[str, np.ndarray], league: str, on: bool) -> dict[str, np.ndarray]:
    """The season sim's rating shift: per-team sd, per-game noise sd, and how far the selection AdjEM moves.

    ``moved`` is the share of a team's end-of-season rating its remaining games make up (the prior
    counts as its ``weight`` games), so the AdjEM the committee sees is the as-of one once the
    regular season is over.
    """
    from sportsdataverse.mbb.mbb_prediction_constants import PRESEASON_PRIOR

    tau = rating_shift_sd(games, league) if on else np.zeros(games.size)
    h, a, left = sched["h"], sched["a"], sched["games_left"]
    tau_h, tau_a = np.where(h >= 0, tau[np.maximum(h, 0)], 0.0), np.where(a >= 0, tau[np.maximum(a, 0)], 0.0)
    return {
        "tau": tau,
        "sd_game": game_noise_sd(tau_h, tau_a, league),
        "moved": left / np.maximum(PRESEASON_PRIOR[league].weight + games + left, 1.0),
    }


def _draw_shift(
    rng: np.random.Generator, noise: dict[str, np.ndarray], sched: dict[str, np.ndarray], b: int, league: str, on: bool
) -> tuple[np.ndarray, np.ndarray]:
    """One batch's AdjEM shift ``(b, teams)`` and the remaining games' home-win chances under it.

    With the noise off nothing is drawn, so the draws are the sim's from before the shift existed.
    """
    n = noise["tau"].size
    if not on:
        return np.zeros((b, n)), sched["p_home"]
    shift = rng.standard_normal((b, n)) * noise["tau"]
    h, a = sched["h"], sched["a"]
    d = np.where(h >= 0, shift[:, np.maximum(h, 0)], 0.0) - np.where(a >= 0, shift[:, np.maximum(a, 0)], 0.0)
    c = get_constants(league)
    return shift, norm.cdf((sched["mu"][None, :] + c.em_scale * d) / noise["sd_game"])


def _remaining_games(
    remaining: pl.DataFrame, teams: pl.DataFrame, res: pl.DataFrame, em: np.ndarray, net_rank: np.ndarray, league: str
) -> dict[str, np.ndarray]:
    """The remaining games as arrays: home-win chances and per-team incidence matrices.

    The incidence columns are ``[wins | conf wins | D1 wins | Quad-1 wins]`` for the home and the
    away side, so one matrix product turns a batch of simulated results into all four tallies.
    A non-Division I opponent still adds a result to the Division I team's W-L, rated at the
    weakest Division I AdjEM.
    """
    c = get_constants(league)
    ids = res.get_column("team_id").to_list()
    idx = {t: i for i, t in enumerate(ids)}
    n = len(ids)
    rem = with_conf_games(remaining, teams).filter(
        pl.col("home_team_id").is_in(ids) | pl.col("away_team_id").is_in(ids)
    )
    h = np.array([idx.get(t, -1) for t in rem.get_column("home_team_id").to_list()], dtype=np.int64)
    a = np.array([idx.get(t, -1) for t in rem.get_column("away_team_id").to_list()], dtype=np.int64)
    emin = float(em.min())
    em_h = np.where(h >= 0, em[np.maximum(h, 0)], emin)
    em_a = np.where(a >= 0, em[np.maximum(a, 0)], emin)
    neutral = rem.get_column("neutral_site").fill_null(False).to_numpy()
    p_home = norm.cdf((c.em_scale * (em_h - em_a) + c.hfa * (~neutral)) / c.margin_sd)
    # the bubble team's win chance in each game from either side, and the Quad-1 flags
    sign_h = np.where(neutral, 0.0, 1.0)
    pb_h = norm.cdf((c.em_scale * (c.bubble_adj_em - em_a) + sign_h * c.hfa) / c.margin_sd)
    pb_a = norm.cdf((c.em_scale * (c.bubble_adj_em - em_h) - sign_h * c.hfa) / c.margin_sd)
    thr = c.quad_thresholds
    q1_cut_h = np.where(neutral, thr["neutral"]["q1"], thr["home"]["q1"])
    q1_cut_a = np.where(neutral, thr["neutral"]["q1"], thr["away"]["q1"])
    both_d1 = (h >= 0) & (a >= 0)
    q1_h = both_d1 & (net_rank[np.maximum(a, 0)] <= q1_cut_h)
    q1_a = both_d1 & (net_rank[np.maximum(h, 0)] <= q1_cut_a)
    conf_game = rem.get_column("conf_game").to_numpy()
    g = len(p_home)

    def inc(side: np.ndarray, mask: np.ndarray) -> np.ndarray:
        m: np.ndarray = np.zeros((g, n), dtype=np.float32)
        ok = (side >= 0) & mask
        m[np.flatnonzero(ok), side[ok]] = 1.0
        return m

    every: np.ndarray = np.ones(g, dtype=bool)
    inc_h = np.concatenate([inc(h, every), inc(h, conf_game), inc(h, both_d1), inc(h, q1_h)], axis=1)
    inc_a = np.concatenate([inc(a, every), inc(a, conf_game), inc(a, both_d1), inc(a, q1_a)], axis=1)
    d1_h, d1_a = inc_h[:, 2 * n : 3 * n], inc_a[:, 2 * n : 3 * n]
    return {
        "p_home": p_home,
        "h": h,
        "a": a,
        "mu": c.em_scale * (em_h - em_a) + c.hfa * (~neutral),
        "inc_h": inc_h,
        "inc_a": inc_a,
        "games_left": inc_h[:, :n].sum(axis=0) + inc_a[:, :n].sum(axis=0),
        "conf_left": inc_h[:, n : 2 * n].sum(axis=0) + inc_a[:, n : 2 * n].sum(axis=0),
        "pb_left": (pb_h[:, None] * d1_h).sum(axis=0) + (pb_a[:, None] * d1_a).sum(axis=0),
        "d1_left": d1_h.sum(axis=0) + d1_a.sum(axis=0),
        "opp_em_left": (em_a[:, None] * d1_h).sum(axis=0) + (em_h[:, None] * d1_a).sum(axis=0),
    }


def _conference_tournament(
    rng: np.random.Generator,
    alive: np.ndarray,
    cpct: np.ndarray,
    t: dict[str, np.ndarray],
    league: str,
) -> np.ndarray:
    """Play one conference tournament in every sim of a batch; returns the auto-bid holders.

    Neutral-site single elimination of the ``alive`` members, seeded by simulated conference
    record (AdjEM breaks ties), byes to the top seeds. Each game moves WAB and Quad-1 wins in
    place (``t["wab"]`` / ``t["q1"]``) and the title count (``t["title"]``). An ineligible
    champion passes the auto-bid to the runner-up, and when both finalists are barred to the
    top-seeded eligible team; a holder of -1 means no eligible team is alive.
    """
    c = get_constants(league)
    em, b = t["em"], cpct.shape[0]
    ems, rows, tau = t["ems"], np.arange(b)[:, None], t["tau"]  # this batch's AdjEM, rating shift included
    key = cpct[:, alive] + 1e-6 * (em[alive] - em.min())[None, :]
    ranked = alive[np.argsort(-key, axis=1, kind="stable")]  # (b, m), seed 1 first
    m = alive.size
    order: np.ndarray = _bracket_order(1 << max(0, int(np.ceil(np.log2(m))))) - 1
    slot = np.where(order[None, :] < m, ranked[:, np.minimum(order, m - 1)], -1)
    runner_up: np.ndarray = np.full(b, -1, dtype=np.int64)
    while slot.shape[1] > 1:
        x, y = slot[:, 0::2], slot[:, 1::2]
        xi, yi = np.maximum(x, 0), np.maximum(y, 0)
        px = norm.cdf(c.em_scale * (ems[rows, xi] - ems[rows, yi]) / game_noise_sd(tau[xi], tau[yi], league))
        xw = rng.random(x.shape) < px
        win = np.where(y < 0, x, np.where(x < 0, y, np.where(xw, x, y)))
        lose = np.where(win == x, y, x)
        r, cix = np.nonzero((x >= 0) & (y >= 0))
        wt, lt = win[r, cix], lose[r, cix]
        np.add.at(t["wab"], (r, wt), 1.0 - t["pb_neutral"][lt])
        np.add.at(t["wab"], (r, lt), -t["pb_neutral"][wt])
        np.add.at(t["q1"], (r, wt), t["q1_neutral"][lt].astype(np.float64))
        if win.shape[1] == 1:
            runner_up = lose[:, 0]
        slot = win
    champ = slot[:, 0]
    np.add.at(t["title"], champ, 1.0)
    holder = np.where(t["eligible"][champ] | (runner_up < 0), champ, runner_up)
    elig = t["eligible"][ranked]  # both finalists barred: the top-seeded eligible team takes it
    top = np.where(elig.any(axis=1), ranked[np.arange(b), np.argmax(elig, axis=1)], -1)
    qualifier: np.ndarray[tuple[int, ...], np.dtype[np.integer]] = np.where(t["eligible"][holder], holder, top)
    return qualifier


def _conference_bids(
    rng: np.random.Generator,
    cpct: np.ndarray,
    status: dict[str, dict],
    idx: dict[str, int],
    t: dict[str, np.ndarray],
    acc: dict[str, np.ndarray],
    league: str,
) -> np.ndarray:
    """One batch's regular-season titles (into ``acc["reg"]``) and auto-bids, conference by conference.

    A played final fixes the title and the auto-bid; an unfinished tournament is played by
    :func:`_conference_tournament`. Conferences run in id order, so the draws are reproducible.
    """
    b, n = cpct.shape
    auto: np.ndarray = np.zeros((b, n), dtype=bool)
    for k in sorted(status):
        st = status[k]
        mem = np.array([idx[x] for x in st["members"] if x in idx], dtype=np.int64)
        acc["reg"][mem] += (cpct[:, mem] >= cpct[:, mem].max(axis=1, keepdims=True) - 1e-12).sum(axis=0)
        if st["winner_id"] is not None:  # the final is played
            t["title"][idx[st["winner_id"]]] += b
            if st["champion_id"] is not None:
                auto[:, idx[st["champion_id"]]] = True
            elif (ok := mem[t["eligible"][mem]]).size:  # both finalists barred: the best eligible record
                auto[np.arange(b), ok[np.argmax(cpct[:, ok], axis=1)]] = True
            continue
        alive = np.array([idx[x] for x in st["alive"] if x in idx], dtype=np.int64)
        if alive.size:
            holder = _conference_tournament(rng, alive, cpct, t, league)
            ok = holder >= 0
            auto[np.flatnonzero(ok), holder[ok]] = True
    return auto


def _zscore(x: np.ndarray, pop: np.ndarray) -> np.ndarray:
    """``x`` standardized on the team mask ``pop``, as ``project_bracket`` does; preseason, on every team."""
    if pop.sum() < 2:
        pop = np.ones(x.shape[-1], dtype=bool)
    sd = x[..., pop].std(axis=-1, ddof=1, keepdims=True)
    centered = x - x[..., pop].mean(axis=-1, keepdims=True)
    standardized: np.ndarray = centered / (sd + 1e-9)
    return standardized


def _selection_population(res: pl.DataFrame, d1_left: np.ndarray) -> np.ndarray:
    """The teams :func:`season_bracketology` will score: eligible, with a full résumé or a Division I game left.

    With nothing left to play it is exactly bracketology's population."""
    known = pl.all_horizontal(pl.col(c).is_not_null() for c in ("adj_em_z", "sos", "wab", "quad1_w"))
    eligible = res.get_column("eligible").fill_null(False).to_numpy()
    has_resume = res.select(known).to_series().to_numpy()
    population: np.ndarray[tuple[int, ...], np.dtype[np.bool_]] = eligible & (has_resume | (d1_left > 0))
    return population


def _sim_table(res: pl.DataFrame, acc: dict[str, np.ndarray], seed_counts: np.ndarray, n_sims: int) -> pl.DataFrame:
    """Turn the Monte Carlo tallies into the :data:`SEASON_SIM_SCHEMA` table."""
    col = lambda name: res.get_column(name).fill_null(0).to_numpy().astype(np.float64)  # noqa: E731
    wins0, losses0, cw0, cl0 = col("wins"), col("losses"), col("conf_wins"), col("conf_losses")
    in_field = seed_counts[:, 1:].sum(axis=1)
    lines = np.arange(1, _SEED_LINES + 1)
    seed_mean = np.where(in_field > 0, (seed_counts[:, 1:] * lines).sum(axis=1) / np.maximum(in_field, 1), np.nan)
    proj_w, proj_cw = wins0 + acc["wins"] / n_sims, cw0 + acc["cwins"] / n_sims
    has_conf = res.get_column("conference").is_not_null().to_numpy()
    keep = ["season", "as_of_date", "team_id", "team", "conference_id", "conference"]
    out = (
        res.select(*keep, "wins", "losses", "conf_wins", "conf_losses", "net_method")
        .with_columns(
            pl.Series("proj_wins", proj_w),
            pl.Series("proj_losses", losses0 + acc["games_left"] - (proj_w - wins0)),
            pl.Series("proj_conf_wins", proj_cw),
            pl.Series("proj_conf_losses", cl0 + acc["conf_left"] - (proj_cw - cw0)),
            pl.Series("reg_season_title_prob", np.where(has_conf, acc["reg"] / n_sims, np.nan)),
            pl.Series("conf_tourney_title_prob", acc["title"] / n_sims),
            pl.Series("auto_bid_prob", acc["auto"] / n_sims),
            pl.Series("at_large_prob", acc["al"] / n_sims),
            pl.Series("bid_prob", acc["bid"] / n_sims),
            pl.Series("seed_mean", seed_mean),
            *[pl.Series(f"seed_{k}_prob", seed_counts[:, k] / n_sims) for k in lines],
            *[pl.Series(name, acc[name] / n_sims) for name in TOURNAMENT_ROUNDS],
            pl.lit(n_sims, dtype=pl.Int64).alias("n_sims"),
        )
        .with_columns(
            pl.col("reg_season_title_prob", "seed_mean").fill_nan(None),
            (pl.col("proj_conf_wins") / (pl.col("proj_conf_wins") + pl.col("proj_conf_losses")))
            .fill_nan(None)
            .alias("proj_conf_win_pct"),
            pl.when(pl.col("conference").is_not_null()).then(pl.col("conference_id")).alias("_cohort"),
        )
    )
    out = attach_ranks(out, ["proj_conf_win_pct"], min_cohort=MIN_COHORT_TEAMS, by=("season", "_cohort"))
    return out.select(list(SEASON_SIM_SCHEMA)).sort(
        "season", "conference", "proj_conf_win_pct_rank", "team_id", nulls_last=True
    )


def simulate_season(
    played: pl.DataFrame,
    remaining: pl.DataFrame,
    teams: pl.DataFrame,
    resume: pl.DataFrame,
    *,
    league: str = "mens",
    n_sims: int = 10000,
    seed: int = 0,
    batch: int = 1000,
    rating_noise: bool = True,
) -> pl.DataFrame:
    """The ``season_sim`` table: a seeded Monte Carlo of the rest of one season and its field.

    Each simulation draws the remaining regular-season games (``Phi(margin / sigma)`` from the
    as-of AdjEM, as :mod:`~sportsdataverse.mbb.mbb_season_sim`), crowns the regular-season
    champions (best conference winning percentage, co-champions all count), plays every
    unfinished conference tournament as a neutral-site single elimination of the members still
    alive seeded by conference record (byes to the top seeds; an ineligible champion passes the
    auto-bid to the runner-up), then rebuilds each team's résumé (WAB and Quad-1 wins move with
    the simulated results; ratings and opponent ranks stay at their as-of values, SoS covers
    every scheduled game) and selects and seeds the season's field (68 teams, 76 from 2027) as
    :func:`season_bracketology` does, then plays its NCAA tournament (:mod:`~sportsdataverse.mbb.mbb_ncaa_tournament`).

    Each simulated season first draws one AdjEM shift per team, the error of its as-of rating
    (the module's **rating noise**).

    ``numpy.random.default_rng(seed)`` drives every draw, in batches of ``batch`` sims, so a
    seed reproduces the table exactly.

    Args:
        played: Played games (:func:`split_season`).
        remaining: Games left (:func:`split_season`).
        teams: The Division I teams (:func:`college_teams`).
        resume: :func:`season_resume` over ``played``.
        league: ``"mens"`` or ``"womens"``.
        n_sims: Simulated seasons.
        seed: RNG seed.
        batch: Sims per batch, to bound memory. The draw order depends on it, so keep it
            fixed when comparing runs.
        rating_noise: Draw the per-season rating shift. ``False`` holds the ratings
            fixed and reproduces the sim before it was added.

    Returns:
        One row per Division I team: current and projected W-L, the projected conference
        standing (``proj_conf_win_pct_rank`` within the conference, 1 best), title, bid and
        seed probabilities (``seed_k_prob`` is unconditional; ``seed_mean`` is over the sims
        with a bid), and ``reach_s16_prob`` .. ``champion_prob`` (unconditional; null once the
        NCAA tournament has started).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import simulate_season
            sim = simulate_season(played, remaining, teams, resume, n_sims=2000, seed=7)
    """
    res = _with_net_method(resume).sort("team_id")
    n = res.height
    size = tournament_field_size(int(res.get_column("season")[0]), league)
    idx = {t: i for i, t in enumerate(res.get_column("team_id").to_list())}
    # a team with no rating yet (preseason, or no box score) plays as the weakest rated team
    em_min = res.get_column("adj_em").min()
    em = res.get_column("adj_em").fill_null(em_min if em_min is not None else 0.0).to_numpy().astype(np.float64)
    net_rank = res.get_column("net_estimate_rank").fill_null(float(n)).to_numpy()
    sched = _remaining_games(remaining, teams, res, em, net_rank, league)
    col = lambda name: res.get_column(name).fill_null(0).to_numpy().astype(np.float64)  # noqa: E731
    base, t = _sim_state(res, sched, em, net_rank, league)
    status = {r["conference_id"]: r for r in _conference_status(played, teams).iter_rows(named=True)}
    acc = {k: np.zeros(n) for k in ("wins", "cwins", "reg", "auto", "al", "bid", *TOURNAMENT_ROUNDS)}
    seed_counts = np.zeros((n, _SEED_LINES + 1))
    noise = _rating_noise(col("games"), sched, league, rating_noise)
    t["tau"] = noise["tau"]
    rng, t_rng = np.random.default_rng(seed), np.random.default_rng([seed, 1])
    # shortcut: null from the first tournament game on, not conditioned on the real bracket; upgrade when it is an input
    tourney, n_played = not _ncaa_tournament_started(played), 0
    game_sd = lambda a, b: game_noise_sd(noise["tau"][a], noise["tau"][b], league)  # noqa: E731
    for start in range(0, n_sims, batch):
        b = min(batch, n_sims - start)
        shift, p_home = _draw_shift(rng, noise, sched, b, league, rating_noise)
        t["ems"] = em[None, :] + shift
        hw = (rng.random((b, len(sched["p_home"]))) < p_home).astype(np.float32)
        got = hw @ sched["inc_h"] + (1.0 - hw) @ sched["inc_a"]  # (b, 4n)
        cw = col("conf_wins") + got[:, n : 2 * n]
        cpct = cw / np.maximum(col("conf_wins") + col("conf_losses") + sched["conf_left"], 1.0)
        t["wab"] = col("wab") + got[:, 2 * n : 3 * n] - sched["pb_left"]
        t["q1"] = col("quad1_w") + got[:, 3 * n :]
        acc["wins"] += got[:, :n].sum(axis=0)
        acc["cwins"] += got[:, n : 2 * n].sum(axis=0)
        auto = _conference_bids(rng, cpct, status, idx, t, acc, league)
        score = _selection_score(base, t, em + shift * noise["moved"][None, :] if rating_noise else None)
        at_large, bid = _select_field(score, auto, t["eligible"], size)
        units = _tally_seeds(score, bid, auto, seed_counts)
        if tourney:
            n_played += _tournament_rounds(units, t["ems"], game_sd, league, t_rng, acc)
        acc["auto"] += auto.sum(axis=0)
        acc["al"] += at_large.sum(axis=0)
        acc["bid"] += bid.sum(axis=0)
    acc.update(title=t["title"], games_left=sched["games_left"], conf_left=sched["conf_left"])
    return _round_columns(_sim_table(res, acc, seed_counts, n_sims), not tourney, n_played, n_sims)


class SeasonInputs(NamedTuple):
    """Everything the three daily tables share for one season and as-of date."""

    schedule: pl.DataFrame
    teams: pl.DataFrame
    played: pl.DataFrame
    remaining: pl.DataFrame
    resume: pl.DataFrame
    auto_bids: pl.DataFrame


def season_inputs(
    schedule: pl.DataFrame,
    team_box: pl.DataFrame,
    *,
    as_of_date: datetime.date | None = None,
    league: str = "mens",
    ineligible: Iterable[str] | None = None,
    prior_season: tuple[pl.DataFrame, pl.DataFrame] | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
) -> SeasonInputs:
    """Split, rate and résumé one season from a normalized schedule and its team box.

    Args:
        schedule: :func:`normalize_college_schedule` for one season.
        team_box: The ESPN team box for that season.
        as_of_date: Games strictly before this date count as played; ``None`` takes every
            completed game.
        league: ``"mens"`` or ``"womens"``.
        ineligible: Team ids barred from the tournament (:func:`college_teams`). ``None`` (default) reads the bundled list
            (:func:`~sportsdataverse.mbb.mbb_tournament_eligibility.mbb_tournament_ineligible`); ``()`` bars no one.
        prior_season: The previous season's ``(schedule, team_box)``, normalized the same way;
            its final ratings become the preseason prior (:func:`season_prior`). ``None`` rates
            on this season's games alone.
        net_method: How ``net_estimate`` is made: ``"auto"`` (default: the blend before
            December 1 of the season, the formula from December 1 on), ``"blend"`` (the numbers
            from before the formula existed) or ``"formula"`` (:func:`net_estimate`).
        net_weight: Your own weight for the formula, in place of the bundled one; refused with
            ``"blend"``.

    Returns:
        A :class:`SeasonInputs`: the schedule, the Division I teams, the played and remaining
        games, the :func:`season_resume` table and the :func:`conference_auto_bids`.

    Raises:
        ValueError: If ``schedule`` holds more than one season, or for a ``net_method`` /
            ``net_weight`` that :func:`net_estimate` refuses.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import season_inputs
            inp = season_inputs(sched, team_box)
    """
    _check_net_options(net_method, net_weight)
    if schedule.get_column("season").n_unique() > 1:
        raise ValueError("season_inputs takes one season at a time")
    if ineligible is None and schedule.height:
        from sportsdataverse.mbb.mbb_tournament_eligibility import _ineligible_team_ids

        ineligible = _ineligible_team_ids(int(schedule.get_column("season")[0]), league)
    teams = college_teams(schedule, () if ineligible is None else ineligible)
    played, remaining = split_season(schedule, as_of_date)
    prior = None if prior_season is None else season_prior(*prior_season, teams, league=league)
    resume = season_resume(
        played,
        team_box,
        teams,
        league=league,
        as_of_date=as_of_date,
        prior=prior,
        net_method=net_method,
        net_weight=net_weight,
    )
    return SeasonInputs(schedule, teams, played, remaining, resume, conference_auto_bids(played, teams, resume))


def load_season_inputs(
    season: int,
    *,
    as_of_date: datetime.date | None = None,
    league: str = "mens",
    ineligible: Iterable[str] | None = None,
    net_method: NetMethod = "auto",
    net_weight: float | None = None,
) -> SeasonInputs:
    """:func:`season_inputs` from the released ESPN schedule and team box.

    The previous season's release is read too, for the preseason prior (:func:`season_prior`);
    when it is missing the season is rated on its own games.

    Args:
        season: The season (e.g. ``2024``).
        as_of_date: Games strictly before this date count as played.
        league: ``"mens"`` or ``"womens"``.
        ineligible: Team ids barred from the tournament (:func:`college_teams`); ``None``
            (default) reads the bundled list for the season.
        net_method: How ``net_estimate`` is made: ``"auto"`` (default: the blend before
            December 1 of the season, the formula from December 1 on), ``"blend"`` (the numbers
            from before the formula existed) or ``"formula"`` (:func:`net_estimate`). Checked
            before anything is downloaded.
        net_weight: Your own weight for the formula, in place of the bundled one; refused with
            ``"blend"``.

    Returns:
        A :class:`SeasonInputs`.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import load_season_inputs
            inp = load_season_inputs(2024)
    """
    from sportsdataverse.errors import SeasonNotFoundError
    from sportsdataverse.mbb.mbb_team_ratings import _league_loaders

    _check_net_options(net_method, net_weight)
    if net_method == "formula" and net_weight is None and int(season) < NET_FORMULA_FIRST_SEASON.get(league, 0):
        net_formula_weight(int(season), league=league)  # raises: no weight to use, before anything is downloaded
    load_schedule, load_team_box = _league_loaders(league)
    sched = normalize_college_schedule(load_schedule([season]))
    try:
        prev_sched, prev_box = load_schedule([season - 1]), load_team_box([season - 1])
    except SeasonNotFoundError:  # the previous season is below the release floor: no prior
        prev_sched = prev_box = pl.DataFrame()
    prior_season = (normalize_college_schedule(prev_sched), prev_box) if prev_sched.height and prev_box.height else None
    return season_inputs(
        sched,
        load_team_box([season]),
        as_of_date=as_of_date,
        league=league,
        ineligible=ineligible,
        prior_season=prior_season,
        net_method=net_method,
        net_weight=net_weight,
    )


def season_prior(
    prev_schedule: pl.DataFrame, prev_team_box: pl.DataFrame, teams: pl.DataFrame, *, league: str = "mens"
) -> pl.DataFrame:
    """The preseason prior for a season from the previous season's games.

    Last season's final ratings (every completed game, no prior of their own) regressed toward
    the mean, and a default for programs new to Division I, as
    :func:`sportsdataverse.mbb.mbb_team_ratings.preseason_prior` documents; the constants are
    :data:`~sportsdataverse.mbb.mbb_prediction_constants.PRESEASON_PRIOR`. The ratings engine
    weighs the prior as ``weight`` games, so it fades as the season's games come in.

    Args:
        prev_schedule: :func:`normalize_college_schedule` for the previous season.
        prev_team_box: The ESPN team box for the previous season.
        teams: This season's Division I teams (:func:`college_teams`).
        league: ``"mens"`` or ``"womens"``.

    Returns:
        One row per team in ``teams``, in
        :data:`~sportsdataverse.mbb.mbb_team_ratings.PRIOR_SCHEMA` (empty when the previous
        season has no rated game).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import season_prior
            prior = season_prior(prev_sched, prev_box, college_teams(sched))
    """
    from sportsdataverse.errors import InsufficientInputError
    from sportsdataverse.mbb.mbb_team_ratings import PRIOR_SCHEMA, preseason_prior, raw_game_efficiency

    played, _ = split_season(prev_schedule)
    try:
        prev_eff = raw_game_efficiency(played, prev_team_box)
    except InsufficientInputError:  # an unratable previous season (pre-2009 women's box): no prior
        return pl.DataFrame(schema=PRIOR_SCHEMA)
    return preseason_prior(prev_eff, teams, college_teams(prev_schedule), league=league)
