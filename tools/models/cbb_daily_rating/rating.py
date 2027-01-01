"""The daily rating: what a player has done in every box stat, who is on the team, then lineup results.

Points per 100 possessions against an average Division I player, offense and defense apart. It is the remodeled blend
(``cbb_rating_remodel.model``) as of any morning of a season, with two changes:

* its box score inputs are the remembered stats of :mod:`memory`, so a player brings his whole career to his first game;
* a team starts from a share of last season's rating **plus what this season's roster says** (:data:`ROSTER`): the
  players' box rates and earlier ratings, averaged over expected minutes. Players are still centered on their team.

Nothing dated on or after the morning of a rating is read for it.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from datetime import date, timedelta
from typing import Any

import numpy as np
import polars as pl

from sportsdataverse.mbb.mbb_player_value_constants import player_per100_features
from tools.models.cbb_blended_rating.data import Season
from tools.models.cbb_blended_rating.model import BOX_FEATURES, BPM, PER_POSS, Z_CLIP
from tools.models.cbb_rating_remodel.inputs import THREE_PAD, Array, Flags, Stints
from tools.models.cbb_rating_remodel.model import (
    Box,
    Fit,
    Settings,
    Team,
    centered,
    features,
    player_fit,
    responses,
    starting_values,
    team_design,
    team_fit,
    team_pull,
)
from tools.models.cbb_daily_rating.memory import Memories, as_of, one_row_each

#: What a roster says about its team: these features averaged over expected minutes (``share``: the minutes themselves,
#: as a part of the 200 there are).
ROSTER = (
    *BOX_FEATURES,
    *("share", "back_o", "back_d", "moved_o", "moved_d", "miss_o", "miss_d", "freshman", "new", "height"),
)
#: Last season's team rating is a roster term too: how far it carries depends on who is still there.
TEAM_TERMS = (*ROSTER, "last_o", "last_d")
#: A season's three-point level starts from last season's, worth this many attempts.
LEVEL_ATTEMPTS = 5000.0
#: Ratings are fitted and tested once a week, each on the games of the next four weeks.
STEP, HORIZON, MARGIN = 7, 28, 5
#: The first season that is rated, and how many earlier ones a rating reads.
FIRST_RATED, BACK = 2012, 3


@dataclass(frozen=True)
class Daily:
    """Everything fitted. ``players`` and ``teams`` hold the offense slopes, then the defense slopes."""

    base: Settings
    memories: Memories
    moments: dict[str, tuple[float, float]]  #: mean and spread of the remembered box rates
    players: Array
    teams: Array


@dataclass
class Year:
    """One season. ``stints.chance_feb`` holds the shooters' chances from **earlier games only**."""

    stints: Stints
    day: np.ndarray  #: of each stint
    states: pl.DataFrame  #: :func:`memory.remembered` rows of this season

    def before(self, day: date | None) -> Flags:
        """The stints played before the morning of ``day``; ``None`` is the end of the season."""
        every: Flags = np.ones(len(self.day), dtype=bool)
        return every if day is None else np.asarray(self.day < np.datetime64(day))

    def here(self, day: date | None) -> Flags:
        """Who has been on the floor before the morning of ``day``, in the order of ``stints.people``."""
        rows = self.before(day)
        out: Flags = np.zeros(len(self.stints.people), dtype=bool)
        out[np.r_[self.stints.off[rows].ravel(), self.stints.dfn[rows].ravel()]] = True
        return out

    def mornings(self) -> list[date]:
        """Every seventh day after the first game, while at least :data:`MARGIN` days of games are left."""
        first: date = self.day.min().astype(object)
        last: date = self.day.max().astype(object)
        return [first + timedelta(days=n) for n in range(STEP, (last - first).days - MARGIN, STEP)]

    def after(self, day: date) -> Flags:
        """The stints of the four weeks from ``day`` on."""
        start = np.datetime64(day)
        window: Flags = (self.day >= start) & (self.day < start + np.timedelta64(HORIZON, "D"))
        return window


def years(
    seasons: dict[int, Season],
    arrays: dict[int, Stints],
    threes: pl.DataFrame,
    states: pl.DataFrame,
    people: pl.DataFrame,
    height: tuple[float, float],
) -> dict[int, Year]:
    """Every season as :class:`Year`. ``threes`` has one row per attempt (``cbb_rating_remodel.run.three_attempts``).

    Heights are measured against ``height``, a fixed mean and spread: the season's own would move with every newcomer.
    """
    chances = earlier_chances(threes)
    tall = one_row_each(people).select("season", "person_id", (pl.col("ht_inches") - height[0]) / height[1])
    out = {}
    for y, s in arrays.items():
        stints = seasons[y].stints.with_row_index("row")
        chance = (
            stints.select("row", "contest_id", pl.col("poss_nums").alias("poss_num"))
            .explode("poss_num", empty_as_null=False)
            .join(chances.filter(pl.col("season") == y), on=["contest_id", "poss_num"], how="left")
            .group_by("row")
            .agg(pl.col("chance").fill_null(0.0).sum())
            .sort("row")["chance"]
        )
        day = stints["game_date"].to_numpy().astype("datetime64[D]")
        mine = states.filter(pl.col("season") == y)
        inches = pl.DataFrame({"person_id": s.people}).join(
            tall.filter(pl.col("season") == y), on="person_id", how="left", maintain_order="left"
        )["ht_inches"]
        known = replace(s, chance_feb=chance.to_numpy(), height=inches.fill_null(0.0).to_numpy().astype(np.float64))
        out[y] = Year(known, day, mine)
    return out


def earlier_chances(threes: pl.DataFrame, pad: float = THREE_PAD) -> pl.DataFrame:
    """``season, contest_id, poss_num, chance``: threes the shooters' earlier games say would have gone in."""
    rows = threes.with_columns(pl.col("made").cast(pl.Float64))
    seasons = rows.group_by("season").agg(pl.col("made").mean().alias("rate")).sort("season")
    days = (
        rows.group_by("season", "game_date")
        .agg(pl.col("made").sum(), pl.len().cast(pl.Float64).alias("n"))
        .join(seasons.with_columns(pl.col("rate").shift(1).fill_null(pl.col("rate")).alias("last")), on="season")
        .sort("season", "game_date")
        .with_columns(
            (
                (pl.col("made").cum_sum().over("season") - pl.col("made") + LEVEL_ATTEMPTS * pl.col("last"))
                / (pl.col("n").cum_sum().over("season") - pl.col("n") + LEVEL_ATTEMPTS)
            ).alias("level")
        )
    )
    rows = rows.join(days.select("season", "game_date", "level"), on=["season", "game_date"], how="left")
    own = (
        rows.filter(pl.col("person_id").is_not_null())
        .group_by("person_id", "season", "game_date", "contest_id")
        .agg((pl.col("made") - pl.col("level")).sum().alias("over"), pl.len().cast(pl.Float64).alias("n"))
        .sort("person_id", "game_date", "contest_id")
        .select(
            "person_id",
            "contest_id",
            (
                (pl.col("over").cum_sum().over("person_id") - pl.col("over"))
                / (pl.col("n").cum_sum().over("person_id") - pl.col("n") + pad)
            ).alias("own"),
        )
    )
    return (
        rows.join(own, on=["person_id", "contest_id"], how="left")
        .with_columns((pl.col("level") + pl.col("own").fill_null(0.0)).alias("chance"))
        .group_by("season", "contest_id", "poss_num")
        .agg(pl.col("chance").sum())
    )


def box_features(known: pl.DataFrame, minutes_per_possession: float) -> pl.DataFrame:
    """The blend's box features and ``mpg`` from remembered stats, by way of a box score of 1,000 possessions."""
    poss = 1000.0
    c = pl.col
    box = (
        known.with_columns(
            o_poss=pl.lit(poss),
            minutes=pl.lit(poss * minutes_per_possession),
            fga_rim=poss * c("rima"),
            fga_mid=poss * c("mida"),
            fga_three=poss * c("tpa"),
            free_throws_attempted=poss * c("fta"),
            turnovers=poss * c("tov"),
            offensive_rebounds=poss * c("orb"),
            defensive_rebounds=poss * c("drb"),
            assists=poss * c("ast"),
            blocks=poss * c("blk"),
            steals=poss * c("stl"),
            fouls=poss * c("pf"),
        )
        .with_columns(
            field_goals_attempted=c("fga_rim") + c("fga_mid") + c("fga_three"),
            three_point_field_goals_made=c("fga_three") * c("tp_pct"),
        )
        .with_columns(
            field_goals_made=c("fga_rim") * c("rim_pct")
            + c("fga_mid") * c("mid_pct")
            + c("three_point_field_goals_made")
        )
        .with_columns(
            points=2 * c("field_goals_made")
            + c("three_point_field_goals_made")
            + c("free_throws_attempted") * c("ft_pct")
        )
    )
    keyed = box.with_row_index("player_id").with_columns(season=pl.lit(0), team_id=pl.lit(0))
    per_possession = box.select([(100.0 * c(x) / poss).alias(f"{x}_poss") for x in PER_POSS])
    rates = player_per100_features(keyed).select(BPM)
    return pl.concat([box.select("person_id", "mpg"), rates, per_possession], how="horizontal")


def remembered_box(year: Year, day: date | None, k: Daily) -> Box:
    """What :func:`cbb_rating_remodel.model.features` wants of the box score: z scores, minutes so far, expected share."""
    s = year.stints
    box = s.box if day is None else s.box.filter(pl.col("game_date") < day)
    people = pl.DataFrame({"person_id": s.people})
    #: Seconds on the floor without a possession leave no stats. Such a player has none until they come, also when a
    #: later game is in the files, and no weight among his teammates.
    known = as_of(year.states, day)
    counted = pl.col("contest_id").is_not_null()
    come = {*s.people[year.here(day)].tolist(), *box["person_id"].to_list()}
    known = known.filter(counted | ~pl.col("person_id").is_in(list(come)))
    rates = people.join(
        box_features(known, k.memories.minutes_per_possession),
        on="person_id",
        how="left",
        maintain_order="left",
    )
    counting = box.join(known.filter(counted), on="person_id", how="semi")
    played = counting.group_by("person_id").agg(pl.col("minutes").sum())
    minutes = people.join(played, on="person_id", how="left", maintain_order="left")["minutes"]
    z = {}
    for name in BOX_FEATURES:
        mean, spread = k.moments[name]
        raw = rates[name].cast(pl.Float64).fill_null(float("nan")).to_numpy()
        z[name] = np.nan_to_num(np.clip((raw - mean) / spread, -Z_CLIP, Z_CLIP))
    share = rates["mpg"].fill_null(0.0).to_numpy() / 40.0
    return z, minutes.fill_null(0.0).to_numpy().astype(np.float64), share


def roster_terms(s: Stints, rows: Flags, f: dict[str, Array], minutes: Array, last: Fit | None) -> Array:
    """Teams by :data:`TEAM_TERMS`, against the average team. Only players who have played this season count."""
    teams = len(s.teams)
    weight = np.where(minutes > 0, f["share"], 0.0)
    total = np.maximum(np.bincount(s.team, weight, teams), 1e-9)
    terms = [total / 5.0 if c == "share" else np.bincount(s.team, weight * f[c], teams) / total for c in ROSTER]
    at = {} if last is None else {t: i for i, t in enumerate(last.stints.teams)}
    was = np.array([at.get(t, -1) for t in s.teams])
    for side in ("o", "d"):
        terms.append(np.zeros(teams) if last is None else np.where(was >= 0, getattr(last.team, side)[was], 0.0))
    out: Array = np.column_stack(terms)
    played = np.bincount(s.off_team[rows], s.n[rows], teams)
    out -= np.average(out, axis=0, weights=played + 1e-9)
    out[played == 0] = 0.0
    return out


@dataclass
class Ready:
    """Everything about one morning that comes before the lineup step."""

    stints: Stints
    rows: Flags
    pts: Array
    team: Team
    x: Array  #: players' features, centered on their team
    minutes: Array
    terms: Array  #: :func:`roster_terms`
    answer: Array  #: how the fitted team ratings move with a team's starting value


def prepare(year: Year, day: date | None, past: list[Fit], k: Daily) -> Ready:
    """Inputs as of the morning of ``day``. ``past`` is newest first."""
    rows, base = year.before(day), k.base
    if not rows.any():
        raise ValueError(f"no games before {day}: the first ratings of a season come the morning after its first games")
    s = replace(year.stints, early=rows)
    share = base.luck_share if day is not None else 0.0
    pts = responses(s, share, early=True) if share else s.pts
    last = past[0] if past else None
    plain = team_fit(s, rows, pts, base, last)
    box = remembered_box(year, day, k)
    #: The roster terms read earlier ratings, not this season's team rating, so the plain fit serves for them.
    f, minutes = features(s, base, plain, past, early=True, box=box)
    terms = roster_terms(s, rows, f, minutes, last)
    answer = team_answer(s, rows, base)
    half = len(TEAM_TERMS)
    team = moved(s, rows, plain, answer @ np.r_[terms @ k.teams[:half], terms @ k.teams[half:]])
    f, minutes = features(s, base, team, past, early=True, box=box)
    x = centered(s, f, minutes, base.use)
    #: Nobody knows yet who a team that hasn't played will use, so its players start alike, whoever is listed later.
    x[np.bincount(s.team, minutes, len(s.teams))[s.team] == 0] = 0.0
    return Ready(s, rows, pts, team, x, minutes, terms, answer)


def team_answer(s: Stints, rows: Flags, k: Settings) -> Array:
    """How far each fitted value of the team step moves per point of each team's starting value."""
    x, pull = team_design(s, rows), team_pull(s, k)
    lhs = (x.T @ x.multiply(s.n[rows][:, None])).toarray() + np.diag(pull)
    out: Array = np.linalg.solve(lhs, np.diag(pull)[:, : 2 * len(s.teams)])
    return out


def moved(s: Stints, rows: Flags, team: Team, step: Array) -> Team:
    """``team`` after a step in every fitted value, with the average team put back at zero."""
    size = len(s.teams)
    o, d = team.o + step[:size], team.d + step[size : 2 * size]
    played = np.bincount(s.off_team[rows], s.n[rows], size)
    mid_o, mid_d = float(o @ played / played.sum()), float(d @ played / played.sum())
    return Team(o - mid_o, d - mid_d, team.level + float(step[-1]) + mid_o - mid_d, team.home + float(step[-2]))


def rate(year: Year, day: date | None, past: list[Fit], k: Daily) -> Fit:
    """Everyone's rating as of the morning of ``day``, or after the season's last game.

    Args:
        year: the season.
        day: nothing dated on or after it is read.
        past: final ratings of the seasons before, newest first.
        k: the fitted settings.

    Returns:
        The ratings, in the order of ``year.stints.people``.
    """
    r = prepare(year, day, past, k)
    start = starting_values(r.stints, r.team, r.x, k.players)
    #: Who will first play later isn't known yet, so nobody else's rating may depend on it.
    return player_fit(r.stints, r.rows, r.pts, start, k.base, past, r.team, r.minutes, here=year.here(day))


def earlier(finals: dict[int, Fit], season: int) -> list[Fit]:
    return [finals[y] for y in range(season - 1, season - 1 - BACK, -1) if y in finals]


def final_ratings(data: dict[int, Year], k: Callable[[int], Daily], last: int | None = None) -> dict[int, Fit]:
    """Every season after its last game, oldest first, each reading the ones before. ``k`` gives a season's settings."""
    out: dict[int, Fit] = {}
    for y in sorted(data):
        if y >= FIRST_RATED and (last is None or y <= last):
            out[y] = rate(data[y], None, earlier(out, y), k(y))
    return out


def weekly(data: dict[int, Year], season: int, finals: dict[int, Fit], k: Daily) -> Iterator[tuple[date, Fit]]:
    """The season's ratings, one morning a week."""
    past = earlier(finals, season)
    for day in data[season].mornings():
        yield day, rate(data[season], day, past, k)


def slope_products(year: Year, day: date, past: list[Fit], k: Daily) -> tuple[Array, Array]:
    """Cross products of the slope regression on the four weeks from ``day`` on, players' slopes first, then teams'.

    A roster slope works through the team step, which has seen this season's games too, so its column is what the
    fitted team ratings would do (:func:`team_answer`), and the part the current slopes did comes back in first.
    """
    r = prepare(year, day, past, k)
    s, rows, size = r.stints, year.after(day), len(r.stints.teams)
    off, dfn, n = s.off[rows], s.dfn[rows], s.n[rows]
    points = responses(s, k.base.luck_share, early=False)[rows]
    expected = r.team.level + r.team.home * s.edge[rows] + r.team.o[s.off_team[rows]] - r.team.d[s.def_team[rows]]
    gap = 100.0 * points / n - expected
    through = np.hstack([r.answer[:, :size] @ r.terms, r.answer[:, size:] @ r.terms])
    teams = through[s.off_team[rows]] - through[size + s.def_team[rows]] + np.outer(s.edge[rows], through[2 * size])
    z = np.hstack([r.x[off].sum(1), -r.x[dfn].sum(1), teams])
    gap = gap + teams @ k.teams
    z, gap = z - np.average(z, axis=0, weights=n), gap - np.average(gap, weights=n)
    weighted = z * n[:, None]
    return weighted.T @ z, weighted.T @ gap


def read_daily(saved: dict[str, Any]) -> Daily:
    """The settings as :func:`write_daily` wrote them. Every slope is stored by name."""
    base: dict[str, Any] = {k: tuple(v) if isinstance(v, list) else v for k, v in saved["base"].items()}
    for pairs in ("moments", "on_floor"):
        base[pairs] = {k: tuple(v) for k, v in base[pairs].items()}
    settings = Settings(**base)
    sides = ("offense", "defense")
    return Daily(
        settings,
        Memories.read(saved["memories"]),
        {k: (v[0], v[1]) for k, v in saved["moments"].items()},
        np.array([saved["slopes"]["players"][side][c] for side in sides for c in settings.use]),
        np.array([saved["slopes"]["teams"][side][c] for side in sides for c in TEAM_TERMS]),
    )
