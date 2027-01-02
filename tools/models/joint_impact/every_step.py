"""Joint impact with every step that other public ratings describe, fitted together, and what each step is worth.

Run, in this order (``PANEL`` is the output of ``tools/fit_box_prior_v2.py panel``; the rest is read from the public
releases and the raw store, and kept in ``DATA``)::

    uv run python tools/models/joint_impact/every_step.py seasons --panel PANEL --data DATA --out OUT
    uv run python tools/models/joint_impact/every_step.py lines   --panel PANEL --data DATA --out OUT
    uv run python tools/models/joint_impact/every_step.py boxes   --panel PANEL --data DATA --out OUT
    uv run python tools/models/joint_impact/every_step.py fit     --panel PANEL --data DATA --out OUT
    uv run python tools/models/joint_impact/every_step.py more    --panel PANEL --data DATA --out OUT

``seasons`` reduces each season's possessions to what the filter and the box prior's target need. ``lines`` fits the
per-stat forecasts of :mod:`~sportsdataverse.nba.nba_stat_role` once per anchor. ``boxes`` trains the versions of the
box prior. ``fit`` fits every setting at once and writes ``result_nba_every_step.json``. ``more`` does it again with the
steps of :data:`MORE` in, and writes ``result_nba_more_steps.json``; it compares them with what ``fit`` left in ``OUT``.

The steps, and where each one lives:

===== ======================================================================= =========================================
step  what it does                                                            code
===== ======================================================================= =========================================
line  box stats from per-stat forecasts, not season averages, with home       ``nba_stat_role.RoleInputs``,
      court, rest, travel and the opponent taken out of each game             ``schedule_adjusted_games``
mix   where a player shoots from, how he scores and creates                   ``nba_stat_role.shot_mix_features``
goal  the long-run target without shooting luck, without home court and       ``adjusted_points``, ``lineup_context``
      score, and with the playoffs (three amounts)
track hustle and tracking stats in the defensive box prior                    ``tracking_box_prior``
trees boosted trees on what the box prior misses                              ``boosted_box_misses``
court three-point and free-throw luck, home court and score out of the        ``luck_share``, ``free_throw_share``,
      lineups; recent games count more; the playoffs count                    ``context_share``, ``recency_share``,
                                                                              ``playoff_share``
moves trust in the box prior by career length, the young move faster, so do   ``box_trust``, ``young_speed``,
      those who change teams                                                  ``move_speed``
entry rookies start from draft slot, age and height                           ``entry_*``, ``joint_impact_forecast``
next  next season's box stats in the projection                               ``projection_share``
blend box score against several seasons of plus-minus, by career length       ``fading_rapm``, ``career_blend``
say   honest standard deviations, a rating from the box score alone, wins      ``belief_spread`` and the two after it,
                                                                              ``estimated_impact``, ``impact_wins``
more  possessions of decided games count less; free throws expected by        ``blowout_share``, ``trip_share``,
      their place in the trip; the preseason read before opening night; a     ``preseason_share``, ``coach_speed``
      new coach moves skill
more  per-stat forecasts that limit how long one absence counts and know      ``line_more``: ``nba_stat_pace``,
      the stat's speed, a new coach and the league's level on the day         ``StatMemoryParams.cap``
more  goaltending and assisted threes in the box prior; the target shrunk     ``goaltends``, ``second_pass``:
      toward a first box prior instead of zero                                ``career_rapm_target(toward=)``
===== ======================================================================= =========================================

As in ``fit.py``, the settings are refitted at each of :data:`~tools.models.joint_impact.fit.ANCHORS` on the games
played by then, and the next three seasons are predicted. Newcomers and returners are forecast by
:func:`~sportsdataverse.nba.nba_joint_impact.joint_impact_forecast`. A step's worth is the error with all steps less
the error without it, the other settings moved by one Gauss-Newton step to make up for it.

Results, predicted seasons 2008 to 2026, squared points a game, negative is better, with a 95% interval over seasons. The
second number of a pair is on margins without the shooters' three-point luck.

* Every step against ``JOINT_IMPACT_PARAMS``: -1.16 (-1.80 to -0.54), 14 of 19 seasons; -1.04 (-1.75 to -0.35), 14.
* Against ``JOINT_IMPACT_OPTIONAL_PARAMS``: -0.49 (-1.05 to 0.09), 12 of 19; -0.15 (-0.63 to 0.35), 10. So it is **not
  shown** to be better than the two optional inputs alone.
* Worth of a step, the others on. Clear: three-point luck out of the lineups -0.44 and -0.39, tracking -0.22 and -0.26
  (since 2020), luck out of the target -0.08 and -0.20 (clear on the second only). Rookies from draft slot, age and
  height: -0.83 and +0.11. The projection's box stats: -0.01 (-0.05 to 0.03) and -0.06 (-0.10 to -0.02), small but clear
  on the second. Box stats from per-stat forecasts: -0.21 (-0.50 to 0.07) and -0.06 (-0.29 to 0.17), the largest that is
  not clear. All the others are within 0.18 of zero with an interval on both sides of it; free-throw luck is +0.01 and
  -0.01.
* The blend on top of every step: -0.12 (-0.29 to 0.03), 12 of 19; -0.43 (-0.58 to -0.30), 18 of 19.
* The box score alone (``estimated_impact``) in place of the rating: +5.00, 1 of 19. The lineups are needed.

With the seven steps of :data:`MORE` in as well (``more``):

* Against every step before them: -0.80 (-1.38 to -0.26), 12 of 19 seasons; -0.47 (-1.00 to 0.00), 13. Against
  ``JOINT_IMPACT_PARAMS``: -1.96 (-2.85 to -1.07), 16; -1.51 (-2.35 to -0.65), 15.
* The preseason is the one that matters: -0.89 (-1.40 to -0.44), 17 of 19; -0.55 (-0.93 to -0.23), 16.
* The other six are not clear, each within 0.06 of zero with an interval on both sides of it: goaltending, the second
  pass of the target (whose amount comes out below zero), the trip's free throws, decided games, a new coach and the
  longer per-stat forecasts.
* An eighth was tried and is left out: stars counting extra, as the spread of ratings within a team. A very bad player
  adds to that spread too, so the fit gained by rating barely used players at about -8. Counted over good players only,
  its amount came out below zero. This fit is therefore a second look at the same seasons.

This is development, not a test: these seasons were read many times before, and a dozen of the steps were tried on them
one at a time first. A test needs games from 2027 on.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import json
import multiprocessing as mp
import os
import pickle
import sys
import time
import zlib
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
from scipy.optimize import minimize_scalar
from scipy.sparse import csr_matrix

REPO = Path(__file__).resolve().parents[3]
for p in (REPO, REPO / "tools"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import fit_box_prior_v2 as panel_tool  # noqa: E402

from sportsdataverse.nba.nba_box_prior import (  # noqa: E402
    BOX_PRIOR_FEATURES,
    SeasonGram,
    apply_box_prior,
    box_prior_features,
    box_prior_training_seasons,
    career_rapm_target,
    season_gram,
    train_box_prior,
)
from sportsdataverse.nba.nba_joint_impact import (  # noqa: E402
    _STATE_PAIRS,
    JointImpactParams,
    _box_columns,
    _enter,
    _equations,
    _moved,
    _rate,
    _read_box,
    _roll,
    joint_impact_forecast,
)
from sportsdataverse.nba.nba_joint_impact_extras import (  # noqa: E402
    GOALTENDING_FEATURES,
    coached_seasons,
    free_throw_trip_points,
    game_decided,
    goaltending_rates,
    preseason_forecast,
)
from sportsdataverse.nba.nba_joint_impact_inputs import (  # noqa: E402
    HUSTLE_FIRST_SEASON,
    LUCK_DECAY,
    LUCK_PAD,
    LUCK_SEASONS,
    TRACKING_MIN_SEASONS,
    free_throw_luck,
    three_point_luck,
    tracking_box_prior,
)
from sportsdataverse.nba.nba_joint_impact_steps import (  # noqa: E402
    adjusted_points,
    boosted_box_misses,
    career_blend,
    combine_box_priors,
    estimated_impact,
    fading_rapm,
    lineup_context,
    moved_seasons,
)
from sportsdataverse.nba.nba_possessions import nba_raw_store_season_frame  # noqa: E402
from sportsdataverse.nba.nba_rapm import RAPM_PENALTY  # noqa: E402
from sportsdataverse.nba.nba_stat_combine import fit_stat_combiner  # noqa: E402
from sportsdataverse.nba.nba_stat_memory import _line_frame, player_stat_games  # noqa: E402
from sportsdataverse.nba.nba_stat_pace import PaceInputs, league_on_day  # noqa: E402
from sportsdataverse.nba.nba_stat_role import (  # noqa: E402
    SHOT_MIX_FEATURES,
    RoleInputs,
    schedule_adjusted_games,
    shot_mix_features,
    shot_mix_games,
)
from tools.models.joint_impact.fit import (  # noqa: E402
    ANCHORS,
    FIRST_FROM,
    GAME_VARIANCE,
    HERE,
    NAMES,
    SEASONS,
    SPREAD,
    START,
    Data,
    compare,
)
from tools.models.player_impact_next_season.score import team_games  # noqa: E402

RAW = "https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-stats-raw/main/nba_stats/json"
#: First season with enough earlier ones to fit the per-stat forecasts on.
LINE_ANCHORS = (2004, *ANCHORS)
#: Share of shooting luck taken out of the long-run target before its amount is fitted. A priori.
TARGET_LUCK = 0.75
#: The first season with published game locations.
FIRST_TRAVEL_SEASON = 2002
#: Opening night of the season after the last one.
NEXT_OPENING = dt.date(2026, 10, 20)
#: First season of the career plus-minus the tracking correction learns from.
TRACKING_TARGET_FROM = 2014
#: Weight of a season against the one after it in the plus-minus of the blend, and how far projections move to it.
BLEND_DECAY, BLEND_WEIGHT = 0.6, 0.15
SIDES = ["o_box_prior", "d_box_prior"]
COACHES = (
    "https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-stats-data/main/python/nba_model_publish/data/"
    "nba_head_coach_runs.csv"
)
#: The first preseason with play-by-play.
FIRST_PRESEASON = 2011
#: Start and prior deviation of each setting beyond the thirteen of ``fit.py``: the filter's, then the box amounts.
STEPS: dict[str, tuple[float, float]] = {
    "luck_share": (0.5, 0.5),
    "free_throw_share": (0.5, 0.5),
    "context_share": (0.5, 0.5),
    "recency_share": (0.25, 0.25),
    "playoff_share": (0.5, 0.5),
    "box_trust": (0.0, 0.5),
    "young_speed": (0.2, 0.3),
    "move_speed": (0.2, 0.4),
    "entry_draft": (0.0, 0.5),
    "entry_age": (0.0, 0.5),
    "entry_height_off": (0.0, 0.5),
    "entry_height_def": (0.0, 0.5),
    "projection_share": (0.5, 0.5),
    "trip_share": (0.5, 0.5),
    "blowout_share": (0.25, 0.25),
    "preseason_share": (0.25, 0.25),
    "coach_speed": (0.0, 0.4),
}
BOXES: dict[str, tuple[float, float]] = {
    "line": (0.5, 0.5),
    "shot_mix": (0.5, 0.5),
    "target_luck": (0.5, 0.5),
    "target_context": (0.5, 0.5),
    "target_playoffs": (0.5, 0.5),
    "tracking": (0.5, 0.5),
    "trees": (0.25, 0.25),
    "line_more": (0.5, 0.5),
    "goaltends": (0.5, 0.5),
    "second_pass": (0.5, 0.5),
}
#: Read by neither: points per squared point that the more uneven of two teams gains. Tried and left out: see LEFT_OUT.
OTHERS: dict[str, tuple[float, float]] = {"star": (0.0, 0.25)}
SHARES = (
    "luck_share",
    "free_throw_share",
    "context_share",
    "recency_share",
    "playoff_share",
    "trip_share",
    "blowout_share",
    "preseason_share",
)
#: The steps that only the ``more`` stage fits; in the ``fit`` stage they stay at 0.
MORE = (
    "trip_share",
    "blowout_share",
    "preseason_share",
    "coach_speed",
    "line_more",
    "goaltends",
    "second_pass",
)
#: Stays at 0 in both stages. The spread within a team also grows with a very bad player, so the fit answered by rating
#: barely used players far too low; counted over good players only, the amount comes out below zero.
LEFT_OUT = ("star",)
ALL = (*NAMES, *STEPS, *BOXES, *OTHERS)
AT = {name: i for i, name in enumerate(ALL)}
FROM = np.array([*START["nba"], *(a for a, _ in (STEPS | BOXES | OTHERS).values())])
WIDE = np.array([*SPREAD, *(b for _, b in (STEPS | BOXES | OTHERS).values())])
#: The settings that make up each step, for taking it out.
WORTH: dict[str, tuple[str, ...]] = {
    **{name: (name,) for name in (*BOXES, *STEPS, *OTHERS) if not name.startswith("entry_")},
    "entry": ("entry_draft", "entry_age", "entry_height_off", "entry_height_def"),
}


@dataclasses.dataclass(frozen=True)
class Paths:
    """Where everything is read from and kept."""

    panel: Path
    data: Path
    out: Path
    raw: str

    def file(self, tag: str, name: str) -> pl.DataFrame:
        """A release file, downloaded once."""
        reader = Data.__new__(Data)
        reader.league = "nba"
        return reader._file(self.data, tag, name)


def _ids(frame: pl.DataFrame) -> pl.DataFrame:
    return frame.with_columns(pl.col("game_id").cast(pl.Utf8).str.zfill(10))


def _save(path: Path, thing: Any) -> None:
    part = path.with_suffix(f".{os.getpid()}.part")
    with part.open("wb") as f:
        pickle.dump(thing, f)
    part.replace(path)


def _write(path: Path, frame: pl.DataFrame) -> None:
    """Under another name until it is whole: a file that exists is taken as finished."""
    part = path.with_suffix(f".{os.getpid()}.part")
    frame.write_parquet(part)
    part.replace(path)


def _load(path: Path) -> Any:
    with path.open("rb") as f:
        return pickle.load(f)


def team_travel(at: Paths, season: int, logs: pl.DataFrame) -> pl.DataFrame | None:
    """How far each team came for each game: ``game_id``, ``team_id`` and ``travel_km``. None before 2001-02.

    The published file has ESPN's ids. A team's own ESPN team is the one that played on the same days most often.
    """
    if season < FIRST_TRAVEL_SEASON:
        return None
    espn = at.file("game_locations", f"nba_game_locations_{season}.parquet").filter(pl.col("season_type") == 2)
    espn = espn.select(pl.col("game_date").cast(pl.Date).alias("day"), espn="team_id", travel_km="travel_km")
    espn = espn.filter(pl.len().over("espn", "day") == 1)  # one misdated game of 2019-20 doubles a day
    games = logs.select(
        "game_id",
        pl.col("team_id").cast(pl.Int64),
        day=pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date(),
    ).unique(["game_id", "team_id"])
    pairs = games.join(espn, on="day").group_by("team_id", "espn").len()
    pairs = pairs.filter(pl.col("len") == pl.col("len").max().over("team_id"))
    assert pairs.height == pairs["team_id"].n_unique() == pairs["espn"].n_unique() == games["team_id"].n_unique()
    return (
        games.join(pairs.select("team_id", "espn"), on="team_id")
        .join(espn, on=["espn", "day"], validate="1:1")
        .select("game_id", "team_id", "travel_km")
    )


def one_season(job: tuple[Paths, int]) -> int:
    """The season's equations, the sums of each version of the target, its player-games and its shot mix."""
    at, s = job
    if all((at.out / name).exists() for name in (f"mix_{s}.parquet", f"equations_{s}.pkl", f"preseason_{s}.pkl")):
        return s
    every = _ids(at.file("nba_stats_possessions", f"nba_possessions_{s}.parquet"))
    rows = game_decided(every.filter(pl.col("game_id").str.slice(0, 3).is_in(["002", "004"])))
    logs = _ids(at.file("nba_stats_player_game_logs", f"player_game_logs_{s}.parquet"))
    plays = {
        y: at.file("nba_stats_pbp", f"nba_play_by_play_{y}.parquet")
        for y in range(max(SEASONS[0], s - LUCK_SEASONS), s + 1)
    }
    regular = pl.col("game_id").str.starts_with("002")
    league = lineup_context(rows.filter(regular), logs)
    playoffs = rows.filter(~regular)
    if playoffs.height:
        last = league.select(pl.col("game_id").unique()).join(_days(logs), on="game_id")["day"].max()
        league = pl.concat([league, lineup_context(playoffs, logs, as_of=last)], how="diagonal_relaxed")
    rows = free_throw_luck(three_point_luck(league, plays, s), plays, s)
    rows = free_throw_trip_points(rows, plays, s).with_columns(preseason=pl.lit(False))
    before = every.filter(pl.col("game_id").str.starts_with("001") & (pl.lit(s) >= FIRST_PRESEASON))
    _save(at.out / f"preseason_{s}.pkl", _equations(before) if before.height else None)
    before = before.with_columns(preseason=pl.lit(True))
    _save(at.out / f"equations_{s}.pkl", _equations(pl.concat([rows, before], how="diagonal_relaxed")))
    if (at.out / f"mix_{s}.parquet").exists():
        return s
    own = rows.filter(regular)
    _save(
        at.out / f"grams_{s}.pkl",
        {
            "luck": season_gram(adjusted_points(own, luck_share=TARGET_LUCK, free_throw_share=TARGET_LUCK)),
            "context": season_gram(adjusted_points(own, context_share=1.0)),
            "playoffs": season_gram(adjusted_points(rows)),
        },
    )
    player_logs, _ = panel_tool._logs(s, at.raw)
    full = own.drop_nulls([*panel_tool._OFF, *panel_tool._DEF]).with_columns(pl.lit(s, pl.Int64).alias("season"))
    _write(at.out / f"games_{s}.parquet", player_stat_games(player_logs, full))
    _write(at.out / f"mix_{s}.parquet", shot_mix_games(plays[s], player_logs, travel=team_travel(at, s, player_logs)))
    return s


def _days(logs: pl.DataFrame) -> pl.DataFrame:
    return logs.select("game_id", day=pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date()).unique(
        "game_id", keep="first"
    )


def _stacked(at: Paths, name: str) -> pl.DataFrame:
    return pl.concat([pl.read_parquet(at.out / f"{name}_{s}.parquet") for s in SEASONS], how="vertical_relaxed")


def _bio(at: Paths) -> pl.DataFrame:
    return pl.read_parquet(at.panel / "ages.parquet").join(
        pl.read_parquet(at.panel / "static.parquet"), on="player_id", how="left"
    )


def adjusted_games(at: Paths) -> None:
    """Every player-game with home court, rest and opponent taken out."""
    path = at.out / "adjusted_games.parquet"
    if not path.exists():
        games = _stacked(at, "games").sort("player_id", "game_date", "game_id")
        _write(path, schedule_adjusted_games(games, _stacked(at, "mix")))


def _coaches(at: Paths) -> pl.DataFrame:
    """Every run of games of a head coach, downloaded once."""
    path = at.data / "nba" / "nba_head_coach_runs.csv"
    if not path.exists():
        part = path.with_suffix(f".{os.getpid()}.part")
        pl.read_csv(COACHES).write_csv(part)
        part.replace(path)
    return pl.read_csv(path)


def one_anchor(job: tuple[Paths, int]) -> int:
    """Box stats at the end of each season of an anchor and on the next opening night, from earlier seasons' fits."""
    return _anchor(job, "line", lambda at, games, mix, s: RoleInputs(games, _bio(at), mix, season=s))


def one_pace_anchor(job: tuple[Paths, int]) -> int:
    """The same with the speed of each stat, absences, coaches and the league of the day."""

    def inputs(at: Paths, games: pl.DataFrame, mix: pl.DataFrame, season: int) -> RoleInputs:
        return PaceInputs(league_on_day(games), _bio(at), mix, _coaches(at), season=season)

    return _anchor(job, "more", inputs)


def _anchor(job: tuple[Paths, int], kind: str, make: Callable[[Paths, pl.DataFrame, pl.DataFrame, int], Any]) -> int:
    at, anchor = job
    later = [a for a in LINE_ANCHORS if a > anchor]
    years = range(anchor if anchor > LINE_ANCHORS[0] else SEASONS[0], later[0] if later else SEASONS[-1] + 1)
    if all((at.out / f"{kind}_next_{s}.parquet").exists() for s in years):
        return anchor
    games = pl.read_parquet(at.out / "adjusted_games.parquet")
    inputs = make(at, games, _stacked(at, "mix"), anchor)
    combiner = fit_stat_combiner(inputs, anchor)
    assert combiner is not None
    span = games.group_by("season").agg(a=pl.col("game_date").min(), b=pl.col("game_date").max())
    first = dict(span.select("season", "a").iter_rows()) | {SEASONS[-1] + 1: NEXT_OPENING}
    last = dict(span.select("season", "b").iter_rows())
    for s in years:
        for name, day, season in (("end", last[s] + dt.timedelta(days=1), s), ("next", first[s + 1], s + 1)):
            rows = inputs.seq.last_before(day)
            rate = combiner.predict(inputs.features(rows, (day - dt.date(1970, 1, 1)).days, season))
            line = _line_frame(games, inputs.seq, rows, rate)
            _write(at.out / f"{kind}_{name}_{s}.parquet", line)
    return anchor


def one_line(job: tuple[Paths, int]) -> int:
    """The box prior's features of a season from those lines, the shot-mix features and goaltending."""
    at, s = job
    if (at.out / f"features_more_next_{s}.parquet").exists():
        return s
    player_logs, team_logs = panel_tool._logs(s, at.raw)
    rows = panel_tool._poss(s, str(at.data / "nba"))
    ages = pl.read_parquet(at.panel / "ages.parquet").filter(pl.col("season") == s)
    bio = ages.join(pl.read_parquet(at.panel / "static.parquet"), on="player_id", how="left")
    games = _stacked(at, "games").sort("player_id", "game_date", "game_id").filter(pl.col("season") <= s)
    mix = shot_mix_features(
        games,
        _stacked(at, "mix"),
        pl.read_parquet(at.panel / "static.parquet"),
        as_of=games["game_date"].max() + dt.timedelta(days=1),
    ).select("player_id", *SHOT_MIX_FEATURES)
    plays = at.file("nba_stats_pbp", f"nba_play_by_play_{s}.parquet")
    calls = goaltending_rates(plays, games.filter(pl.col("season") == s))
    extra = [*SHOT_MIX_FEATURES, *GOALTENDING_FEATURES]
    for name, source in (("end", "line"), ("next", "line"), ("more_end", "more"), ("more_next", "more")):
        when = name.removeprefix("more_")
        line = pl.read_parquet(at.out / f"{source}_{when}_{s}.parquet")
        older = bio.with_columns(pl.col("age") + 1) if when == "next" else bio
        features = box_prior_features(player_logs, team_logs, rows, older, pad_poss=panel_tool.LG.pad_poss, line=line)
        features = features.join(mix, on="player_id", how="left").join(calls, on="player_id", how="left")
        features = features.with_columns(pl.col(extra).fill_null(0.0), pl.lit(s, pl.Int64).alias("season"))
        _write(at.out / f"features_{name}_{s}.parquet", features)
    return s


def _sides(prior: pl.DataFrame, season: int, names: list[str] | None = None) -> pl.DataFrame:
    return prior.select(
        "player_id",
        pl.lit(season, pl.Int64).alias("season"),
        *(pl.col(a).alias(b) for a, b in zip(("o_prior", "d_prior"), names or SIDES, strict=True)),
    )


def one_box(job: tuple[Paths, int]) -> int:
    """Every version of a season's box prior, learned from the other seasons it may read."""
    at, s = job
    if (at.out / f"boxes_{s}.pkl").exists():
        return s
    grams = {t: panel_tool._gram(at.panel, t) for t in SEASONS}
    other = {t: _load(at.out / f"grams_{t}.pkl") for t in SEASONS}
    ages = pl.read_parquet(at.panel / "ages.parquet")
    train = box_prior_training_seasons(s, grams)
    assert s not in train

    def target(by: dict[int, SeasonGram]) -> pl.DataFrame:
        return career_rapm_target(
            {t: by[t] for t in train}, ages, seasons=train, center=s, penalty=RAPM_PENALTY["00"]
        ).select("player_id", "season", "o_target", "d_target")

    keys = ["player_id", "season"]
    window = {t: pl.read_parquet(at.panel / f"feat_{t}.parquet") for t in [*train, s]}
    plain = target(grams)

    def from_window(goal: pl.DataFrame) -> pl.DataFrame:
        rows = pl.concat([window[t] for t in train]).join(goal, on=keys, how="inner")
        return _sides(apply_box_prior(window[s], train_box_prior(rows, season=s)), s)

    base = from_window(plain)
    out = {"base": base}
    for name in ("luck", "context", "playoffs"):
        out[f"target_{name}"] = from_window(target({t: other[t][name] for t in train}))
    end = {t: pl.read_parquet(at.out / f"features_end_{t}.parquet") for t in [*train, s]}
    coming = pl.read_parquet(at.out / f"features_next_{s}.parquet")
    rows = pl.concat([end[t] for t in train]).join(plain, on=keys, how="inner")
    every = [*BOX_PRIOR_FEATURES, *SHOT_MIX_FEATURES]
    line = train_box_prior(rows, season=s)
    mixed = train_box_prior(rows, season=s, features=every)
    for name, model in (("line", line), ("shot_mix", mixed)):
        out[name] = _sides(apply_box_prior(end[s], model), s)
        out[f"{name}_next"] = _sides(apply_box_prior(coming, model), s)
    fitted = pl.concat([_sides(apply_box_prior(end[t], mixed), t, ["_o", "_d"]) for t in train])
    missed = rows.join(fitted, on=keys).with_columns(
        o_miss=pl.col("o_target") - pl.col("_o"), d_miss=pl.col("d_target") - pl.col("_d")
    )
    found = boosted_box_misses(missed, end[s], every, season=s)
    out["trees"] = found.rename({"o_boost": SIDES[0], "d_boost": SIDES[1]})
    _save(at.out / f"boxes_{s}.pkl", out)
    return s


def one_more_box(job: tuple[Paths, int]) -> int:
    """The versions of a season's box prior that only the ``more`` stage reads, against those of :func:`one_box`."""
    at, s = job
    grams = {t: panel_tool._gram(at.panel, t) for t in SEASONS}
    ages = pl.read_parquet(at.panel / "ages.parquet")
    train = box_prior_training_seasons(s, grams)
    assert s not in train
    keys = ["player_id", "season"]

    def target(toward: pl.DataFrame | None = None) -> pl.DataFrame:
        return career_rapm_target(
            {t: grams[t] for t in train}, ages, seasons=train, center=s, penalty=RAPM_PENALTY["00"], toward=toward
        ).select(*keys, "o_target", "d_target")

    plain, out = target(), {}
    for name, suffix, features in (
        ("line_more", "more_", BOX_PRIOR_FEATURES),
        ("goaltends", "", [*BOX_PRIOR_FEATURES, *SHOT_MIX_FEATURES, *GOALTENDING_FEATURES]),
    ):
        end = {t: pl.read_parquet(at.out / f"features_{suffix}end_{t}.parquet") for t in [*train, s]}
        rows = pl.concat([end[t] for t in train]).join(plain, on=keys, how="inner")
        model = train_box_prior(rows, season=s, features=features)
        out[name] = _sides(apply_box_prior(end[s], model), s)
        coming = pl.read_parquet(at.out / f"features_{suffix}next_{s}.parquet")
        out[f"{name}_next"] = _sides(apply_box_prior(coming, model), s)
    window = {t: pl.read_parquet(at.panel / f"feat_{t}.parquet") for t in [*train, s]}
    rows = pl.concat([window[t] for t in train])
    first = train_box_prior(rows.join(plain, on=keys, how="inner"), season=s)
    said = pl.concat([_sides(apply_box_prior(window[t], first), t, ["o_toward", "d_toward"]) for t in train])
    toward = said.group_by("player_id").agg(pl.col("o_toward", "d_toward").mean()).sort("player_id")
    second = train_box_prior(rows.join(target(toward), on=keys, how="inner"), season=s)
    out["second_pass"] = _sides(apply_box_prior(window[s], second), s)
    _save(at.out / f"more_boxes_{s}.pkl", out)
    return s


class Steps(Data):
    """Every season's equations, box priors and next season's games."""

    def __init__(self, at: Paths) -> None:
        self.league = "nba"
        self.ages = pl.read_parquet(at.panel / "ages.parquet").select("player_id", "season", "age")
        impact = [at.file("nba_player_impact", f"nba_player_impact_{s}.parquet") for s in SEASONS]
        self.impact = (
            pl.concat(impact, how="diagonal_relaxed")
            .filter(pl.col("season_type") == "Regular Season")
            .with_columns(pl.col("season").cast(pl.Int64))
        )
        self.equations = {s: _load(at.out / f"equations_{s}.pkl") for s in SEASONS}
        boxes = [_load(at.out / f"boxes_{s}.pkl") | _load(at.out / f"more_boxes_{s}.pkl") for s in SEASONS]
        self.preseason = {s: _load(at.out / f"preseason_{s}.pkl") for s in SEASONS}
        self.boxes = {name: pl.concat([b[name] for b in boxes]) for name in boxes[0]}
        grams = {s: panel_tool._gram(at.panel, s) for s in SEASONS}
        self.boxes["tracking"] = self._tracked(at, grams)
        self.players = self._players(at)
        self.fading = {
            s: fading_rapm(_without_luck(at, [t for t in SEASONS if s - 8 < t <= s]), s, decay=BLEND_DECAY)
            for s in SEASONS[3:-1]
        }
        logs = pl.concat([self._logs(at.data, s) for s in SEASONS], how="vertical_relaxed")
        games = team_games(logs)
        self.after = {s: self._coming(s, logs, games) for s in SEASONS[3:-1]}
        self.luck = {s: _margin_luck(at, games, s + 1) for s in SEASONS[3:-1]}

    def _tracked(self, at: Paths, grams: dict[int, SeasonGram]) -> pl.DataFrame:
        years = range(HUSTLE_FIRST_SEASON, SEASONS[-1] + 1)
        tracking, hustle = (
            pl.concat([at.file(tag, name.format(y)) for y in years], how="diagonal_relaxed")
            for tag, name in (
                ("nba_tracking_value", "nba_tracking_value_{}.parquet"),
                ("nba_stats_hustle", "leaguehustlestatsplayer_regular-season_totals_{}.parquet"),
            )
        )
        out = []
        for s in range(HUSTLE_FIRST_SEASON + TRACKING_MIN_SEASONS, SEASONS[-1] + 1):
            past = range(TRACKING_TARGET_FROM, s)
            goal = career_rapm_target({t: grams[t] for t in past}, self.ages, seasons=past, center=s)
            out.append(tracking_box_prior(self.impact, tracking, hustle, goal, s).select("player_id", "season", *SIDES))
        return pl.concat(out, how="vertical_relaxed")

    def _players(self, at: Paths) -> pl.DataFrame:
        index = nba_raw_store_season_frame("playerindex", SEASONS[-1], None, raw_store_dir=at.raw)
        assert index is not None
        picks = index.select(
            pl.col("person_id").cast(pl.Int64).alias("player_id"),
            pl.col("draft_number").cast(pl.Float64, strict=False).alias("draft_pick"),
        ).unique("player_id", keep="first", maintain_order=True)
        static = pl.read_parquet(at.panel / "static.parquet").select("player_id", "height_in")
        games = _stacked(at, "games")
        return (
            static.join(picks.filter(pl.col("draft_pick") > 0), on="player_id", how="left")
            .join(moved_seasons(games), on="player_id", how="left")
            .join(coached_seasons(games, _coaches(at)), on="player_id", how="left")
            .unique("player_id", keep="first", maintain_order=True)
        )

    def _coming(self, season: int, logs: pl.DataFrame, games: pl.DataFrame) -> tuple[np.ndarray, Any, np.ndarray]:
        """What turns forecasts for the season after ``season`` into margins: who plays, a matrix, what is left."""
        eq, past = self.equations[season], games.filter(pl.col("season") == season)
        pace = eq.counts[: len(eq.pids)].sum() / 5 / (2 * past.height)
        home = float(past.filter(pl.col("neutral") == False)["margin"].to_numpy().mean())
        g = games.filter(pl.col("season") == season + 1).with_row_index("row")
        m = logs.filter(pl.col("season") == season + 1).join(g.select("game_id", "row", "home_id"), on="game_id")
        share = pl.col("min") / pl.col("min").sum().over("game_id", "team_id") * 5 * pace / 100
        m = m.with_columns(v=pl.when(pl.col("team_id") == pl.col("home_id")).then(share).otherwise(-share))
        who, at = np.unique(m["player_id"].to_numpy(), return_inverse=True)
        matrix = csr_matrix((m["v"].to_numpy(), (m["row"].to_numpy().astype(np.int64), at)), shape=(g.height, len(who)))
        return who, matrix, g["margin"].to_numpy() - np.where(g["neutral"].to_numpy(), 0.0, home)

    def box(self, x: np.ndarray) -> pl.DataFrame:
        """The season's box priors and next season's, with the amounts of ``x``."""
        b = self.boxes
        plain = self.impact.select("player_id", "season", *SIDES)
        nothing = b["trees"].with_columns(pl.lit(0.0).alias(c) for c in SIDES)
        pairs = {
            "line": (b["line"], b["base"]),
            "shot_mix": (b["shot_mix"], b["line"]),
            **{f"target_{n}": (b[f"target_{n}"], b["base"]) for n in ("luck", "context", "playoffs")},
            "tracking": (b["tracking"], plain),
            "trees": (b["trees"], nothing),
            "line_more": (b["line_more"], b["line"]),
            "goaltends": (b["goaltends"], b["shot_mix"]),
            "second_pass": (b["second_pass"], b["base"]),
        }
        now = combine_box_priors(plain, pairs, {n: float(x[AT[n]]) for n in BOXES})
        # next season's: what a year does to the forecast stats, read by the same model
        ahead = {n: (b[f"{n}_next"], b[n]) for n in ("line", "line_more")}
        more = float(x[AT["line_more"]])
        then = combine_box_priors(now, ahead, {"line": 1.0 - more, "line_more": more})
        return now.with_columns(then[a].alias(a.replace("prior", "next")) for a in SIDES)

    def rate(
        self, x: np.ndarray, last: int, box: pl.DataFrame | None = None, p: JointImpactParams | None = None
    ) -> dict[int, tuple[pl.DataFrame, pl.DataFrame]]:
        """Ratings and beliefs of every season through ``last``."""
        p = to_params(x) if p is None else p
        box = self.box(x) if box is None else box
        state: pl.DataFrame | None = None
        out = {}
        for s in range(SEASONS[0], last + 1):
            before = None if state is None else _roll(state, s, p, _moved(self.players, s, p))
            ratings, state = _rate(self.equations[s], box, self.ages, s, before, p, self.players)
            out[s] = ratings, state
        return out

    def forecast(
        self, season: int, rated: dict[int, tuple[pl.DataFrame, pl.DataFrame]], p: JointImpactParams
    ) -> pl.DataFrame:
        """Everyone who plays the season after ``season``."""
        history = pl.concat([ratings for s, (ratings, _) in rated.items() if s <= season])
        state = rated[season][1].with_columns(pl.lit("00").alias("league_id"))
        ahead = joint_impact_forecast(history, state, self.ages, self.after[season][0], params=p, players=self.players)
        before = self.preseason[season + 1]
        if before is None or not p.preseason_share:
            return ahead
        return preseason_forecast(ahead, state, before, self.ages, params=p, players=self.players)

    def misses(self, season: int, forecast: pl.DataFrame, star: float = 0.0) -> np.ndarray:
        """Next season's margins less the ones a forecast gives, ``star`` times the spread within a team added."""
        _, matrix, rest = self.after[season]
        f = forecast["forecast"].to_numpy()
        margin = matrix @ f
        if star:
            for side, sign in ((matrix.maximum(0), 1.0), (-matrix.minimum(0), -1.0)):
                minutes = np.asarray(side.sum(axis=1)).ravel()
                margin = margin + sign * star * ((side @ f**2) / minutes - ((side @ f) / minutes) ** 2)
        return np.asarray(rest - margin)


def _without_luck(at: Paths, years: list[int]) -> dict[int, SeasonGram]:
    return {t: _load(at.out / f"grams_{t}.pkl")["luck"] for t in years}


def _margin_luck(at: Paths, games: pl.DataFrame, season: int) -> np.ndarray:
    """Points of each margin that came from threes going in more or less often than these shooters' earlier seasons."""

    def threes(s: int) -> pl.DataFrame:
        raw = _ids(at.file("nba_stats_player_game_logs", f"player_game_logs_{s}.parquet"))
        return raw.filter(pl.col("player_id").is_not_null() & (pl.col("season_type") == "regular-season")).select(
            "game_id", pl.col("player_id", "team_id").cast(pl.Int64), pl.col("fg3m", "fg3a").cast(pl.Float64)
        )

    past = pl.concat(
        threes(s).with_columns(w=pl.lit(LUCK_DECAY ** (season - 1 - s)))
        for s in range(max(SEASONS[0], season - 4), season)
    )
    newest = threes(season - 1)
    league = float(newest["fg3m"].sum() / newest["fg3a"].sum())
    usual = past.group_by("player_id").agg(
        e=((pl.col("fg3m") * pl.col("w")).sum() + LUCK_PAD * league) / ((pl.col("fg3a") * pl.col("w")).sum() + LUCK_PAD)
    )
    luck = (
        threes(season)
        .unique(["game_id", "player_id"], keep="first")
        .join(usual, on="player_id", how="left")
        .group_by("game_id", "team_id")
        .agg(k=3.0 * (pl.col("fg3m") - pl.col("e").fill_null(league) * pl.col("fg3a")).sum())
    )
    g = games.filter(pl.col("season") == season).with_columns(pl.col("game_id").str.zfill(10))
    for side in ("home", "away"):
        g = g.join(
            luck.rename({"team_id": f"{side}_id", "k": side}),
            on=["game_id", f"{side}_id"],
            how="left",
            maintain_order="left",
        )
    k = (g["home"] - g["away"]).to_numpy()
    return 0.9 * (k - k.mean())


def to_params(x: np.ndarray) -> JointImpactParams:
    """The filter's settings from the search vector; the box amounts are read by :meth:`Steps.box`."""
    v = dict(zip(ALL, x, strict=True))
    for n in SHARES:
        v[n] = np.clip(v[n], 0.0, 1.0)
    v["blowout_share"] = min(v["blowout_share"], 1.0 - v["recency_share"])
    first = [*np.exp(x[:6]), 1.0 / (1.0 + np.exp(-x[6])), *x[7:13]]
    return JointImpactParams(
        **{n: float(a) for n, a in zip(NAMES, first, strict=True)}, **{n: float(v[n]) for n in STEPS}
    )


_DATA: Steps | None = None


def _open(at: Paths) -> None:
    global _DATA
    _DATA = Steps(at)


def _misses(job: tuple[np.ndarray, int]) -> np.ndarray:
    assert _DATA is not None
    x, target = job
    p, rated = to_params(x), _DATA.rate(x, target - 1)
    star = float(x[AT["star"]])
    return np.concatenate(
        [_DATA.misses(s, _DATA.forecast(s, rated, p), star) for s in range(FIRST_FROM["nba"], target)]
    )


def fit(
    target: int, start: np.ndarray, pool: Any, steps: int = 4, held: tuple[str, ...] = ()
) -> tuple[np.ndarray, tuple[np.ndarray, ...]]:
    """The settings that best predict every season through ``target``, and the slopes there.

    The same search as ``fit.py``'s, started at ``start`` with the prior around :data:`FROM`. Those of ``held`` stay at 0.
    """
    gv, width, x = GAME_VARIANCE["nba"], 0.1 * WIDE, start.copy()
    free = [AT[n] for n in SHARES]
    on = np.array([i for i, n in enumerate(ALL) if n not in held])
    x[[AT[n] for n in held]] = 0.0

    def loss(e: np.ndarray, at: np.ndarray) -> float:
        return float(e @ e / (2 * gv) + 0.5 * (((at - FROM) / WIDE)[on] ** 2).sum())

    def around(at: np.ndarray) -> tuple[np.ndarray, ...]:
        step = width * np.where(at + width > 1.0, np.where(np.isin(np.arange(len(at)), free), -1, 1), 1)
        tries = [at, *(at + np.diag(step)[on])]
        here, *moved = pool.map(_misses, [(t, target) for t in tries], chunksize=1)
        slope = np.zeros((len(here), len(at)))
        for i, m, t in zip(on, moved, tries[1:], strict=True):
            slope[:, i] = (m - here) / (t - at)[i]
        return at.copy(), here, slope

    at_solution = around(x)
    for _ in range(steps + 1):
        _, here, slope = at_solution
        left = slope.T @ slope / gv + np.diag(1 / WIDE**2)
        step = -np.linalg.solve(left, slope.T @ here / gv + (x - FROM) / WIDE**2).clip(-1.5 * WIDE, 1.5 * WIDE)
        step[[AT[n] for n in held]] = 0.0
        tries = [x + step * a for a in (1.0, 0.6, 0.3, 0.1)]
        for t in tries:
            t[free] = t[free].clip(0.0, 1.0)
        losses = [
            loss(e, t) for e, t in zip(pool.map(_misses, [(t, target) for t in tries], chunksize=1), tries, strict=True)
        ]
        gain = loss(here, x) - min(losses)
        if gain < 0.02:
            break
        x = tries[int(np.argmin(losses))]
        at_solution = around(x)  # always the slopes of the settings returned
        if gain < 0.1:
            break
    return x, at_solution


def without(
    names: tuple[str, ...], x: np.ndarray, at: tuple[np.ndarray, ...], held: tuple[str, ...] = ()
) -> np.ndarray:
    """The settings with ``names`` at zero and the others, but those of ``held``, moved one step to make up for it."""
    here, e, slope = at
    gv = GAME_VARIANCE["nba"]
    off = np.array([AT[n] for n in dict.fromkeys((*names, *held))])
    on = np.setdiff1d(np.arange(len(x)), off)
    left, right = slope.T @ slope / gv, slope.T @ e / gv
    gone = -here[off]
    step = -np.linalg.solve(
        left[np.ix_(on, on)] + np.diag(1 / WIDE[on] ** 2),
        right[on] + left[np.ix_(on, off)] @ gone + (here[on] - FROM[on]) / WIDE[on] ** 2,
    )
    out = here.copy()
    out[on] += step.clip(-1.5 * WIDE[on], 1.5 * WIDE[on])
    out[off] = 0.0
    shares = [AT[n] for n in SHARES]
    out[shares] = out[shares].clip(0.0, 1.0)
    return out


def _predict(job: tuple[str, np.ndarray, int]) -> tuple[str, dict[int, dict[str, np.ndarray]]]:
    """Misses by predicted season and kind of forecast, from an anchor's settings."""
    assert _DATA is not None
    name, x, anchor = job
    last = min(anchor + 2, SEASONS[-2])
    p, rated, box, star = to_params(x), _DATA.rate(x, last), _DATA.box(x), float(x[AT["star"]])
    out = {}
    for s in range(anchor, last + 1):
        f = _DATA.forecast(s, rated, p)
        out[s + 1] = {
            "all": _DATA.misses(s, f, star),
            "forecast": f["forecast"].to_numpy(),
            "source": f["source"].to_numpy(),
        }
        if name == "every step":
            ratings, state = rated[s]
            blended = career_blend(ratings, _DATA.fading[s], box, weight=BLEND_WEIGHT).select(ratings.columns)
            out[s + 1]["blend"] = _DATA.misses(s, _DATA.forecast(s, rated | {s: (blended, state)}, p), star)
            then = box.select("player_id", "season", **{a: a.replace("prior", "next") for a in SIDES})
            estimated = (
                estimated_impact(ratings, then)
                .with_columns(projected_rating=pl.coalesce("estimated_impact", "projected_rating"))
                .select(ratings.columns)
            )
            out[s + 1]["estimated"] = _DATA.misses(s, _DATA.forecast(s, rated | {s: (estimated, state)}, p), star)
    return name, out


def _earlier(name: str, file: str) -> dict[int, dict[str, np.ndarray]]:
    """The same for a rating of ``fit.py``, with the settings of each anchor in its result file."""
    assert _DATA is not None
    settings = json.loads((HERE / file).read_text(encoding="utf-8"))["walk_forward_settings"]
    plain = _DATA.impact.select("player_id", "season", *SIDES)
    box = plain
    if name == "optional":
        keys = ["player_id", "season"]
        box = pl.concat([_DATA.boxes["tracking"], plain.join(_DATA.boxes["tracking"], on=keys, how="anti")])
    out = {}
    for anchor in ANCHORS:
        p, last = JointImpactParams(**settings[str(anchor)]), min(anchor + 2, SEASONS[-2])
        rated = _DATA.rate(FROM, last, box, p)
        for s in range(anchor, last + 1):
            f = _DATA.forecast(s, rated, p)
            out[s + 1] = {"all": _DATA.misses(s, f), "forecast": f["forecast"].to_numpy()}
    return out


def _spread(x: np.ndarray) -> float:
    """Squared move of a rating from its projection over the variance the belief gives up for it, as in ``fit.py``."""
    assert _DATA is not None
    every = pl.concat([r for r, _ in _DATA.rate(x, SEASONS[-1]).values()])
    every = every.with_columns(w=pl.col("off_poss") + pl.col("def_poss"))
    after = every.select("player_id", pl.col("season") - 1, r="joint_impact", sd="joint_impact_sd", next_w="w")
    j = every.join(after, on=["player_id", "season"]).filter(pl.col("season") >= ANCHORS[0])
    move = (j["r"] - j["projected_rating"]).to_numpy()
    move = move - np.average(move, weights=j["next_w"].to_numpy())
    return float((move**2).sum() / (j["projected_sd"] ** 2 - j["sd"] ** 2).sum())


def _spreads(x: np.ndarray, p: JointImpactParams) -> dict[str, float]:
    """How many times larger the variances of a belief are than it says, before and after it reads the box prior.

    The lineups of a season are new to a belief that has not read them yet. By how much they surprise it says how wrong
    it was, once the noise of a possession is what it is instead of ``noise_scale`` of it. Both numbers are the most
    likely ones over the seasons from the first anchor on.
    """
    assert _DATA is not None
    box, rated, noise = _DATA.box(x), _DATA.rate(x, SEASONS[-1], p=p), 1.0 / p.noise_scale
    surprises: dict[str, list[tuple[np.ndarray, np.ndarray]]] = {"ahead_spread": [], "belief_spread": []}
    for s in range(ANCHORS[0], SEASONS[-1] + 1):
        eq = _DATA.equations[s]
        n, state = len(eq.pids), _roll(rated[s - 1][1], s, p, _moved(_DATA.players, s, p))
        weight = eq.counts[:n] + eq.counts[n:]
        belief = _enter(state, eq.pids, weight, s, _DATA.ages, p, _DATA.players)
        at = np.searchsorted(belief["player_id"].to_numpy(), eq.pids)
        sides = [belief.select([pair[e] for pair in _STATE_PAIRS]).to_numpy()[at].T.copy() for e in (0, 1)]
        career = belief["career_poss"].to_numpy()[at] + weight
        gram, rhs, variance = eq.system(p)
        for name, found in surprises.items():
            if name == "belief_spread":
                for side, values in zip(sides, _box_columns(box, s, eq.pids, "prior"), strict=True):
                    _read_box(side, values, weight, career, p)
            mean, deviation = (np.concatenate([f(side) for side in sides]) for f in (_first, _deviation))
            unit = variance * p.noise_scale
            size, turn = np.linalg.eigh(gram * deviation[:, None] * deviation[None, :] / unit)
            seen = turn.T @ (deviation * (rhs - gram @ mean)) / unit
            found.append((size[size > 1e-6], seen[size > 1e-6]))

    def unlikely(log_spread: float, parts: list[tuple[np.ndarray, np.ndarray]]) -> float:
        total = 0.0
        for size, seen in parts:
            expected = noise * size + np.exp(log_spread) * size**2
            total += float((np.log(expected) + seen**2 / expected).sum())
        return total

    out = {"noise_spread": noise}
    for name, found in surprises.items():
        best = minimize_scalar(unlikely, bounds=(-3.0, 3.0), args=(found,), method="bounded")
        out[name] = float(np.exp(best.x))
    return out


def _first(side: np.ndarray) -> np.ndarray:
    mean: np.ndarray = side[0]
    return mean


def _deviation(side: np.ndarray) -> np.ndarray:
    return np.sqrt(side[2])


def report(found: dict[str, dict[int, dict[str, np.ndarray]]]) -> dict[str, Any]:
    """Every comparison, on the margins as played and on margins without the shooters' luck."""
    assert _DATA is not None
    seasons = sorted(found["every step"])

    def squares(name: str, kind: str = "all", *, clean: bool = False, same: bool = False) -> dict[int, np.ndarray]:
        out = {}
        for s in seasons:
            e = found[name][s][kind]
            if same:  # newcomers and returners as the full version has them
                own, full = found[name][s], found["every step"][s]
                f = np.where(full["source"] == "rated", own["forecast"], full["forecast"])
                _, matrix, rest = _DATA.after[s - 1]
                e = rest - matrix @ f
            out[s] = (e - (_DATA.luck[s - 1] if clean else 0.0)) ** 2
        return out

    def both(a: tuple, b: tuple, years: list[int] | None = None) -> dict[str, Any]:
        rows = {}
        for label, clean in (("as_played", False), ("without_luck", True)):
            one, two = squares(*a[:2], clean=clean), squares(*b[:2], clean=clean, same=b[2])
            use = years or seasons
            rows[label] = compare({s: one[s] for s in use}, {s: two[s] for s in use})
        return rows

    full, others = ("every step", "all"), [n for n in ("plain", "optional", "before") if n in found]
    out: dict[str, Any] = {
        "rmse": {
            n: float(np.sqrt(np.concatenate([squares(n)[s] for s in seasons]).mean())) for n in ("every step", *others)
        },
        "minus": {
            f"{n}{', same newcomers' if same else ''}": both(full, (n, "all", same))
            for n in others
            for same in (False, True)
        },
        "blend_minus_every_step": both(("every step", "blend"), (*full, False)),
        "estimated_minus_every_step": both(("every step", "estimated"), (*full, False)),
        "by_season": {
            str(s): {n: float((found[n][s]["all"] ** 2).mean()) for n in ("every step", *others)} for s in seasons
        },
    }
    late = [s for s in seasons if s > HUSTLE_FIRST_SEASON + TRACKING_MIN_SEASONS]
    out["worth"] = {n: both(full, (n, "all", False), late if n == "tracking" else None) for n in WORTH if n in found}
    return out


def run_fit(at: Paths, workers: int, more: bool) -> None:
    """Fit, score and write the result file. ``more`` has the steps of :data:`MORE` in."""
    t0, prefix, held = time.time(), "more_" if more else "", LEFT_OUT if more else (*MORE, *LEFT_OUT)
    _open(at)
    assert _DATA is not None
    print("data", round(time.time() - t0), flush=True)
    layout = f"{zlib.crc32(' '.join((*ALL, *held)).encode()):08x}"  # a fit of other settings is never picked up
    with mp.get_context("spawn").Pool(workers, _open, (at,)) as pool:
        solved, start = {}, FROM
        for target in (*ANCHORS, SEASONS[-1] + 0):
            cache = at.out / f"{prefix}solved_{target}_{layout}.pkl"
            if not cache.exists():
                _save(cache, fit(target, start, pool, held=held))
            solved[target] = _load(cache)
            start = solved[target][0]
            print(target, round(time.time() - t0), " ".join(f"{n}={v:.2f}" for n, v in zip(ALL, start)), flush=True)
        jobs = [("every step", solved[a][0], a) for a in ANCHORS]
        steps = {n: names for n, names in WORTH.items() if n not in held}
        jobs += [
            (n, without(names, solved[a][0], solved[a][1], held), a) for n, names in steps.items() for a in ANCHORS
        ]
        found: dict[str, dict[int, dict[str, np.ndarray]]] = {}
        for name, part in pool.imap_unordered(_predict, jobs, chunksize=1):
            found.setdefault(name, {}).update(part)
    found["plain"] = _earlier("plain", "result_nba.json")
    found["optional"] = _earlier("optional", "result_nba_optional.json")
    if more:
        found["before"] = _load(at.out / "found.pkl")["every step"]
    _save(at.out / f"{prefix}found.pkl", found)
    final = solved[SEASONS[-1]][0]
    factor = _spread(final)
    settings = dataclasses.asdict(to_params(final))
    settings |= {n: settings[n] * factor for n in NAMES[:6]}
    settings |= _spreads(final, JointImpactParams(**settings))

    def short(values: dict[str, float], digits: int = 6) -> dict[str, float]:
        return {n: float(f"{v:.{digits}g}") for n, v in values.items()}

    def amounts(x: np.ndarray) -> dict[str, float]:
        return {n: float(x[AT[n]]) for n in (*BOXES, *OTHERS) if n not in held}

    result = {
        "settings": short(settings),
        "box_amounts": short(amounts(final)),
        "blend": {"decay": BLEND_DECAY, "weight": BLEND_WEIGHT},
        "variance_factor": round(factor, 4),
        **json.loads(json.dumps(report(found)), parse_float=lambda v: round(float(v), 4)),
        "walk_forward_settings": {
            str(a): short(dataclasses.asdict(to_params(solved[a][0])) | amounts(solved[a][0]), 4) for a in ANCHORS
        },
    }
    path = HERE / f"result_nba_{'more_steps' if more else 'every_step'}.json"
    partial = path.with_suffix(f".{os.getpid()}.part")
    partial.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")
    partial.replace(path)
    print("done", round(time.time() - t0), flush=True)


def main(argv: list[str] | None = None) -> None:
    """Run one stage."""
    ap = argparse.ArgumentParser()
    ap.add_argument("stage", choices=("seasons", "lines", "boxes", "fit", "more"))
    for name in ("panel", "data", "out"):
        ap.add_argument(f"--{name}", type=Path, required=True)
    ap.add_argument("--raw", default=RAW, help="the raw store, a checkout or its address")
    ap.add_argument("--workers", type=int, default=3)
    args = ap.parse_args(argv)
    at = Paths(args.panel, args.data, args.out, args.raw)
    at.out.mkdir(parents=True, exist_ok=True)
    if args.stage in ("fit", "more"):
        run_fit(at, args.workers, args.stage == "more")
        return
    t0 = time.time()
    if args.stage == "lines":
        adjusted_games(at)
    plan: dict[str, list[tuple[Callable[[tuple[Paths, int]], int], Iterable[int]]]] = {
        "seasons": [(one_season, SEASONS)],
        "lines": [
            (one_anchor, reversed(LINE_ANCHORS)),
            (one_pace_anchor, reversed(LINE_ANCHORS)),
            (one_line, SEASONS),
        ],
        "boxes": [(one_box, SEASONS), (one_more_box, SEASONS)],
    }
    with mp.get_context("spawn").Pool(args.workers) as pool:
        for work, keys in plan[args.stage]:
            for key in pool.imap_unordered(work, [(at, k) for k in keys], chunksize=1):
                print(work.__name__, key, round(time.time() - t0), flush=True)


if __name__ == "__main__":
    main()
