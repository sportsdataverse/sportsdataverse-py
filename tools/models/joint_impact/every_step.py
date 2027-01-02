"""Joint impact with every step that other public ratings describe, fitted together, and what each step is worth.

Run, in this order (``PANEL`` is the output of ``tools/fit_box_prior_v2.py panel``; the rest is read from the public
releases and the raw store, and kept in ``DATA``)::

    uv run python tools/models/joint_impact/every_step.py seasons --panel PANEL --data DATA --out OUT
    uv run python tools/models/joint_impact/every_step.py lines   --panel PANEL --data DATA --out OUT
    uv run python tools/models/joint_impact/every_step.py boxes   --panel PANEL --data DATA --out OUT
    uv run python tools/models/joint_impact/every_step.py fit     --panel PANEL --data DATA --out OUT
    uv run python tools/models/joint_impact/every_step.py more    --panel PANEL --data DATA --out OUT
    uv run python tools/models/joint_impact/every_step.py pack    --panel PANEL --data DATA --out OUT

``seasons`` reduces each season's possessions to what the filter and the box prior's target need. ``lines`` fits the
per-stat forecasts of :mod:`~sportsdataverse.nba.nba_stat_role` once per anchor. ``boxes`` trains the versions of the
box prior. ``fit`` fits every setting at once and writes ``result_nba_every_step.json``. ``more`` does it again with the
steps of :data:`MORE` in, and writes ``result_nba_more_steps.json``; it compares them with what ``fit`` left in ``OUT``.
``pack`` writes one file with all that rating the next season needs, once a year: see
:mod:`sportsdataverse.nba._joint_impact_build`.

With ``SDV_JOINT_IMPACT_HEIGHT_FREE=1`` in the environment, every stage from ``lines`` on reads nobody's height or listed
position (:data:`HEIGHT_FREE`): run them into an ``OUT`` of their own, skip ``height.py``, and the result files end in
``_height_free``. ``seasons`` reads neither, so its files can be shared.

With ``SDV_JOINT_IMPACT_OWN_BOX_PRIOR=1`` the steps are added to this tool's own ``base`` box priors, fitted on the panel,
and not to the published ones (:data:`OWN_PRIOR`); height and position are read as before. The published box-prior
models are fitted once a year, so a panel built after a correction to the possessions is newer than they are. Only the
stages from ``fit`` on differ: link the files of ``seasons``, ``lines`` and ``boxes`` into an ``OUT`` of its own, run
``more``, ``height.py``, ``margin_lineup.py`` and ``pack``, and the result files end in ``_own_box_prior``.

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

With the further steps of :data:`MORE` in as well and the four of :data:`NO_USE` out (``more``), for the NBA:

* Against every step before them: -0.82 (-1.39 to -0.30), 12 of 19 seasons; -0.50 (-1.01 to -0.04), 13. Against
  ``JOINT_IMPACT_PARAMS``: -1.98 (-2.88 to -1.08), 16; -1.54 (-2.39 to -0.68), 15.
* The preseason is the one that matters: -0.89 (-1.39 to -0.45), 17 of 19; -0.55 (-0.92 to -0.25), 16.
* The other four are small, each within 0.07 of zero, and none is clear on both margins: goaltending, the trip's free
  throws, decided games and the longer per-stat forecasts.
* Left out because they came out with the wrong sign or at nothing: the playoffs in the target, the second pass of the
  target, a new coach and the trees.
* An eighth was tried and is left out: stars counting extra, as the spread of ratings within a team. A very bad player
  adds to that spread too, so the fit gained by rating barely used players at about -8. Counted over good players only,
  its amount came out below zero. This fit is therefore a second look at the same seasons.
* Starting every step's prior at zero instead of halfway was tried for both leagues. It was worse by more than the limit
  of 0.05 set beforehand (NBA 0.17 and 0.11, WNBA 0.06 as played), so the fits above stand.
* Height (``height.py``) puts back what the box score misses of tall defenders: 0.17 points per inch on defense. Each
  side's points are then predicted better, -0.13 (-0.22 to -0.06), 13 of 16 seasons, and the margin no worse. The WNBA's
  amount came out at nothing and is not used.

Fitted to next season's lineups as well (``margin_lineup.py``), which is what ``pack`` rates the NBA with. Against the
settings above, height in both:

* The next season's lineups are predicted better: -1.04 (-1.25 to -0.83), 19 of 19 seasons, and -0.60 (-0.74 to -0.46),
  19, over the possessions while the game was undecided. Both in squared points per 100 possessions.
* Margins are level, so this is **no gain on margins**: -0.11 (-0.38 to 0.15), 12 as played; -0.03 (-0.25 to 0.19), 9
  without the luck; 0.01 (-0.14 to 0.16), 8 by side.

For the WNBA only the steps of :data:`WNBA_USES` are in. Against its ``JOINT_IMPACT_PARAMS``: -0.98 (-2.36 to 0.37),
12 of 19; -0.43 (-1.50 to 0.62), 11. So it is better on average and **not shown** to be better, and the steps were picked
on these same seasons.

Height-free (``SDV_JOINT_IMPACT_HEIGHT_FREE=1``), each against the same league's ``JOINT_IMPACT_PARAMS`` without height:

* NBA, the ``more`` stage: -1.83 (-2.73 to -0.95), 16 of 19; -1.54 (-2.37 to -0.68), 15.
* NBA, fitted to next season's lineups as well, against that stage. It is used by the same rule. Lineups:
  -0.88 (-1.06 to -0.70), 19 of 19, and -0.51 (-0.63 to -0.38), 18 while undecided. Margins level:
  -0.06 (-0.31 to 0.18), 9 as played; -0.07 (-0.26 to 0.11), 10 without the luck; 0.01 (-0.13 to 0.14), 9 by side.
* WNBA: -0.96 (-2.45 to 0.47), 11 of 19; -0.52 (-1.65 to 0.56), 10. Better on average and **not shown**.
* Against the NBA rating with height, each as it is rated (``height_free.py``): a little worse on margins and on
  lineups, level on margins without the luck, and none of it clear at 99.5%. No published setting is height-free.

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

from sportsdataverse.nba._joint_impact_build import (  # noqa: E402
    BLEND_DECAY,
    BLEND_SEASONS,
    BLEND_WEIGHT,
    BODY_FEATURES,
    FIRST_TRAVEL_SEASON,
    HEIGHT_SETTINGS,
    SIDES,
    SeasonPack,
    box_with_steps,
    extra_features,
    game_tables,
    lean_by_height,
    luck_gram,
    numbered_plays,
    packed_games,
    same_body,
    season_rows,
    sides,
    stat_line_on,
    whole_ids,
    with_extras,
)
from sportsdataverse.nba.nba_box_prior import (  # noqa: E402
    BOX_PRIOR_FEATURES,
    BoxPriorModel,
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
    preseason_forecast,
)
from sportsdataverse.nba.nba_joint_impact_inputs import (  # noqa: E402
    HUSTLE_FIRST_SEASON,
    LUCK_DECAY,
    LUCK_PAD,
    LUCK_SEASONS,
    TRACKING_MIN_SEASONS,
    tracking_box_prior,
)
from sportsdataverse.nba.nba_joint_impact_steps import (  # noqa: E402
    FADING_PENALTY,
    adjusted_points,
    boosted_box_misses,
    career_blend,
    estimated_impact,
    fading_rapm,
    moved_seasons,
)
from sportsdataverse.nba.nba_possessions import nba_raw_store_season_frame  # noqa: E402
from sportsdataverse.nba.nba_rapm import RAPM_PENALTY  # noqa: E402
from sportsdataverse.nba.nba_stat_combine import fit_stat_combiner  # noqa: E402
from sportsdataverse.nba.nba_stat_pace import PaceInputs, league_on_day  # noqa: E402
from sportsdataverse.nba.nba_stat_role import (  # noqa: E402
    SHOT_MIX_FEATURES,
    RoleInputs,
    schedule_adjusted_games,
)
from tools.models.joint_impact.fit import (  # noqa: E402
    ANCHORS,
    FIRST_FROM,
    GAME_VARIANCE,
    HERE,
    LEAGUES,
    NAMES,
    SEASONS,
    SPREAD,
    START,
    Data,
    compare,
)
from tools.models.player_impact_next_season.score import team_games  # noqa: E402

#: Set to 1, nothing reads a height or a listed position: everyone gets the same ones, the box priors are fitted without
#: them and start from this tool's own ``base`` version, and the rookies' height settings and the points per inch stay
#: at 0. The result files then end in ``_height_free``. An environment variable, so that a pool's workers have it too.
HEIGHT_FREE = os.environ.get("SDV_JOINT_IMPACT_HEIGHT_FREE") == "1"
#: Set to 1 (``SDV_JOINT_IMPACT_OWN_BOX_PRIOR``), the box priors the steps are added to are this tool's own ``base``
#: version, fitted on the panel, and not the published ones, whose models are fitted once a year and so can be older
#: than the possessions. They still read height and position. A height-free run always starts from its own. The result
#: files then end in ``_own_box_prior``.
OWN_PRIOR = HEIGHT_FREE or os.environ.get("SDV_JOINT_IMPACT_OWN_BOX_PRIOR") == "1"
#: The end of a result file's name.
RESULT = "_height_free" if HEIGHT_FREE else "_own_box_prior" if OWN_PRIOR else ""
#: First season with enough earlier ones to fit the per-stat forecasts on.
LINE_ANCHORS = (2004, *ANCHORS)
#: Opening night of the season after the last one; the WNBA's is a guess until its schedule is out.
NEXT_OPENING = {"nba": dt.date(2026, 10, 20), "wnba": dt.date(2027, 5, 14)}
#: First season of the career plus-minus the tracking correction learns from.
TRACKING_TARGET_FROM = 2014
#: The WNBA's runs, ``head_coach_runs.csv`` of the same columns, have to be in the data folder.
COACHES = {
    "nba": "https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-stats-data/main/python/nba_model_publish/data/"
    "nba_head_coach_runs.csv",
}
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
#: The steps a league has no data for. The WNBA publishes no tracking and its preseason has no play-by-play here.
NO_DATA: dict[str, tuple[str, ...]] = {"nba": (), "wnba": ("tracking", "preseason_share")}
#: What the WNBA's seasons support: with every step in, these lowered the error by 0.05 or more both as played and
#: without the shooters' luck, and no other step did.
WNBA_USES = ("luck_share", "free_throw_share", "entry_draft", "entry_age", "entry_height_off", "entry_height_def")
#: Stay at 0 in the ``more`` stage. NBA: with every step in, the first three came out with the wrong sign and the trees
#: at 0.03, and none of the four lowered the error by itself.
NO_USE: dict[str, tuple[str, ...]] = {
    "nba": ("target_playoffs", "second_pass", "coach_speed", "trees"),
    "wnba": tuple(n for n in (*STEPS, *BOXES) if n not in WNBA_USES),
}
ALL = (*NAMES, *STEPS, *BOXES, *OTHERS)
AT = {name: i for i, name in enumerate(ALL)}
FROM = {
    league: np.array([*start, *(a for a, _ in (STEPS | BOXES | OTHERS).values())]) for league, start in START.items()
}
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
    league: str = "nba"

    @property
    def regular(self) -> str:
        """How the id of a regular-season game starts."""
        return LEAGUES[self.league] + "2"

    @property
    def penalty(self) -> float:
        """The ridge penalty of the league's plus-minus."""
        return RAPM_PENALTY[LEAGUES[self.league]]

    def stats(self, kind: str, season: int) -> pl.DataFrame:
        """A season of the ``possessions``, ``pbp`` or ``player_game_logs`` release."""
        stem = {"possessions": "possessions", "pbp": "play_by_play"}.get(kind)
        name = f"{self.league}_{stem}_{season}.parquet" if stem else f"{kind}_{season}.parquet"
        frame = self.file(f"{self.league}_stats_{kind}", name)
        if kind == "pbp" and "possession_number" not in frame.columns:
            frame = numbered_plays(frame, self.stats("possessions", season))
        return frame

    def locations(self, season: int) -> pl.DataFrame | None:
        """Where the season's games were played; None before 2001-02."""
        if season < FIRST_TRAVEL_SEASON:
            return None
        return self.file("game_locations", f"{self.league}_game_locations_{season}.parquet")

    def file(self, tag: str, name: str) -> pl.DataFrame:
        """A release file, downloaded once."""
        reader = Data.__new__(Data)
        reader.league = self.league
        return reader._file(self.data, tag, name)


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


def one_season(job: tuple[Paths, int]) -> int:
    """The season's equations, the sums of each version of the target, its player-games and its shot mix."""
    at, s = job
    if all((at.out / name).exists() for name in (f"mix_{s}.parquet", f"equations_{s}.pkl", f"preseason_{s}.pkl")):
        return s
    every, logs = whole_ids(at.stats("possessions", s)), whole_ids(at.stats("player_game_logs", s))
    plays = {y: at.stats("pbp", y) for y in range(max(SEASONS[0], s - LUCK_SEASONS), s + 1)}
    rows, before = season_rows(every, logs, plays, s, LEAGUES[at.league])
    _save(at.out / f"preseason_{s}.pkl", _equations(before.drop("preseason")) if before.height else None)
    _save(at.out / f"equations_{s}.pkl", _equations(pl.concat([rows, before], how="diagonal_relaxed")))
    if (at.out / f"mix_{s}.parquet").exists():
        return s
    own = rows.filter(pl.col("game_id").str.starts_with(at.regular))
    _save(
        at.out / f"grams_{s}.pkl",
        {
            "luck": luck_gram(own),
            "context": season_gram(adjusted_points(own, context_share=1.0)),
            "playoffs": season_gram(adjusted_points(rows)),
        },
    )
    player_logs, _ = panel_tool._logs(s, at.raw)
    games, mix = game_tables(own, plays[s], player_logs, at.locations(s), s)
    _write(at.out / f"games_{s}.parquet", games)
    _write(at.out / f"mix_{s}.parquet", mix)
    return s


def _stacked(at: Paths, name: str) -> pl.DataFrame:
    return pl.concat([pl.read_parquet(at.out / f"{name}_{s}.parquet") for s in SEASONS], how="vertical_relaxed")


def _static(at: Paths) -> pl.DataFrame:
    """Every player's height and listed position; the same for everyone where :data:`HEIGHT_FREE`."""
    static = pl.read_parquet(at.panel / "static.parquet")
    return same_body(static) if HEIGHT_FREE else static


def _bio(at: Paths) -> pl.DataFrame:
    return pl.read_parquet(at.panel / "ages.parquet").join(_static(at), on="player_id", how="left")


def adjusted_games(at: Paths) -> None:
    """Every player-game with home court, rest and opponent taken out."""
    path = at.out / "adjusted_games.parquet"
    if not path.exists():
        games = _stacked(at, "games").sort("player_id", "game_date", "game_id")
        _write(path, schedule_adjusted_games(games, _stacked(at, "mix")))


def _coaches(at: Paths) -> pl.DataFrame:
    """Every run of games of a head coach, downloaded once."""
    path = at.data / at.league / "head_coach_runs.csv"
    if not path.exists():
        part = path.with_suffix(f".{os.getpid()}.part")
        pl.read_csv(COACHES[at.league], schema_overrides={"coach_id": pl.Utf8}).write_csv(part)
        part.replace(path)
    return pl.read_csv(path, schema_overrides={"coach_id": pl.Utf8})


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
    first = dict(span.select("season", "a").iter_rows()) | {SEASONS[-1] + 1: NEXT_OPENING[at.league]}
    last = dict(span.select("season", "b").iter_rows())
    for s in years:
        for name, day, season in (("end", last[s] + dt.timedelta(days=1), s), ("next", first[s + 1], s + 1)):
            _write(at.out / f"{kind}_{name}_{s}.parquet", stat_line_on(games, inputs, combiner, day, season))
    return anchor


def one_line(job: tuple[Paths, int]) -> int:
    """The box prior's features of a season from those lines, the shot-mix features and goaltending."""
    at, s = job
    if (at.out / f"features_more_next_{s}.parquet").exists():
        return s
    player_logs, team_logs = panel_tool._logs(s, at.raw)
    rows = panel_tool._poss(s, str(at.data / at.league))
    ages = pl.read_parquet(at.panel / "ages.parquet").filter(pl.col("season") == s)
    static = _static(at)
    bio = ages.join(static, on="player_id", how="left")
    games = _stacked(at, "games").sort("player_id", "game_date", "game_id").filter(pl.col("season") <= s)
    end: dt.date = games["game_date"].max()
    extras = extra_features(games, _stacked(at, "mix"), static, at.stats("pbp", s), s, end + dt.timedelta(days=1))
    for name, source in (("end", "line"), ("next", "line"), ("more_end", "more"), ("more_next", "more")):
        when = name.removeprefix("more_")
        line = pl.read_parquet(at.out / f"{source}_{when}_{s}.parquet")
        older = bio.with_columns(pl.col("age") + 1) if when == "next" else bio
        features = box_prior_features(player_logs, team_logs, rows, older, pad_poss=panel_tool.LG.pad_poss, line=line)
        _write(at.out / f"features_{name}_{s}.parquet", with_extras(features, extras, s))
    return s


class BoxFits:
    """Fits the versions of a season's box prior on the other seasons it may read."""

    #: The features each version on the per-stat forecasts reads, and which forecasts.
    LINES = {
        "line": ("", list(BOX_PRIOR_FEATURES)),
        "shot_mix": ("", [*BOX_PRIOR_FEATURES, *SHOT_MIX_FEATURES]),
        "line_more": ("more_", list(BOX_PRIOR_FEATURES)),
        "goaltends": ("", [*BOX_PRIOR_FEATURES, *SHOT_MIX_FEATURES, *GOALTENDING_FEATURES]),
    }
    KEYS = ["player_id", "season"]

    @classmethod
    def names(cls, name: str = "") -> list[str] | None:
        """The features of a version, of one on the season's own rates by default: None for the box prior's own."""
        names = cls.LINES[name][1] if name else list(BOX_PRIOR_FEATURES)
        if HEIGHT_FREE:
            return [n for n in names if n not in BODY_FEATURES]
        return names if name else None

    def __init__(self, at: Paths, season: int) -> None:
        self.at, self.season = at, season
        self.grams = {t: panel_tool._gram(at.panel, t) for t in SEASONS}
        self.ages = pl.read_parquet(at.panel / "ages.parquet")
        self.train = box_prior_training_seasons(season, self.grams)
        assert season not in self.train
        self.window = {t: self.features("window", t) for t in self.train}
        self.plain = self.target(self.grams)

    def features(self, kind: str, season: int) -> pl.DataFrame:
        """What a version reads of a season: ``window``, or ``end`` and ``next`` after the forecasts' prefix."""
        if kind == "window":
            return pl.read_parquet(self.at.panel / f"feat_{season}.parquet")
        return pl.read_parquet(self.at.out / f"features_{kind}_{season}.parquet")

    def target(self, by: dict[int, SeasonGram], toward: pl.DataFrame | None = None) -> pl.DataFrame:
        """The long-run rating the versions learn to say."""
        grams = {t: by[t] for t in self.train}
        found = career_rapm_target(
            grams, self.ages, seasons=self.train, center=self.season, penalty=self.at.penalty, toward=toward
        )
        return found.select(*self.KEYS, "o_target", "d_target")

    def rows(self, kind: str) -> pl.DataFrame:
        """The forecasts' features of every season learned from, with the long-run rating."""
        return pl.concat([self.features(f"{kind}end", t) for t in self.train]).join(
            self.plain, on=self.KEYS, how="inner"
        )

    def on_window(self, goal: pl.DataFrame) -> BoxPriorModel:
        """A version on the season's own rates."""
        rows = pl.concat([self.window[t] for t in self.train]).join(goal, on=self.KEYS, how="inner")
        return train_box_prior(rows, season=self.season, features=self.names())

    def on_targets(self, names: Iterable[str]) -> dict[str, BoxPriorModel]:
        """The versions of another target."""
        other = {t: _load(self.at.out / f"grams_{t}.pkl") for t in self.train}
        return {f"target_{n}": self.on_window(self.target({t: other[t][n] for t in self.train})) for n in names}

    def on_line(self, name: str) -> BoxPriorModel:
        """A version on the per-stat forecasts."""
        return train_box_prior(self.rows(self.LINES[name][0]), season=self.season, features=self.names(name))

    def second(self, first: BoxPriorModel) -> BoxPriorModel:
        """The version whose target is shrunk toward what the first one says instead of zero."""
        said = [sides(apply_box_prior(self.window[t], first), t, ["o_toward", "d_toward"]) for t in self.train]
        toward = pl.concat(said).group_by("player_id").agg(pl.col("o_toward", "d_toward").mean()).sort("player_id")
        return self.on_window(self.target(self.grams, toward))

    def said(self, model: BoxPriorModel, kind: str = "window") -> pl.DataFrame:
        """A version's box priors of the season."""
        return sides(apply_box_prior(self.features(kind, self.season), model), self.season)

    def both(self, name: str, model: BoxPriorModel) -> dict[str, pl.DataFrame]:
        """A version's box priors of the season and those of next season's forecasts."""
        kind = self.LINES[name][0]
        return {name: self.said(model, f"{kind}end"), f"{name}_next": self.said(model, f"{kind}next")}


def one_box(job: tuple[Paths, int]) -> int:
    """Every version of a season's box prior, learned from the other seasons it may read."""
    at, s = job
    if (at.out / f"boxes_{s}.pkl").exists():
        return s
    fits = BoxFits(at, s)
    out = {"base": fits.said(fits.on_window(fits.plain))}
    out |= {n: fits.said(m) for n, m in fits.on_targets(("luck", "context", "playoffs")).items()}
    mixed = fits.on_line("shot_mix")
    out |= fits.both("line", fits.on_line("line")) | fits.both("shot_mix", mixed)
    fitted = pl.concat([sides(apply_box_prior(fits.features("end", t), mixed), t, ["_o", "_d"]) for t in fits.train])
    missed = (
        fits.rows("")
        .join(fitted, on=fits.KEYS)
        .with_columns(o_miss=pl.col("o_target") - pl.col("_o"), d_miss=pl.col("d_target") - pl.col("_d"))
    )
    names = fits.names("shot_mix")
    assert names is not None
    found = boosted_box_misses(missed, fits.features("end", s), names, season=s)
    out["trees"] = found.rename({"o_boost": SIDES[0], "d_boost": SIDES[1]})
    _save(at.out / f"boxes_{s}.pkl", out)
    return s


def one_more_box(job: tuple[Paths, int]) -> int:
    """The versions of a season's box prior that only the ``more`` stage reads, against those of :func:`one_box`."""
    at, s = job
    fits = BoxFits(at, s)
    out = {"second_pass": fits.said(fits.second(fits.on_window(fits.plain)))}
    for name in ("line_more", "goaltends"):
        out |= fits.both(name, fits.on_line(name))
    _save(at.out / f"more_boxes_{s}.pkl", out)
    return s


class Steps(Data):
    """Every season's equations, box priors and next season's games."""

    #: What :meth:`box` adds for every inch of height; ``margin_lineup.py`` sets it.
    per_inch: dict[str, float] = {}

    def __init__(self, at: Paths) -> None:
        self.league = at.league
        self.ages = pl.read_parquet(at.panel / "ages.parquet").select("player_id", "season", "age")
        impact = [at.file(f"{at.league}_player_impact", f"{at.league}_player_impact_{s}.parquet") for s in SEASONS]
        self.impact = (
            pl.concat(impact, how="diagonal_relaxed")
            .filter(pl.col("season_type") == "Regular Season")
            .with_columns(pl.col("season").cast(pl.Int64))
        )
        self.equations = {s: _load(at.out / f"equations_{s}.pkl") for s in SEASONS}
        boxes = [_load(at.out / f"boxes_{s}.pkl") | _load(at.out / f"more_boxes_{s}.pkl") for s in SEASONS]
        self.preseason = {s: _load(at.out / f"preseason_{s}.pkl") for s in SEASONS}
        self.boxes = {name: pl.concat([b[name] for b in boxes]) for name in boxes[0]}
        #: The box priors the steps are added to: the published ones or, where :data:`OWN_PRIOR`, our own.
        self.plain = (self.boxes["base"] if OWN_PRIOR else self.impact).select("player_id", "season", *SIDES)
        grams = {s: panel_tool._gram(at.panel, s) for s in SEASONS}
        if "tracking" not in NO_DATA[at.league]:
            self.boxes["tracking"] = self._tracked(at, grams)
        self.players = self._players(at)
        self.fading = {
            s: fading_rapm(
                _without_luck(at, [t for t in SEASONS if s - BLEND_SEASONS < t <= s]),
                s,
                decay=BLEND_DECAY,
                penalty=FADING_PENALTY * at.penalty / RAPM_PENALTY["00"],
            )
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
            known = self.plain if OWN_PRIOR else self.impact
            out.append(tracking_box_prior(known, tracking, hustle, goal, s).select("player_id", "season", *SIDES))
        return pl.concat(out, how="vertical_relaxed")

    def _players(self, at: Paths) -> pl.DataFrame:
        index = nba_raw_store_season_frame("playerindex", SEASONS[-1], None, raw_store_dir=at.raw)
        assert index is not None
        picks = index.select(
            pl.col("person_id").cast(pl.Int64).alias("player_id"),
            pl.col("draft_number").cast(pl.Float64, strict=False).alias("draft_pick"),
        ).unique("player_id", keep="first", maintain_order=True)
        static = _static(at).select("player_id", "height_in")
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
        box = box_with_steps(self.plain, self.boxes, {n: float(x[AT[n]]) for n in BOXES})
        return lean_by_height(box, self.players, self.per_inch, LEAGUES[self.league])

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
        state = rated[season][1].with_columns(pl.lit(LEAGUES[self.league]).alias("league_id"))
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
        raw = whole_ids(at.stats("player_game_logs", s))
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
    v["trip_share"] = min(v["trip_share"], 1.0 - v["free_throw_share"])  # both take out the same free-throw points
    first = [*np.exp(x[:6]), 1.0 / (1.0 + np.exp(-x[6])), *x[7:13]]
    return JointImpactParams(
        **{n: float(a) for n, a in zip(NAMES, first, strict=True)}, **{n: float(v[n]) for n in STEPS}
    )


_DATA: Steps | None = None


def _open(at: Paths) -> None:
    global _DATA
    _league(at.league)
    _DATA = Steps(at)


def _league(name: str) -> None:
    """The panel tool keeps its league in a global, one for each process."""
    panel_tool.LG = panel_tool.LEAGUES[name]


def _misses(job: tuple[np.ndarray, int]) -> np.ndarray:
    assert _DATA is not None
    x, target = job
    p, rated = to_params(x), _DATA.rate(x, target - 1)
    star = float(x[AT["star"]])
    return np.concatenate(
        [_DATA.misses(s, _DATA.forecast(s, rated, p), star) for s in range(FIRST_FROM[_DATA.league], target)]
    )


def fit(
    target: int,
    start: np.ndarray,
    pool: Any,
    steps: int = 4,
    held: tuple[str, ...] = (),
) -> tuple[np.ndarray, tuple[np.ndarray, ...]]:
    """The settings that best predict every season through ``target``, and the slopes there.

    The same search as ``fit.py``'s, started at ``start`` with the prior around :data:`FROM`. Those of ``held`` stay at 0.
    """
    assert _DATA is not None
    gv, centre, width, x = GAME_VARIANCE[_DATA.league], FROM[_DATA.league], 0.1 * WIDE, start.copy()
    free = [AT[n] for n in SHARES]
    on = np.array([i for i, n in enumerate(ALL) if n not in held])
    x[[AT[n] for n in held]] = 0.0

    def loss(e: np.ndarray, at: np.ndarray) -> float:
        return float(e @ e / (2 * gv) + 0.5 * (((at - centre) / WIDE)[on] ** 2).sum())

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
        step = -np.linalg.solve(left, slope.T @ here / gv + (x - centre) / WIDE**2).clip(-1.5 * WIDE, 1.5 * WIDE)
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
    names: tuple[str, ...],
    x: np.ndarray,
    at: tuple[np.ndarray, ...],
    held: tuple[str, ...] = (),
) -> np.ndarray:
    """The settings with ``names`` at zero and the others, but those of ``held``, moved one step to make up for it."""
    here, e, slope = at
    assert _DATA is not None
    gv, centre = GAME_VARIANCE[_DATA.league], FROM[_DATA.league]
    off = np.array([AT[n] for n in dict.fromkeys((*names, *held))])
    on = np.setdiff1d(np.arange(len(x)), off)
    left, right = slope.T @ slope / gv, slope.T @ e / gv
    gone = -here[off]
    step = -np.linalg.solve(
        left[np.ix_(on, on)] + np.diag(1 / WIDE[on] ** 2),
        right[on] + left[np.ix_(on, off)] @ gone + (here[on] - centre[on]) / WIDE[on] ** 2,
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
        rated = _DATA.rate(FROM[_DATA.league], last, box, p)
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
    t0, prefix = time.time(), "more_" if more else ""
    held = (*LEFT_OUT, *(NO_USE[at.league] if more else MORE), *NO_DATA[at.league])
    held += HEIGHT_SETTINGS if HEIGHT_FREE else ()
    _open(at)
    assert _DATA is not None
    print("data", round(time.time() - t0), flush=True)
    layout = f"{zlib.crc32(' '.join((*ALL, *held)).encode()):08x}"  # a fit of other settings is never picked up
    with mp.get_context("spawn").Pool(workers, _open, (at,)) as pool:
        solved, start = {}, FROM[at.league]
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
    found["plain"] = _earlier("plain", f"result_{at.league}.json")
    if at.league == "nba" and not HEIGHT_FREE:  # its tracking correction is the one of the published box priors
        found["optional"] = _earlier("optional", "result_nba_optional.json")
    if more and (at.out / "found.pkl").exists():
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
    path = HERE / f"result_{at.league}_{'more_steps' if more else 'every_step'}{RESULT}.json"
    partial = path.with_suffix(f".{os.getpid()}.part")
    partial.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")
    partial.replace(path)
    print("done", round(time.time() - t0), flush=True)


def _settled(league: str) -> tuple[JointImpactParams, dict[str, float], dict[str, float], dict[str, float]]:
    """The settings, the box amounts, the blend and the points per inch a league is rated with.

    They are those of ``margin_lineup.py`` where its rule let them in, else of the ``more`` stage and ``height.py``.
    """

    def saved(stage: str) -> dict[str, Any]:
        path = HERE / f"result_{league}_{stage}{RESULT}.json"
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}

    found = saved("margin_lineup")
    if not found.get("used"):
        found = saved("more_steps") | {"per_inch": {} if HEIGHT_FREE else saved("height")["per_inch"]}
    amounts = {n: v for n, v in found["box_amounts"].items() if n in BOXES and v}
    return JointImpactParams(**found["settings"]), amounts, found["blend"], found["per_inch"]


def _combiner(at: Paths, kind: str, learned: int) -> Any:
    """A per-stat forecast fitted on the seasons before ``learned``, kept in the output folder."""
    path = at.out / f"combiner_{kind}_{learned}.pkl"
    if not path.exists():
        games, mix = pl.read_parquet(at.out / "adjusted_games.parquet"), _stacked(at, "mix")
        if kind == "line":
            inputs = RoleInputs(games, _bio(at), mix, season=learned)
        else:
            inputs = PaceInputs(league_on_day(games), _bio(at), mix, _coaches(at), season=learned)
        _save(path, fit_stat_combiner(inputs, learned))
    return _load(path)


def _box_models(at: Paths, season: int, amounts: dict[str, float]) -> dict[str, BoxPriorModel]:
    """The versions of the season's box prior that the amounts read."""
    fits = BoxFits(at, season)
    models = {"base": fits.on_window(fits.plain)}
    if not amounts:
        return models
    models |= {n: fits.on_line(n) for n in ("line", "line_more")}
    targets = [n.removeprefix("target_") for n in amounts if n.startswith("target_")]
    models |= {n: m for n, m in fits.on_targets(targets).items()}
    if {"shot_mix", "goaltends"} & amounts.keys():
        models["shot_mix"] = fits.on_line("shot_mix")
    if "goaltends" in amounts:
        models["goaltends"] = fits.on_line("goaltends")
    if "second_pass" in amounts:
        models["second_pass"] = fits.second(models["base"])
    return models


def pack(at: Paths, season: int, learned: int, season_games: int = 0) -> None:
    """Write ``pack_{season}.zip``, what :class:`SeasonBuild` rates the season from, and the ratings before it.

    Args:
        at: Where the other stages left their files.
        season: The season to rate; every season before it has to be in ``SEASONS``.
        learned: The season the per-stat forecasts are fitted for, ``season`` unless an older fit is asked for.
        season_games: The regular-season games the season is scheduled to have, for newcomers on a day in the middle
            of it; 0 reads their possessions as they are.
    """
    p, amounts, blend, lean = _settled(at.league)
    if "trees" in amounts:
        raise ValueError("a pack has no trees: fit with them in NO_USE")
    _open(at)
    data = _DATA
    assert data is not None
    x = np.zeros(len(ALL))
    for n, v in amounts.items():
        x[AT[n]] = v
    box, past = lean_by_height(data.box(x), data.players, lean, LEAGUES[at.league]), [s for s in SEASONS if s < season]
    rated = data.rate(x, season - 1, box, p)
    grams = _without_luck(at, past)
    penalty = FADING_PENALTY * at.penalty / RAPM_PENALTY["00"]
    done = []
    for s in past[1:]:
        recent = {t: g for t, g in grams.items() if s - BLEND_SEASONS < t <= s}
        fading = fading_rapm(recent, s, decay=blend["decay"], penalty=penalty)
        done.append(career_blend(rated[s][0], fading, box, weight=blend["weight"]).select(rated[s][0].columns))
    _write(at.out / f"ratings_before_{season}.parquet", pl.concat(done))
    goal = None
    if "tracking" in amounts:
        years = range(TRACKING_TARGET_FROM, season)
        own = {t: panel_tool._gram(at.panel, t) for t in years}
        goal = career_rapm_target(own, data.ages, seasons=years, center=season)
    games = _stacked(at, "games").sort("player_id", "game_date", "game_id")
    opened = dict(games.group_by("season").agg(pl.col("game_date").min()).iter_rows())
    after = {**opened, SEASONS[-1] + 1: NEXT_OPENING[at.league]}
    SeasonPack(
        season=season,
        league_id=LEAGUES[at.league],
        learned=learned,
        settings=dataclasses.asdict(p),
        amounts=amounts,
        blend=blend,
        pad_poss=panel_tool.LG.pad_poss,
        next_opening=(after.get(season + 1) or after[season] + dt.timedelta(days=364)).isoformat(),
        belief=rated[season - 1][1],
        models=_box_models(at, season, amounts),
        combiners={kind: _combiner(at, kind, learned) for kind in ("line", "more")} if amounts else {},
        games=packed_games(games.filter(pl.col("season") < season)),
        mix=pl.concat([pl.read_parquet(at.out / f"mix_{s}.parquet") for s in past], how="vertical_relaxed"),
        ages=data.ages.filter(pl.col("season") < season),
        grams={t: g for t, g in grams.items() if t > season - BLEND_SEASONS},
        goal=goal,
        per_inch=lean,
        season_games=season_games,
        height_free=HEIGHT_FREE,
        own_box_prior=OWN_PRIOR and not HEIGHT_FREE,
        priors=data.plain.filter(pl.col("season") < season) if OWN_PRIOR else None,
    ).save(at.out / f"pack_{season}.zip")


def main(argv: list[str] | None = None) -> None:
    """Run one stage."""
    ap = argparse.ArgumentParser()
    ap.add_argument("stage", choices=("seasons", "lines", "boxes", "fit", "more", "pack"))
    for name in ("panel", "data", "out"):
        ap.add_argument(f"--{name}", type=Path, required=True)
    ap.add_argument("--league", choices=tuple(LEAGUES), default="nba")
    ap.add_argument("--raw", default="", help="the raw store, a checkout or its address")
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--season", type=int, default=SEASONS[-1] + 1, help="the season a pack is for")
    ap.add_argument("--learned", type=int, help="the season its per-stat forecasts are fitted for; default --season")
    ap.add_argument("--season-games", type=int, default=0, help="a pack's scheduled regular-season games; 0 for none")
    args = ap.parse_args(argv)
    at = Paths(args.panel, args.data, args.out, args.raw or panel_tool.LEAGUES[args.league].raw, args.league)
    at.out.mkdir(parents=True, exist_ok=True)
    if args.stage in ("fit", "more"):
        run_fit(at, args.workers, args.stage == "more")
        return
    if args.stage == "pack":
        pack(at, args.season, args.learned or args.season, args.season_games)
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
    with mp.get_context("spawn").Pool(args.workers, _league, (args.league,)) as pool:
        for work, keys in plan[args.stage]:
            for key in pool.imap_unordered(work, [(at, k) for k in keys], chunksize=1):
                print(work.__name__, key, round(time.time() - t0), flush=True)


if __name__ == "__main__":
    main()
