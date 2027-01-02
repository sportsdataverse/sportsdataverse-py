"""The joint college rating (register rows ACC-2026-0426 and ACC-2026-0728): fit, score, rate. Switched off: it publishes nothing.

The rule was written before any result (2027-01-02): which seasons, which scores, what counts as better. Seasons are
ending years.

* ``fit``   -- the settings, on everything through 2022.
* ``score`` -- walk forward on 2016 to 2020 and 2022, settings fitted on earlier seasons only, beside the remodeled
  ratings and the published blend. ``--without`` takes one step out and fits again. Those seasons chose the other
  ratings too, so this is development and no fair test. 2023 to 2026 are used up and 2027 is sealed: both are refused.
* ``rate``  -- a season's table. Not a test.

``--root`` is the folder of ``cbb_rating_remodel.run``; conferences are added to it from ESPN's schedules.

Usage::

    uv run python -m tools.models.cbb_joint_impact.run fit --root DIR --league mens --out settings.json
    uv run python -m tools.models.cbb_joint_impact.run score --root DIR --league mens --out scores.json
    uv run python -m tools.models.cbb_joint_impact.run rate --root DIR --settings settings.json --seasons 2022 --out D
"""

from __future__ import annotations

import argparse
import importlib
import json
import sys
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from tools.models.cbb_blended_rating.data import _read
from tools.models.cbb_joint_impact import fit, inputs, model
from tools.models.cbb_rating_remodel import rivals, score
from tools.models.cbb_rating_remodel import run as remodel
from tools.models.cbb_rating_remodel.inputs import Array, Ints
from tools.models.cbb_rating_remodel.model import Fit, Settings, Team
from tools.models.cbb_rating_remodel.walk import Walked, walk

FIRST_SEASON = 2011  #: 2010's lineups hold a player who doesn't exist
LAST_FITTED = 2022
TARGETS = (2013, 2014, 2015, 2016, 2017, 2018, 2019, 2020, 2022)  #: 2021 was short and started late
#: Scored season: the last season its settings were fitted on.
ANCHORS = {2016: 2015, 2017: 2015, 2018: 2017, 2019: 2017, 2020: 2019, 2022: 2019}
READING = "box"  #: both leagues: it had the lower fitting loss through 2015
#: Steps switched off, by :data:`fit.WITHOUT`. Women's ratings were better without the transfer step, by the pass rule.
OFF: dict[str, tuple[str, ...]] = {"mens": (), "womens": ("transfers",)}


@dataclass
class Built:
    """Everything a step needs."""

    data: remodel.Loaded
    years: dict[int, model.Year]
    people: np.ndarray
    read: dict[int, Walked]


def held_settings(league: str, without: str | None = None) -> dict[str, float]:
    """What the search leaves alone: the steps switched off in ``league``, and one more for a trial."""
    return {k: v for step in (*OFF[league], *([without] if without else [])) for k, v in fit.WITHOUT[step].items()}


def conference_games(root: Path, league: str, season: int) -> pl.DataFrame:
    """ESPN's schedule of a season: ``game_id, home_conference_id, away_conference_id``."""
    path = root / f"conferences_{season}.parquet"
    if not path.is_file():
        lg = remodel.code(league)
        schedule = getattr(importlib.import_module(f"sportsdataverse.{lg}"), f"load_{lg}_schedule")([season])
        schedule.select("game_id", "home_conference_id", "away_conference_id").write_parquet(path)
    return pl.read_parquet(path)


def box_settings(k: Settings) -> Settings:
    """The remodel's settings for a starting value that reads this season's box score and heights, nothing else."""
    return replace(k, use=inputs.READINGS[READING], earlier=())


def class_years(data: remodel.Loaded) -> dict[int, Ints]:
    """:func:`inputs.class_years` of every season loaded."""
    return {
        y: inputs.class_years(
            data.rosters[y], data.careers.filter(pl.col("season") == y).select("player_id", "person_id"), s.people
        )
        for y, s in data.arrays.items()
    }


def build(root: Path, league: str, seasons: list[int], k: Settings) -> Built:
    """Load ``seasons`` and read their box scores, walk forward."""
    data = remodel.load(root, league, seasons)
    columns = ["contest_id", "home", "away", "espn_game_id"]
    conference = {
        y: inputs.conferences(_read(root, league, "possessions", y).select(columns), conference_games(root, league, y))
        for y in seasons
    }
    read = walk(data.arrays, box_settings(k), start=FIRST_SEASON)[0]
    years, people = inputs.years(data.arrays, read, class_years(data), conference, k.team_carry)
    return Built(data, years, people, read)


def as_fit(r: model.Rated, look: model.Look, team: Team, seen: Fit) -> Fit:
    """Ratings in the remodel's shape, each side's average by possessions moved to zero."""
    o, d = (float(np.average(v, weights=w)) for v, w in ((r.o, look.poss[0]), (r.d, look.poss[1])))
    level = r.level + 5.0 * o - 5.0 * d
    return Fit(r.o - o, r.d - d, seen.start_o, seen.start_d, level, r.home, team, seen.stints, seen.minutes)


def rated_seasons(b: Built, p: model.Params, seasons: list[int]) -> dict[int, Walked]:
    """Each season as of February 1, and the one before it at its end, all from one setting."""
    run = model.run({y: v for y, v in b.years.items() if y <= max(seasons)}, p, len(b.people), tuple(seasons))
    out = {}
    for y in seasons:
        feb, end = b.read[y].feb, b.read[y - 1].end
        assert feb is not None
        out[y] = Walked(
            as_fit(run[y]["feb"], b.years[y].looks["feb"], feb.team, feb),
            as_fit(run[y - 1]["end"], b.years[y - 1].looks["end"], end.team, end),
        )
    return out


def walk_forward(b: Built, held: dict[str, float], workers: int) -> tuple[dict[int, Walked], dict[int, Any]]:
    """Every scored season from settings fitted on earlier ones, and those settings by last fitted season."""
    problem = fit.problem_of(b.data.arrays, b.years, len(b.people))
    out: dict[int, Walked] = {}
    chosen: dict[int, Any] = {}
    for anchor in sorted(set(ANCHORS.values())):
        targets = tuple(y for y in TARGETS if y <= anchor)
        p, losses = fit.solve(problem, targets, targets, held=held, workers=workers)
        chosen[anchor] = {"settings": asdict(p), "loss": losses[-1]}
        out.update(rated_seasons(b, p, [y for y, last in ANCHORS.items() if last == anchor]))
    return out, chosen


def misses(b: Built, walked: dict[int, Walked]) -> list[dict[int, score.Miss]]:
    """Later games and next season. ``Walked.end`` is the season before, as :func:`rated_seasons` leaves it."""
    later, following = {}, {}
    for y, w in walked.items():
        assert w.feb is not None
        later[y] = score.later_games(b.data.arrays[y], w.feb)
        following[y] = score.next_season(b.data.arrays[y], w.end)
    return [later, following]


def scores(b: Built, league: str, versions: dict[str, Settings], held: dict[str, float], workers: int) -> Any:
    """The joint rating against each rival on the same possessions."""
    arrays, scored = b.data.arrays, sorted(ANCHORS)
    mine, chosen = walk_forward(b, held, workers)
    old = {f"remodeled_{name}": walk(arrays, k)[0] for name, k in versions.items()}
    linked = {y: s for y, s in b.data.seasons.items() if y > FIRST_SEASON}
    old["published_blend"] = rivals.published_blend(linked, arrays, remodel.published_constants(league), scored)
    theirs = {name: misses(b, {y: Walked(w[y].feb, w[y - 1].end) for y in scored}) for name, w in old.items()}
    return {
        "against": {name: remodel.verdict(misses(b, mine), m) for name, m in theirs.items()},
        "fitted_through": chosen,
    }


def table(b: Built, season: int, r: model.Rated) -> pl.DataFrame:
    """One row a player. How sure a rating is stays out: its range was never checked against what happened."""
    s, look, end = b.data.arrays[season], b.years[season].looks["end"], b.read[season].end
    f = as_fit(r, look, end.team, end)
    names = b.data.rosters[season].select(pl.col("player_id").cast(pl.Utf8), "player")
    links = b.data.careers.filter(pl.col("season") == season).join(names, on="player_id", how="inner")
    first = links.select("person_id", "player").unique("person_id", keep="first", maintain_order=True)
    poss: Array = look.poss
    return (
        pl.DataFrame(
            {
                "season": np.full(len(s.people), season, dtype=np.int64),
                "person_id": s.people,
                "team": [s.teams[t] for t in s.team],
                "offense": f.o,
                "defense": f.d,
                "net": f.o + f.d,
                "off_poss": poss[0].astype(np.int64),
                "def_poss": poss[1].astype(np.int64),
            }
        )
        .join(first, on="person_id", how="left", maintain_order="left")
        .sort("net", descending=True)
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("step", choices=("fit", "score", "rate"))
    ap.add_argument("--root", type=Path, required=True, help="folder of release files; missing ones are downloaded")
    ap.add_argument("--league", choices=("mens", "womens"), default="mens")
    ap.add_argument("--settings", type=Path, help="rate only")
    ap.add_argument("--seasons", type=int, nargs="+", default=[], help="rate only")
    ap.add_argument("--without", choices=sorted(fit.WITHOUT), help="score only: fit and score with a step taken out")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    if a.step == "rate" and (a.settings is None or not a.seasons or min(a.seasons) <= FIRST_SEASON):
        ap.error(f"rate needs --settings and --seasons, {FIRST_SEASON + 1} or later")
    if a.without and a.step != "score":
        ap.error("--without goes with score")
    saved = remodel.PUBLISHED.parent / "cbb_rating_remodel" / f"settings_{a.league}.json"
    versions = remodel.read_settings(saved, a.league)["versions"]
    last = max(a.seasons) if a.step == "rate" else LAST_FITTED
    given = read_settings(a.settings, a.league) if a.step == "rate" else None  # before the slow part
    b = build(a.root, a.league, list(range(FIRST_SEASON, last + 1)), versions["blend"])
    if given is not None:
        run = model.run(b.years, given, len(b.people))
        a.out.mkdir(parents=True, exist_ok=True)
        for y in sorted(a.seasons):
            table(b, y, run[y]["end"]).write_parquet(a.out / f"joint_{a.league}_{y}.parquet")
        return 0
    if a.step == "fit":
        problem = fit.problem_of(b.data.arrays, b.years, len(b.people))
        p, losses = fit.solve(problem, TARGETS, TARGETS, held=held_settings(a.league), workers=a.workers)
        payload = {"league": a.league, "fitted_on": TARGETS, "settings": asdict(p), "loss": losses[-1]}
    else:
        held = held_settings(a.league, a.without)
        payload = {"league": a.league, "without": a.without, **scores(b, a.league, versions, held, a.workers)}
    a.out.write_text(json.dumps(payload, indent=1) + "\n", encoding="utf-8")
    print(f"wrote {a.out}")
    return 0


def read_settings(path: Path, league: str) -> model.Params:
    """Saved settings of ``league``."""
    saved = json.loads(path.read_text(encoding="utf-8"))
    if saved["league"] != league:
        raise SystemExit(f"these settings are the {saved['league']} ones, not the {league}")
    values: dict[str, Any] = {k: tuple(v) if isinstance(v, list) else v for k, v in saved["settings"].items()}
    return model.Params(**values)


if __name__ == "__main__":
    sys.exit(main())
