"""The remodeled college ratings (register rows ACC-2026-0236, ACC-2026-0497, ACC-2026-0729): fit, score, rate, final.

Two versions come out of one model: ``blend``, which reads everything, and ``rapm``, lineup results with a box score
prior. The pass rule was written before any result (2026-12-31) and is :func:`score.passes`. Seasons are ending years.
This builds and tests ratings; it publishes nothing.

* ``fit``   -- the settings the study left to be fitted, on 2013 to 2018, and how the ranges hold later.
* ``score`` -- both versions against the two published recipes, walk forward, on 2016 to 2020 and 2022. Seasons 2023
  to 2026 are reported apart: they were looked at many times and prove nothing.
* ``rate``  -- season tables in the published blend's columns. Not a test.
* ``final`` -- the one fair test: the games of 2027 after February 1. It needs committed settings fitted on the
  corrected possessions, waits for the season to end, and refuses to run twice.

``--root`` holds the release files (missing ones are downloaded) and two files made from them: ``careers.parquet``
(the player links) and ``neutral_{season}.parquet``. ``--producer`` is the ``ops`` folder of a checkout of
``ncaa-mbb-hoops-data``, whose box prior module builds the three-season rival; without it ``score`` leaves that rival
out and ``final`` stops.

Usage::

    uv run python -m tools.models.cbb_rating_remodel.run fit --root DIR --out settings.json [--corrected]
    uv run python -m tools.models.cbb_rating_remodel.run score --root DIR --settings settings.json --out scores.json
    uv run python -m tools.models.cbb_rating_remodel.run rate --root DIR --settings settings.json --seasons 2026 --out D
    uv run python -m tools.models.cbb_rating_remodel.run final --root DIR --settings settings.json --out result.json
"""

from __future__ import annotations

import argparse
import importlib
import json
import subprocess
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from tools.models.cbb_blended_rating import rate as tables
from tools.models.cbb_blended_rating.data import BOX, DATASETS, Season, _read, build_season
from tools.models.cbb_blended_rating.model import Constants, Rating
from tools.models.cbb_blended_rating.run import frozen_constants, name_changes
from tools.models.cbb_rating_remodel import rivals, score
from tools.models.cbb_rating_remodel.fit import fit_all, with_settings
from tools.models.cbb_rating_remodel.inputs import Stints, season_arrays, three_point_chances
from tools.models.cbb_rating_remodel.model import Fit, Settings
from tools.models.cbb_rating_remodel.walk import FIRST, FITTED, Walked, walk

FIRST_SEASON = 2011
#: Links are built on every season there is, one before the first rated one included: later seasons settle earlier links.
LINKED = tuple(range(2010, 2028))
CHOICE = (2016, 2017, 2018, 2019, 2020, 2022)
USED_UP = (2023, 2024, 2025, 2026)
FINAL = 2027
PUBLISHED = Path(__file__).resolve().parents[1] / "cbb_blended_rating"


@dataclass
class Loaded:
    """Every season in both shapes, and what the tables and the rival need."""

    seasons: dict[int, Season]
    arrays: dict[int, Stints]
    careers: pl.DataFrame
    rosters: dict[int, pl.DataFrame]
    boxes: dict[int, pl.DataFrame]
    threes: pl.DataFrame
    neutral: dict[int, pl.DataFrame]

    def half(self, parity: int) -> dict[int, Stints]:
        """The seasons from games with an odd (1) or even (0) contest id only."""
        return arrays(self, parity)


def code(league: str) -> str:
    return "wbb" if league == "womens" else "mbb"


def published_constants(league: str) -> Constants:
    return frozen_constants(PUBLISHED / f"constants_{league}.json", league)[0]


def career_links(root: Path, league: str, seasons: list[int]) -> pl.DataFrame:
    """``season, player_id, person_id`` from ``careers.parquet``, built from every season's roster when missing."""
    path = root / "careers.parquet"
    if not path.is_file():
        lg = code(league)
        package = importlib.import_module(f"sportsdataverse.{lg}")
        mens = importlib.import_module("sportsdataverse.mbb")
        rosters = pl.concat([_read(root, league, "team_rosters", s) for s in LINKED], how="diagonal_relaxed")
        linked = mens.link_player_careers(
            rosters,
            getattr(package, f"load_{lg}_player_aliases")(),
            mens.ncaa_espn_school_seasons(lg),
            getattr(package, f"load_{lg}_player_crosswalk")(list(LINKED)),
            league=lg,
        )
        linked.select("season", "player_id", "person_id").write_parquet(path)
    links = pl.read_parquet(path, columns=["season", "player_id", "person_id"])
    missing = set(seasons) - set(links["season"].unique())
    if missing:
        raise SystemExit(f"{path} has no players for {sorted(missing)}: delete it to build it again")
    return links.with_columns(pl.col("season").cast(pl.Int64), pl.col("player_id").cast(pl.Utf8))


def neutral_games(root: Path, league: str, season: int) -> pl.DataFrame:
    """``contest_id, neutral`` by ESPN's game id. A game ESPN doesn't list stays out and counts as a home game."""
    path = root / f"neutral_{season}.parquet"
    if not path.is_file():
        lg = code(league)
        schedule = getattr(importlib.import_module(f"sportsdataverse.{lg}"), f"load_{lg}_schedule")([season])
        schedule.select(
            pl.col("game_id").cast(pl.Int64).cast(pl.Utf8).alias("espn_game_id"),
            pl.col("neutral_site").cast(pl.Boolean).alias("neutral"),
        ).unique("espn_game_id").sort("espn_game_id").write_parquet(path)
    return (
        _read(root, league, "possessions", season)
        .select("contest_id", pl.col("espn_game_id").cast(pl.Utf8))
        .unique("contest_id")
        .join(pl.read_parquet(path), on="espn_game_id", how="inner")
        .select("contest_id", "neutral")
    )


def three_attempts(plays: pl.DataFrame, schedule: pl.DataFrame, careers: pl.DataFrame, season: int) -> pl.DataFrame:
    """Every three-point attempt of a season's play-by-play, as :func:`inputs.three_point_chances` wants it."""
    links = careers.filter(pl.col("season") == season).select(pl.col("player_id").alias("player_1_id"), "person_id")
    days = schedule.select("contest_id", pl.col("game_date").str.to_date("%m/%d/%Y")).unique("contest_id")
    return (
        plays.filter((pl.col("shot_value") == 3) & pl.col("event_result").is_in(["made", "missed"]))
        .select("contest_id", "poss_num", pl.col("player_1_id").cast(pl.Utf8), pl.col("event_result") == "made")
        .rename({"event_result": "made"})
        .join(links.unique("player_1_id"), on="player_1_id", how="left")
        .join(days, on="contest_id", how="left")
        .select(
            pl.lit(season, dtype=pl.Int64).alias("season"), "contest_id", "poss_num", "person_id", "game_date", "made"
        )
    )


def load(root: Path, league: str, seasons: list[int], box_columns: dict[str, str] = BOX) -> Loaded:
    """Read, link and shape ``seasons``."""
    root.mkdir(parents=True, exist_ok=True)
    careers, changes = career_links(root, league, seasons), name_changes(league)
    return shape(
        seasons,
        lambda dataset, y: _read(root, league, dataset, y),
        careers,
        {y: neutral_games(root, league, y) for y in seasons},
        changes,
        box_columns,
    )


def shape(
    years: list[int],
    read: Callable[[str, int], pl.DataFrame],
    careers: pl.DataFrame,
    neutral: dict[int, pl.DataFrame],
    changes: pl.DataFrame,
    box_columns: dict[str, str] = BOX,
) -> Loaded:
    """Both shapes of every season. ``read(dataset, season)`` gives its release frames: :data:`DATASETS` and ``pbp``."""
    out = Loaded({}, {}, careers, {}, {}, pl.DataFrame(), neutral)
    threes = []
    for y in years:
        frames = {d: read(d, y) for d in DATASETS}
        out.seasons[y] = build_season(y, frames, careers, changes, keep_possessions=True, box_columns=box_columns)
        out.rosters[y], out.boxes[y] = frames["team_rosters"], frames["player_box"]
        threes.append(three_attempts(read("pbp", y), frames["schedule"], careers, y))
    out.threes = pl.concat(threes)
    out.arrays = arrays(out)
    return out


def arrays(data: Loaded, parity: int | None = None) -> dict[int, Stints]:
    """The seasons as arrays, from all games or from one half of them (:meth:`Loaded.half`)."""
    mine = pl.lit(True) if parity is None else pl.col("contest_id").cast(pl.Int64) % 2 == parity
    chances = three_point_chances(data.threes.filter(mine))
    out = {}
    for y, season in data.seasons.items():
        links = data.careers.filter(pl.col("season") == y).select("player_id", "person_id")
        heights = data.rosters[y].select(pl.col("player_id").cast(pl.Utf8), pl.col("ht_inches").alias("inches"))
        out[y] = season_arrays(
            replace(season, stints=season.stints.filter(mine), box=season.box.filter(mine)),
            heights=heights.join(links, on="player_id", how="inner").select("person_id", "inches"),
            neutral=data.neutral[y],
            chances=chances.filter(pl.col("season") == y).drop("season"),
        )
    return out


def against_rivals(
    data: Loaded,
    league: str,
    versions: dict[str, Settings],
    targets: tuple[int, ...],
    groups: dict[str, tuple[int, ...]],
    producer: Path | None,
    fitted: tuple[int, ...] = FITTED,
    first: tuple[int, ...] = FIRST,
) -> dict[str, Any]:
    """Both scores of both versions against each published recipe, for every group of seasons."""
    later_only = [y for y in targets if y in data.seasons]
    rated = {name: walk(data.arrays, k, fitted=fitted, first=first)[0] for name, k in versions.items()}
    linked = {y: s for y, s in data.seasons.items() if y >= FIRST_SEASON + 1}
    old = {"published_blend": rivals.published_blend(linked, data.arrays, published_constants(league), later_only)}
    base = old["published_blend"]
    if producer is not None:
        wanted = sorted({*later_only, *[y - 1 for y in later_only if y - 1 in base]})
        old["three_season_rapm"] = rivals.three_season_rapm(
            data.seasons, data.arrays, data.boxes, data.careers, base, producer, league, wanted
        )

    def scores(walked: dict[int, Walked]) -> tuple[dict[int, score.Miss], dict[int, score.Miss]]:
        later, following = {}, {}
        for y in later_only:
            feb = walked[y].feb
            assert feb is not None
            later[y] = score.later_games(data.arrays[y], feb)
            if y - 1 in walked:
                following[y] = score.next_season(data.arrays[y], walked[y - 1].end)
        return later, following

    beaten = {name: scores(w) for name, w in old.items()}
    report: dict[str, Any] = {}
    for name, w in rated.items():
        mine = scores(w)
        report[name] = {"team_sums": {y: score.team_sums(r.end) for y, r in w.items()}, "against": {}}
        for rival, theirs in beaten.items():
            report[name]["against"][rival] = {
                group: verdict([{y: v[y] for y in years} for v in mine], [{y: v[y] for y in years} for v in theirs])
                for group, years in groups.items()
                if set(years) <= set(later_only)
            }
    return report


def verdict(new: list[dict[int, score.Miss]], old: list[dict[int, score.Miss]]) -> dict[str, Any]:
    """The pass rule on one group of seasons."""
    later, following = (score.compare(a, b) for a, b in zip(new, old))
    return {"later_games": later, "next_season": following, "passes": score.passes(later, following)}


def as_rating(fit: Fit) -> tuple[Rating, pl.DataFrame]:
    """A fit as the published blend's tables want it, and its minutes."""
    s = fit.stints
    off, dfn = (np.bincount(ids.ravel(), np.repeat(s.n, 5), len(s.people)) for ids in (s.off, s.dfn))
    players = pl.DataFrame(
        {
            "person_id": s.people,
            "team": [s.teams[t] for t in s.team],
            "orapm": fit.o,
            "drapm": fit.d,
            "rapm_net": fit.o + fit.d,
            "rapm_net_se": fit.se if fit.se is not None else np.full(len(fit.o), np.nan),
            "off_poss": off.astype(np.int64),
            "def_poss": dfn.astype(np.int64),
            "team_net": (fit.team.o + fit.team.d)[s.team],
        }
    )
    return Rating(players, fit.level, fit.home), pl.DataFrame({"person_id": s.people, "minutes": fit.minutes})


def rate(data: Loaded, league: str, saved: dict[str, Any], years: list[int], out: Path) -> None:
    """One file per version and season, in the published blend's columns, each season rated on all of its games."""
    out.mkdir(parents=True, exist_ok=True)
    constants = published_constants(league)
    for name, k in saved["versions"].items():
        fitted = (*FITTED, *[y for y in years if y > max(FITTED)])
        ranged = tuple(y for y in years if tables.range_applies(data.seasons[y]))
        rated, _ = walk(data.arrays, k, fitted=fitted, end_errors=ranged)
        scale = saved["ranges"][name]["scale"]["season_end"]
        for y in years:
            rating, minutes = as_rating(rated[y].end)
            table = tables.season_table(
                data.seasons[y], minutes, rating, data.rosters[y], data.careers, replace(constants, range_scale=scale)
            )
            table.write_parquet(out / f"{name}_{league}_{y}.parquet")
            print(f"{name} {y}: {table.height} players, {table['has_rating'].sum()} rated", flush=True)


def read_settings(path: Path, league: str) -> dict[str, Any]:
    saved: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    if saved["league"] != league:
        raise SystemExit(f"these settings are the {saved['league']} ones, not the {league}")
    return {**saved, "versions": {name: with_settings(k) for name, k in saved["versions"].items()}}


def refuse_final(path: Path, saved: dict[str, Any], out: Path, today: date) -> None:
    """The fair test runs once, on committed settings fitted on corrected possessions, after the season."""
    if out.exists():
        raise SystemExit(f"{out} exists: the {FINAL} games are scored once")
    if not saved["corrected_possessions"]:
        raise SystemExit("these settings were fitted before the possessions were corrected: fit again with --corrected")
    if today < date(FINAL, 4, 7):
        raise SystemExit(f"the {FINAL} season is not over")

    def git(*args: str) -> str:
        done = subprocess.run(["git", "-C", str(path.resolve().parent), *args], capture_output=True, text=True)
        return done.stdout.strip() if done.returncode == 0 else ""

    if not git("ls-files", path.name) or git("status", "--porcelain", "--", path.name):
        raise SystemExit("commit the settings, unchanged, before the final look")
    if git("log", "-1", "--format=%cs", "--", path.name) > f"{FINAL}-02-01":
        raise SystemExit(f"the settings were changed after February 1, {FINAL}")


def _write(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(json.dumps(payload, indent=1) + "\n", encoding="utf-8")
    print(f"wrote {path}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("step", choices=("fit", "score", "rate", "final"))
    ap.add_argument("--root", type=Path, required=True, help="folder of release files; missing ones are downloaded")
    ap.add_argument("--league", choices=("mens", "womens"), default="mens")
    ap.add_argument("--settings", type=Path)
    ap.add_argument("--seasons", type=int, nargs="+", default=[], help="rate only")
    ap.add_argument("--producer", type=Path, help="ops folder of ncaa-mbb-hoops-data, for the three-season rival")
    ap.add_argument("--corrected", action="store_true", help="fit only: the files hold the corrected possessions")
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    if a.step == "fit":
        data = load(a.root, a.league, list(range(FIRST_SEASON, max(CHOICE) + 2)))
        chosen, ranges = fit_all(a.league, data.arrays, data.half, published_constants(a.league))
        versions = {name: asdict(k) for name, k in chosen.items()}
        head = {"league": a.league, "corrected_possessions": a.corrected}
        _write(a.out, {**head, "versions": versions, "ranges": ranges})
        return 0
    if a.settings is None:
        ap.error(f"{a.step} needs --settings")
    saved = read_settings(a.settings, a.league)
    if a.step == "rate":
        if not a.seasons or min(a.seasons) <= FIRST_SEASON:
            ap.error(f"rate needs --seasons, {FIRST_SEASON + 1} or later")
        data = load(a.root, a.league, list(range(FIRST_SEASON, max(a.seasons) + 1)))
        rate(data, a.league, saved, sorted(a.seasons), a.out)
        return 0
    groups: dict[str, tuple[int, ...]] = {"choice": CHOICE, "used_up": USED_UP}
    if a.step == "final":
        refuse_final(a.settings, saved, a.out, date.today())
        if a.producer is None:
            ap.error("final needs --producer")
        groups = {"final": (FINAL,)}
    targets = tuple(y for years in groups.values() for y in years)
    data = load(a.root, a.league, list(range(FIRST_SEASON, max(targets) + 1)))
    fitted = (*FITTED, FINAL) if a.step == "final" else FITTED
    report = against_rivals(data, a.league, saved["versions"], targets, groups, a.producer, fitted)
    _write(a.out, {"league": a.league, "step": a.step, **report})
    return 0


if __name__ == "__main__":
    sys.exit(main())
