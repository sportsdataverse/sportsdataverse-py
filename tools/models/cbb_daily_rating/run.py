"""The daily college rating (register row ACC-2026-0426): fit, score, rate, final.

Seasons are ending years. This builds and tests ratings; it publishes nothing.

* ``fit``   -- memories, box moments and slopes, on 2012 to 2019.
* ``score`` -- beside the published blend, every week on the next four weeks' games. 2020 to 2022 were read twice while
  the version was chosen; 2023 to 2026 were used up by earlier tests and are refused.
* ``rate``  -- everyone's rating as of a morning (``--day``), or after a season's last game.
* ``final`` -- the one fair test: 2027 from the freeze on, and 2028. It waits for the season to end, wants a new
  folder and the settings committed by the freeze, writes ``result_{league}.json`` here, and refuses to run twice.

``--root`` holds the release files (missing ones are downloaded) and files made from them: ``people.parquet`` (the
player links, with class, height and school), ``neutral_{season}.parquet`` and ``conferences.parquet``.

Usage::

    uv run python -m tools.models.cbb_daily_rating.run fit --root DIR --league mens --out settings.json
    uv run python -m tools.models.cbb_daily_rating.run score --root DIR --settings settings.json --seasons 2022 --out s.json
    uv run python -m tools.models.cbb_daily_rating.run rate --root DIR --settings settings.json --day 2027-01-02 --out D
    uv run python -m tools.models.cbb_daily_rating.run final --root NEW_DIR --league mens
"""

from __future__ import annotations

import argparse
import importlib
import json
import subprocess
import sys
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from tools.models.cbb_blended_rating.data import BOX, Season, _read
from tools.models.cbb_blended_rating.run import name_changes
from tools.models.cbb_daily_rating import final
from tools.models.cbb_daily_rating.fit import CHOSEN, FITTED, fit_slopes, write_daily
from tools.models.cbb_daily_rating.memory import Memories, player_games, remembered
from tools.models.cbb_daily_rating.memory_fit import fit_memories
from tools.models.cbb_daily_rating.rating import (
    FIRST_RATED,
    Daily,
    Year,
    earlier,
    final_ratings,
    rate,
    read_daily,
    years,
)
from tools.models.cbb_rating_remodel import run as remodel
from tools.models.cbb_rating_remodel.fit import floor_padding, settings
from tools.models.cbb_rating_remodel.model import Fit

#: Box scores count as history from here on. Lineups are read from the next season on.
FIRST_BOX = 2010
#: Both title games of the last final season have been played and published by then.
OVER = date(final.FINAL[-1], 4, 7)
HERE = Path(__file__).resolve().parent
READ, USED_UP = (2020, 2021, 2022), (2023, 2024, 2025, 2026)
BOX_COLUMNS = {**BOX, "rimm": "rim_made", "midm": "mid_made", "ftm": "free_throws_made"}


@dataclass
class Data:
    """Every season read, and what the tables and the rival need."""

    years: dict[int, Year]
    seasons: dict[int, Season]
    people: pl.DataFrame
    games: pl.DataFrame  #: :func:`memory.player_games`


def read_people(root: Path, league: str, seasons: list[int]) -> pl.DataFrame:
    """Every roster row with its lasting id. Later seasons settle earlier links, so all there are get linked."""
    path = root / "people.parquet"
    if not path.is_file():
        lg = remodel.code(league)
        package = importlib.import_module(f"sportsdataverse.{lg}")
        mens = importlib.import_module("sportsdataverse.mbb")
        linked = tuple(range(FIRST_BOX, max(*seasons, final.FINAL[0]) + 1))
        rosters = pl.concat([_read(root, league, "team_rosters", s) for s in linked], how="diagonal_relaxed")
        mens.link_player_careers(
            rosters,
            getattr(package, f"load_{lg}_player_aliases")(),
            mens.ncaa_espn_school_seasons(lg),
            getattr(package, f"load_{lg}_player_crosswalk")(list(linked)),
            league=lg,
        ).write_parquet(path)
    people = pl.read_parquet(path).with_columns(pl.col("season").cast(pl.Int64), pl.col("player_id").cast(pl.Utf8))
    missing = set(seasons) - set(people["season"].unique())
    if missing:
        raise SystemExit(f"{path} has no players for {sorted(missing)}: delete it to build it again")
    return people


def read_conferences(root: Path, league: str, seasons: list[int]) -> pl.DataFrame:
    """``season, team, conference``: ESPN's conference that season, by the ESPN ids in the possessions."""
    path = root / "conferences.parquet"
    if not path.is_file():
        lg = remodel.code(league)
        crosswalk = getattr(importlib.import_module(f"sportsdataverse.{lg}"), f"load_{lg}_team_crosswalk")(seasons)
        sides = [
            _read(root, league, "possessions", y).select(
                pl.lit(y, dtype=pl.Int64).alias("season"),
                pl.col(side).alias("team"),
                pl.col(f"{side}_espn_team_id").cast(pl.Int64).alias("espn_team_id"),
            )
            for y in seasons
            for side in ("home", "away")
        ]
        teams = pl.concat(sides).drop_nulls().unique(["season", "team"]).sort("season", "team")
        known = crosswalk.select(
            pl.col("season", "espn_team_id").cast(pl.Int64), pl.col("espn_conference").alias("conference")
        ).drop_nulls()
        known = known.unique(["season", "espn_team_id"], keep="first", maintain_order=True)
        teams.join(known, on=["season", "espn_team_id"]).select("season", "team", "conference").write_parquet(path)
    out = pl.read_parquet(path)
    if missing := set(seasons) - set(out["season"]):
        raise SystemExit(f"{path} has no conferences for {sorted(missing)}: delete it to build it again")
    return out


def read(root: Path, league: str, last: int) -> tuple[remodel.Loaded, pl.DataFrame]:
    """Release files of every season through ``last``, shaped and linked."""
    wanted = list(range(FIRST_BOX, last + 1))
    root.mkdir(parents=True, exist_ok=True)
    people = read_people(root, league, wanted)
    neutral = {y: remodel.neutral_games(root, league, y) for y in wanted}
    links = people.select("season", "player_id", "person_id")
    changes = name_changes(league)
    loaded = remodel.shape(wanted, lambda d, y: _read(root, league, d, y), links, neutral, changes, BOX_COLUMNS)
    return loaded, people


def assemble(loaded: remodel.Loaded, people: pl.DataFrame, memories: Memories | None) -> tuple[Data, Memories]:
    """Remember every stat, then put each season together. Without ``memories`` they are fitted first."""
    games = player_games({y: s.box for y, s in loaded.seasons.items()}, people)
    memories = memories or fit_memories(games)
    lineups = {y: s for y, s in loaded.arrays.items() if y > min(loaded.arrays)}
    made = years(loaded.seasons, lineups, loaded.threes, remembered(games, memories), people, memories.height)
    return Data(made, loaded.seasons, people, games), memories


def fit_league(loaded: remodel.Loaded, people: pl.DataFrame, league: str) -> dict[str, Any]:
    data, memories = assemble(loaded, people, None)
    padding = floor_padding({y: v.stints for y, v in data.years.items()})
    base = settings(league, remodel.published_constants(league), padding)["blend"]
    k, _, penalty = fit_slopes(data.years, replace(base, **CHOSEN[league]), memories)  # type: ignore[arg-type]
    return write_daily(league, k, penalty)


def table(data: Data, season: int, day: date | None, fit: Fit) -> pl.DataFrame:
    """One row per player who has played: rating, starting value and minutes."""
    s = fit.stints
    box = s.box if day is None else s.box.filter(pl.col("game_date") < day)
    minutes = box.group_by("person_id").agg(pl.col("minutes").sum()).filter(pl.col("minutes") > 0)
    names = data.people.filter(pl.col("season") == season).sort("gp", descending=True, nulls_last=True)
    return (
        pl.DataFrame(
            {
                "season": np.full(len(s.people), season),
                "person_id": s.people,
                "team": [s.teams[t] for t in s.team],
                "offense": fit.o,
                "defense": fit.d,
                "net": fit.o + fit.d,
                "start_offense": fit.start_o,
                "start_defense": fit.start_d,
                "team_net": (fit.team.o + fit.team.d)[s.team],
            }
        )
        .with_columns(pl.lit(day, dtype=pl.Date).alias("as_of"))
        .join(names.select("person_id", "player").unique("person_id", keep="first"), on="person_id", how="left")
        .join(minutes, on="person_id")
        .select(
            "season",
            "as_of",
            "person_id",
            "player",
            "team",
            "minutes",
            "offense",
            "defense",
            "net",
            "start_offense",
            "start_defense",
            "team_net",
        )
        .sort("net", descending=True)
    )


def season_of(day: date) -> int:
    return day.year + (day.month >= 7)


def score_seasons(
    data: Data, k: Daily, league: str, conferences: pl.DataFrame, targets: tuple[int, ...], start: dict[int, date]
) -> dict[str, Any]:
    """Both ratings on ``targets``: errors, ranges over whole conferences, groups of stints, team sums."""
    seasons = {y: s for y, s in data.seasons.items() if y >= FIRST_RATED}
    rival = final.published(seasons, data.years, remodel.published_constants(league), targets)
    rows, groups, finals = final.beside(data.years, k, rival, start)
    report = final.compare(rows, groups, data.years, conferences)
    sums = {y: final.score.team_sums(finals[y]) for y in targets}
    return {**report, "team_sums": sums, "passes": final.verdict(report)}


def read_settings(path: Path, league: str) -> Daily:
    saved = json.loads(path.read_text(encoding="utf-8"))
    if saved["league"] != league:
        raise SystemExit(f"these settings are the {saved['league']} ones, not the {league}")
    return read_daily(saved)


def refuse_final(settings: Path, result: Path, root: Path, today: date) -> None:
    """The fair test runs once, on settings committed by the day of the freeze, on files of finished seasons."""
    if result.exists():
        raise SystemExit(f"{result} exists: the final games are scored once")
    if today < OVER:
        raise SystemExit(f"the {final.FINAL[-1]} season is not over")
    if any(date.fromtimestamp(p.stat().st_mtime) < OVER for p in root.glob("*")):
        raise SystemExit(f"{root} holds files from before {OVER}: give the final look a new folder")

    def git(*args: str) -> str:
        done = subprocess.run(["git", "-C", str(settings.resolve().parent), *args], capture_output=True, text=True)
        return done.stdout.strip() if done.returncode == 0 else ""

    if not git("ls-files", settings.name) or git("status", "--porcelain", "--", settings.name):
        raise SystemExit("commit the settings, unchanged, before the final look")
    if git("log", "-1", "--format=%cs", "--", settings.name) > final.FROZEN.isoformat():
        raise SystemExit(f"the settings were changed after the freeze, {final.FROZEN}")


def refuse_unfinished(data: dict[int, Year]) -> None:
    """Both final seasons must run into April, when the title is played."""
    for y in final.FINAL:
        last: date = data[y].day.max().astype(object)
        if last < date(y, 4, 1):
            raise SystemExit(f"the {y} games stop on {last}, before the title game")


def _write(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(json.dumps(payload, indent=1) + "\n", encoding="utf-8")
    print(f"wrote {path}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("step", choices=("fit", "score", "rate", "final"))
    ap.add_argument("--root", type=Path, required=True, help="folder of release files; missing ones are downloaded")
    ap.add_argument("--league", choices=("mens", "womens"), default="mens")
    ap.add_argument("--settings", type=Path)
    ap.add_argument("--seasons", type=int, nargs="+", default=[], help="score, or rate after the last game")
    ap.add_argument("--day", type=date.fromisoformat, help="rate only: as of this morning")
    ap.add_argument("--out", type=Path, help="all but final, which writes its result beside the committed settings")
    a = ap.parse_args(argv)
    if a.step == "final":
        if a.settings or a.out or a.seasons or a.day:
            ap.error("final takes --root and --league only")
        a.settings, a.out = HERE / f"settings_{a.league}.json", HERE / f"result_{a.league}.json"
    if a.out is None:
        ap.error(f"{a.step} needs --out")
    if a.day and a.step != "rate":
        ap.error("only rate takes --day")
    if a.step == "fit" and (a.settings or a.seasons):
        ap.error(f"fit writes new settings from {min(FITTED)} to {max(FITTED)}: it takes no --settings or --seasons")
    if a.step == "fit":
        _write(a.out, fit_league(*read(a.root, a.league, max(FITTED)), a.league))
        return 0
    if a.settings is None:
        ap.error(f"{a.step} needs --settings")
    k = read_settings(a.settings, a.league)
    targets = tuple(sorted(a.seasons))
    start: dict[int, date] = {}
    if a.step == "final":
        refuse_final(a.settings, a.out, a.root, date.today())
        targets, start = final.FINAL, {final.FROZEN.year: final.FROZEN}
    elif a.step == "score":
        if not targets or not set(targets) <= {*FITTED, *READ}:
            ap.error(
                f"score takes --seasons from {min(FITTED)} to {max(READ)}: later ones are used up or wait for final"
            )
    elif (a.day is None) == (not targets):
        ap.error("rate needs --day or --seasons")
    last = season_of(a.day) if a.day else max(targets)
    data, _ = assemble(*read(a.root, a.league, last), k.memories)
    if a.step == "final":
        refuse_unfinished(data.years)
    if a.step != "rate":
        conferences = read_conferences(a.root, a.league, list(targets))
        report = score_seasons(data, k, a.league, conferences, targets, start)
        _write(a.out, {"league": a.league, "step": a.step, **report})
        return 0
    a.out.mkdir(parents=True, exist_ok=True)
    finals = final_ratings(data.years, lambda _: k, last - 1 if a.day else last)
    for y in (last,) if a.day else targets:
        fit = rate(data.years[y], a.day, earlier(finals, y), k) if a.day else finals[y]
        path = a.out / f"{a.league}_{a.day or y}.parquet"
        table(data, y, a.day, fit).write_parquet(path)
        print(f"wrote {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
