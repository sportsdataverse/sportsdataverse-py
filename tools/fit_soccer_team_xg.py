# tools/fit_soccer_team_xg.py
"""Fit and test ``soccer_team_xg``: what a shot and a penalty kick are worth, and whether shots on target add to it.

The rule, written before the first fit, is in ``docs/docs/architecture/soccer-team-xg.md``. The weights come from goals
alone, on 2022-23 and 2023-24 of the five big European leagues. American Soccer Analysis' expected goals of 2024 pick
one of three ways to set them. The test reads 2024-25 (goals), 2025 in three American leagues (American Soccer
Analysis) and 2015-16 (StatsBomb open data).

Usage::

    uv run python tools/fit_soccer_team_xg.py --data DIR --collect   # first run: 9,000 box scores, up to an hour
    uv run python tools/fit_soccer_team_xg.py --data DIR             # fit, then choose
    uv run python tools/fit_soccer_team_xg.py --data DIR --test      # and the test
"""

from __future__ import annotations

import argparse
import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import requests

from sportsdataverse.soccer.asa import asa_games_xgoals
from sportsdataverse.soccer.team_xg import PENALTY_XG, SHOT_XG

EUROPE = ("eng.1", "esp.1", "ger.1", "ita.1", "fra.1")
AMERICA = {"usa.1": "mls", "usa.nwsl": "nwsl", "usa.usl.1": "uslc"}  # ESPN's name -> American Soccer Analysis'
STATSBOMB = {"eng.1": 2, "esp.1": 11, "ger.1": 9, "ita.1": 12, "fra.1": 7}  # competition ids; season 27 is 2015-16
# (league, season) as ESPN counts them: the year a European season starts
FIT = [(lg, y) for y in (2022, 2023) for lg in EUROPE]
CHOOSE = [("usa.1", 2024), ("usa.nwsl", 2024)]
TEST_GOALS = [(lg, 2024) for lg in EUROPE]
TEST_ASA = [(lg, 2025) for lg in AMERICA]
TEST_STATSBOMB = [(lg, 2015) for lg in EUROPE]
ESPN = "https://site.api.espn.com/apis/site/v2/sports/soccer"
OPEN_DATA = "https://raw.githubusercontent.com/statsbomb/open-data/master/data"
SESSION = requests.Session()


# --- collecting -------------------------------------------------------------------------------------------------------
def _json(url: str, **params: Any) -> Any:
    for wait in (2, 5, 15, 30):
        try:
            answer = SESSION.get(url, params=params, timeout=90)
            if answer.status_code == 200:
                return answer.json()
        except (requests.RequestException, ValueError):
            pass
        time.sleep(wait)
    raise SystemExit(f"no answer from {url}")


def _keep(path: Path, make: Any) -> Any:
    """The JSON saved at ``path``, made and saved first when it is not there."""
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(make()))
    return json.loads(path.read_text())


def _scoreboard(league: str, month: str) -> list[dict[str, Any]]:
    out = []
    for event in _json(f"{ESPN}/{league}/scoreboard", dates=month, limit=500).get("events", []):
        match = event["competitions"][0]
        teams = [{"id": t["id"], "ha": t["homeAway"], "score": t.get("score")} for t in match["competitors"]]
        details = [
            {"team": (d.get("team") or {}).get("id"), "og": d.get("ownGoal"), "so": d.get("shootout")}
            for d in match.get("details", [])
        ]
        out.append(
            {
                "id": event["id"],
                "date": event["date"],
                "season": event.get("season"),
                "status": match["status"]["type"]["name"],
                "teams": teams,
                "details": details,
            }
        )
    return out


def _box(league: str, game_id: int) -> list[dict[str, Any]]:
    teams = _json(f"{ESPN}/{league}/summary", event=game_id).get("boxscore", {}).get("teams", [])
    return [
        {"id": t["team"]["id"], "stats": {s["name"]: s["displayValue"] for s in t.get("statistics", [])}} for t in teams
    ]


def _open_shots(match_id: int) -> list[dict[str, Any]]:
    return [
        {
            "team": e["team"]["name"],
            "xg": e["shot"]["statsbomb_xg"],
            "out": e["shot"]["outcome"]["name"],
            "period": e["period"],
        }
        for e in _json(f"{OPEN_DATA}/events/{match_id}.json")
        if e["type"]["name"] == "Shot"
    ]


def _months(league: str, season: int) -> list[str]:
    if league in EUROPE:
        return [f"{season}{m:02d}" for m in range(8, 13)] + [f"{season + 1}{m:02d}" for m in range(1, 7)]
    return [f"{season}{m:02d}" for m in range(2, 13)]


def collect(data: Path) -> None:
    """Save every answer the study reads under ``data``; one that is there already is not asked for again."""
    with ThreadPoolExecutor(4) as pool:
        for league, season in FIT + CHOOSE + TEST_GOALS + TEST_ASA + TEST_STATSBOMB:
            for month in _months(league, season):
                _keep(data / "sb" / f"{league}_{month}.json", lambda lg=league, m=month: _scoreboard(lg, m))
            ids = matches(data, [(league, season)], boxes=False)["game_id"].unique().to_list()
            jobs = [
                pool.submit(_keep, data / "sm" / f"{league}_{g}.json", lambda lg=league, i=g: _box(lg, i)) for g in ids
            ]
            for job in jobs:
                job.result()
        for league, competition in STATSBOMB.items():
            listed = _keep(
                data / "sbm" / f"{league}.json", lambda c=competition: _json(f"{OPEN_DATA}/matches/{c}/27.json")
            )
            jobs = [
                pool.submit(_keep, data / "sbev" / f"{i}.json", lambda m=i: _open_shots(m))
                for i in (m["match_id"] for m in listed)
            ]
            for job in jobs:
                job.result()


# --- reading ----------------------------------------------------------------------------------------------------------
def matches(data: Path, seasons: list[tuple[str, int]], *, boxes: bool = True) -> pl.DataFrame:
    """One row per team and finished match. ``goals`` and ``conceded`` leave own goals out, as shot sources do."""
    rows = []
    for league, season in seasons:
        for month in _months(league, season):
            for event in json.loads((data / "sb" / f"{league}_{month}.json").read_text()):
                if (event["season"] or {}).get("year") != season or "FINAL" not in event["status"].replace(
                    "FULL", "FINAL"
                ):
                    continue
                own = [d["team"] for d in event["details"] if d["og"] and not d["so"]]
                box = {}
                if boxes:
                    saved = json.loads((data / "sm" / f"{league}_{event['id']}.json").read_text())
                    box = {t["id"]: t["stats"] for t in saved}
                goals = {t["id"]: int(t["score"]) - own.count(t["id"]) for t in event["teams"]}
                for team, rival in zip(goals, reversed(goals)):
                    stats = box.get(team, {})
                    rows.append(
                        {
                            "league": league,
                            "season": season,
                            "game_id": int(event["id"]),
                            "date": event["date"][:10],
                            "team_id": team,
                            "rival_id": rival,
                            "goals": goals[team],
                            "conceded": goals[rival],
                            "shots": float(stats.get("totalShots") or 0),
                            "on": float(stats.get("shotsOnTarget") or 0),
                            "pens": float(stats.get("penaltyKickShots") or 0),
                            "pens_scored": float(stats.get("penaltyKickGoals") or 0),
                        }
                    )
    frame = pl.DataFrame(rows).unique(["game_id", "team_id"], maintain_order=True)
    return frame.with_columns(pl.col("date").str.to_date())


def usable(frame: pl.DataFrame) -> pl.DataFrame:
    """Matches with a whole box score, and the two shot counts without the penalties."""
    broken = (pl.col("goals") > pl.col("on")) | (pl.col("on") > pl.col("shots"))
    whole = frame.filter((~broken.any() & (pl.col("shots").sum() > 0)).over("game_id"))
    on, shots, pens = (pl.col(c) for c in ("on", "shots", "pens"))
    return whole.with_columns(  # a penalty comes off the shots on target first, a missed one too
        on_np=pl.max_horizontal(on - pens, pl.lit(0.0)),
        other_np=pl.max_horizontal(shots - pl.max_horizontal(on, pens), pl.lit(0.0)),
        goals_np=pl.col("goals") - pl.col("pens_scored"),
    )


# --- fitting ----------------------------------------------------------------------------------------------------------
def poisson_identity(x: np.ndarray, y: np.ndarray) -> np.ndarray:
    """Maximum-likelihood weights, none below zero, of a Poisson mean that is linear in ``x``."""
    w = np.full(x.shape[1], y.sum() / x.sum())
    for _ in range(20_000):  # the EM step for a sum of Poisson parts; it never leaves the allowed region
        expected = np.maximum(x @ w, 1e-12)
        new: np.ndarray = w * (x * (y / expected)[:, None]).sum(0) / x.sum(0)
        if np.abs(new - w).max() < 1e-12:
            return new
        w = new
    raise SystemExit("the fit did not settle")


def fit(train: pl.DataFrame) -> dict[str, np.ndarray]:
    """The three candidates, each ``[on target, other, penalty]``."""
    x, y = train.select("on_np", "other_np").to_numpy(), train["goals_np"].to_numpy()
    penalty = train["pens_scored"].sum() / train["pens"].sum()
    half = (
        train.sort("date", "game_id")
        .with_columns(half=pl.int_range(pl.len()).over("league", "season", "team_id") % 2)
        .group_by("league", "season", "team_id", "half", maintain_order=True)
        .agg(pl.col("on_np", "other_np").mean(), pl.col("goals_np").sum(), n=pl.len())
    )
    past = half.with_columns(half=1 - pl.col("half")).drop("goals_np", "n")
    pairs = half.drop("on_np", "other_np").join(past, on=["league", "season", "team_id", "half"], maintain_order="left")
    carry = poisson_identity(
        pairs.select(pl.col("on_np") * pl.col("n"), pl.col("other_np") * pl.col("n")).to_numpy(),
        pairs["goals_np"].to_numpy(),
    )
    weights = {
        "one value": np.full(2, y.sum() / x.sum()),
        "same match": poisson_identity(x, y),
        "other matches": carry * y.sum() / (x @ carry).sum(),
    }
    return {name: np.append(w, penalty) for name, w in weights.items()}


# --- the public expected goals ----------------------------------------------------------------------------------------
def pair_clubs(both: pl.DataFrame) -> pl.DataFrame:
    """One ``club`` for every ``team_id``: the pair that shares the most rows comes first, and each is used once."""
    votes = both.group_by("league", "team_id", "club").len().sort("len", "team_id", "club", descending=True)
    pairs: dict[str, str] = {}
    for _, team, club, _ in votes.iter_rows():
        if team not in pairs and club not in pairs.values():
            pairs[team] = club
    return pl.DataFrame({"team_id": list(pairs), "club": list(pairs.values())})


def join_oracle(ours: pl.DataFrame, theirs: pl.DataFrame) -> pl.DataFrame:
    """``ours`` with ``xg``. A club is matched by its dates and goals, because the two sources share no ids."""
    days = pl.concat([theirs.with_columns(date=pl.col("date").dt.offset_by(f"{d}d"), gap=abs(d)) for d in (-1, 0, 1)])
    both = ours.join(days, on=["league", "date", "goals", "conceded"])
    kept = both
    for _ in range(2):  # the second time, only rows whose opponents pair up too have a vote
        clubs = pair_clubs(kept)
        kept = both.join(clubs, on=["team_id", "club"], how="semi").join(
            clubs, left_on=["rival_id", "rival"], right_on=["team_id", "club"], how="semi"
        )
        rivals = clubs.rename({"team_id": "rival_id", "club": "rival"})
        both = both.join(rivals, on=["rival_id", "rival"], how="semi")
    return kept.sort("gap").unique(["game_id", "team_id"], keep="first").drop("gap", "rival", "rival_id")


def asa_oracle(seasons: list[tuple[str, int]]) -> pl.DataFrame:
    parts = []
    for league, season in seasons:
        games = asa_games_xgoals(AMERICA[league], season_name=str(season))
        for us, them in (("home", "away"), ("away", "home")):
            parts.append(
                games.select(
                    league=pl.lit(league),
                    date=pl.col("date_time_utc").str.slice(0, 10).str.to_date(),
                    club=pl.col(f"{us}_team_id"),
                    rival=pl.col(f"{them}_team_id"),
                    goals=pl.col(f"{us}_goals").cast(pl.Int64),
                    conceded=pl.col(f"{them}_goals").cast(pl.Int64),
                    xg=pl.col(f"{us}_team_xgoals").cast(pl.Float64),
                )
            )
    return pl.concat(parts).drop_nulls("xg")


def statsbomb_oracle(data: Path) -> pl.DataFrame:
    rows = []
    for league in STATSBOMB:
        for m in json.loads((data / "sbm" / f"{league}.json").read_text()):
            shots = json.loads((data / "sbev" / f"{m['match_id']}.json").read_text())
            names = [m[f"{side}_team"][f"{side}_team_name"] for side in ("home", "away")]
            by = {name: [s for s in shots if s["team"] == name and s["period"] <= 4] for name in names}
            goals = {name: sum(s["out"] == "Goal" for s in by[name]) for name in names}
            for club, rival in (names, names[::-1]):
                rows.append(
                    {
                        "league": league,
                        "date": m["match_date"],
                        "club": club,
                        "rival": rival,
                        "goals": goals[club],
                        "conceded": goals[rival],
                        "xg": float(sum(s["xg"] for s in by[club])),
                    }
                )
    return pl.DataFrame(rows).with_columns(pl.col("date").str.to_date())


# --- scoring ----------------------------------------------------------------------------------------------------------
def score(frame: pl.DataFrame, weights: dict[str, np.ndarray]) -> pl.DataFrame:
    x = frame.select("on_np", "other_np", "pens").to_numpy()
    return frame.with_columns(pl.Series(name, x @ w) for name, w in weights.items())


def gap(frame: pl.DataFrame, a: str, b: str) -> tuple[float, float]:
    """Mean absolute error of ``a`` minus that of ``b`` against ``xg``, and its standard error, clustered by match."""
    diff = (pl.col(a) - pl.col("xg")).abs() - (pl.col(b) - pl.col("xg")).abs()
    by_match = frame.group_by("game_id").agg(d=diff.mean())["d"]
    return float(by_match.mean()), float(by_match.std()) / by_match.len() ** 0.5


def report(label: str, frame: pl.DataFrame, columns: list[str]) -> None:
    for column in columns:
        mae = (frame[column] - frame["xg"]).abs().mean()
        rank = frame.select(pl.corr(column, "xg", method="spearman")).item()
        ratio = frame[column].sum() / frame["xg"].sum()
        print(f"  {label:<14}{column:<15} n {frame.height:>5}  error {mae:.4f}  rank {rank:.3f}  total {ratio:.3f}")


def main() -> None:
    """Fit, choose, and on request test."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data", type=Path, required=True, help="folder for the saved answers")
    parser.add_argument("--collect", action="store_true", help="ask for whatever is not saved yet")
    parser.add_argument("--test", action="store_true", help="run the test as well")
    args = parser.parse_args()
    if args.collect:
        collect(args.data)

    listed = matches(args.data, FIT)
    train = usable(listed)
    print(f"fit: {train.height} of {listed.height} team matches, {train['pens'].sum():.0f} penalties")
    weights = fit(train)
    for name, w in weights.items():
        print(f"  {name:<15} on target {w[0]:.4f}  other {w[1]:.4f}  penalty {w[2]:.4f}")
    names = list(weights)
    print(f"  shipped: a shot {SHOT_XG}, a penalty {PENALTY_XG}")

    seen = usable(matches(args.data, CHOOSE))
    chosen_on = score(join_oracle(seen, asa_oracle(CHOOSE)), weights)
    print(f"choice: {chosen_on.height} of {seen.height} team matches found at American Soccer Analysis")
    report("2024", chosen_on, [*names, "goals"])
    best = min(names, key=lambda n: float((chosen_on[n] - chosen_on["xg"]).abs().mean()))
    print(f"  chosen: {best}")
    if not args.test:
        return

    held = score(usable(matches(args.data, TEST_GOALS)), weights)
    ratio = held[best].sum() / held["goals"].sum()
    passed = {"goals within 3%": abs(ratio - 1) <= 0.03}
    print(f"test: {held.height} team matches of 2024-25, expected over scored goals {ratio:.4f}")
    america = usable(matches(args.data, TEST_ASA))
    europe = usable(matches(args.data, TEST_STATSBOMB))
    found = [join_oracle(america, asa_oracle(TEST_ASA)), join_oracle(europe, statsbomb_oracle(args.data))]
    sets = {league: found[0].filter(pl.col("league") == league) for league in AMERICA} | {"2015-16": found[1]}
    print(f"  found {found[0].height} of {america.height} and {found[1].height} of {europe.height} team matches")
    for label, frame in sets.items():
        frame = score(frame, weights)
        report(label, frame, [*names, "goals"])
        passed[f"{label} rank"] = frame.select(pl.corr(best, "xg", method="spearman")).item() >= 0.70
        for other in ["goals"] + (["one value"] if best != "one value" else []):
            d, se = gap(frame, best, other)
            passed[f"{label} beats {other}"] = d + 2 * se < 0
            print(f"  {label:<14}{best} minus {other}: {d:+.4f} (standard error {se:.4f})")
    for name, ok in passed.items():
        print(f"  {'yes' if ok else 'NO '} {name}")
    print("ships" if all(passed.values()) else "does not ship")


if __name__ == "__main__":
    main()
