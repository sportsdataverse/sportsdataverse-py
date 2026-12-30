# tools/fit_soccer_vaep.py
"""Fit and test the possession value model and the player rating of ``sportsdataverse.soccer.vaep``.

The rule, written before the first fit, is in ``docs/docs/architecture/soccer-player-rating.md``. Everything is fitted on
the open Wyscout data (Pappalardo and others, 2019, CC BY 4.0). StatsBomb's open data is read for one test and never
fitted on: its terms forbid commercial use of anything derived from it.

Usage::

    uv run python tools/fit_soccer_vaep.py --data DIR --collect    # 80 MB from figshare, then the actions
    uv run python tools/fit_soccer_vaep.py --data DIR --fit        # three leagues, Germany chooses (about 20 minutes)
    uv run python tools/fit_soccer_vaep.py --data DIR --cross      # each league by a model of the other four
    uv run python tools/fit_soccer_vaep.py --data DIR --statsbomb  # 380 matches from GitHub, about 15 minutes
    uv run python tools/fit_soccer_vaep.py --data DIR --test       # the rule, once
"""

from __future__ import annotations

import argparse
import json
import multiprocessing
import zipfile
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import TypedDict
from typing import Any

import numpy as np
import polars as pl
import requests

from sportsdataverse.soccer import (
    SoccerVAEP,
    soccer_atomic_spadl,
    soccer_open_dataset,
    soccer_spadl,
    soccer_wyscout_minutes,
    soccer_wyscout_spadl,
)

FIGSHARE = {"matches.zip": 14464622, "events.zip": 14464685, "players.json": 15073721}
FIT = ("Spain", "Italy", "France")
CHOOSE = "Germany"
TEST = ("England", "World_Cup", "European_Championship")
LEAGUES = (*FIT, CHOOSE, "England")
STATSBOMB = "https://raw.githubusercontent.com/statsbomb/open-data/master/data/matches/2/27.json"  # England, 2015-16
KINDS = ("spadl", "atomic")
DEPTHS = (3, 5)
GRID = (16, 12)
ASSIST = 301  # Wyscout's tag
SHRINK = 900.0  # minutes


# --- the data ---------------------------------------------------------------------------------------------------------
def collect(data: Path) -> None:
    data.mkdir(parents=True, exist_ok=True)
    for name, number in FIGSHARE.items():
        if not (data / name).exists():
            answer = requests.get(f"https://ndownloader.figshare.com/files/{number}", timeout=600)
            answer.raise_for_status()
            (data / name).write_bytes(answer.content)
    with zipfile.ZipFile(data / "events.zip") as events, zipfile.ZipFile(data / "matches.zip") as listed:
        for name in (*LEAGUES, *TEST[1:]):
            if (data / f"minutes_{name}.parquet").exists():
                continue
            raw = json.loads(events.read(f"events_{name}.json"))
            matches = json.loads(listed.read(f"matches_{name}.json"))
            actions = soccer_wyscout_spadl(raw).filter(pl.col("period_id") < 5)
            actions.write_parquet(data / f"spadl_{name}.parquet")
            soccer_atomic_spadl(actions).write_parquet(data / f"atomic_{name}.parquet")
            assists = [(str(e["matchId"]), str(e["playerId"])) for e in raw if ASSIST in {t["id"] for t in e["tags"]}]
            pl.DataFrame(assists, schema=["game_id", "player_id"], orient="row").write_parquet(
                data / f"assists_{name}.parquet"
            )
            rows = [
                (str(m["wyId"]), m["dateutc"], str(t["teamId"]), t["side"], int(t["score"]))
                for m in matches
                for t in m["teamsData"].values()
            ]
            pl.DataFrame(rows, schema=["game_id", "date", "team_id", "side", "goals"], orient="row").write_parquet(
                data / f"matches_{name}.parquet"
            )
            soccer_wyscout_minutes(matches, actions).write_parquet(data / f"minutes_{name}.parquet")
            print(name, len(matches), "matches,", actions.height, "actions")


def _statsbomb_match(match_id: int) -> pl.DataFrame:
    return soccer_spadl(soccer_open_dataset("statsbomb", match_id), game_id=match_id).filter(pl.col("period_id") < 5)


def collect_statsbomb(data: Path) -> None:
    listed = requests.get(STATSBOMB, timeout=90)
    listed.raise_for_status()
    # polars is running already, so a forked worker would hang
    with ProcessPoolExecutor(4, mp_context=multiprocessing.get_context("spawn")) as pool:
        frames = list(pool.map(_statsbomb_match, [m["match_id"] for m in listed.json()]))
    actions = pl.concat(frames)
    actions.write_parquet(data / "spadl_statsbomb.parquet")
    soccer_atomic_spadl(actions).write_parquet(data / "atomic_statsbomb.parquet")
    print("statsbomb", len(frames), "matches,", actions.height, "actions")


def read(data: Path, kind: str, names: tuple[str, ...]) -> pl.DataFrame:
    return pl.concat([pl.read_parquet(data / f"{kind}_{n}.parquet") for n in names])


# --- fitting ----------------------------------------------------------------------------------------------------------
def log_loss(y: np.ndarray, p: np.ndarray) -> np.ndarray:
    p = np.clip(p, 1e-7, 1 - 1e-7)
    losses: np.ndarray = -(y * np.log(p) + (1 - y) * np.log(1 - p))
    return losses


class DepthResult(TypedDict):
    log_loss: dict[str, float]
    trees: dict[str, int]
    sum: float


def fit(data: Path, kind: str) -> None:
    """Fit on three leagues and let the fourth pick the depth and the number of trees."""
    train, held = read(data, kind, FIT), read(data, kind, (CHOOSE,))
    y = SoccerVAEP(atomic=kind == "atomic").labels(held)
    tried: dict[int, DepthResult] = {}
    for depth in DEPTHS:
        model = SoccerVAEP(atomic=kind == "atomic").fit(train, validation=held, max_depth=depth, rounds=500)
        p = model.probabilities(held)
        loss = {t: float(log_loss(y[t].to_numpy(), p[f"p_{t}"].to_numpy()).mean()) for t in model.TARGETS}
        trees = {t: model.models[t].num_boosted_rounds() for t in model.TARGETS}
        tried[depth] = {"log_loss": loss, "trees": trees, "sum": sum(loss.values())}
        print(kind, "depth", depth, tried[depth], flush=True)
        model.save(data / f"model_{kind}_{depth}")
    best = min(tried, key=lambda d: tried[d]["sum"])
    (data / f"choice_{kind}.json").write_text(json.dumps({"depth": best, "tried": tried}, indent=2))
    print(kind, "chose depth", best)


def cross(data: Path) -> None:
    """Value each league's actions with a SPADL model of the other four."""
    choice = json.loads((data / "choice_spadl.json").read_text())
    trees = choice["tried"][str(choice["depth"])]["trees"]
    for league in LEAGUES:
        if (data / f"valued_{league}.parquet").exists():
            continue
        train = read(data, "spadl", tuple(n for n in LEAGUES if n != league))
        model = SoccerVAEP().fit(train, max_depth=choice["depth"], rounds=trees)
        model.rate(read(data, "spadl", (league,))).write_parquet(data / f"valued_{league}.parquet")
        print("valued", league, flush=True)


# --- the rule ---------------------------------------------------------------------------------------------------------
def clustered(d: np.ndarray, cluster: np.ndarray) -> tuple[float, float]:
    """The mean of ``d`` and its standard error, with one cluster per value of ``cluster``."""
    _, code = np.unique(cluster, return_inverse=True)
    sums = np.bincount(code, weights=d - d.mean())
    return float(d.mean()), float(np.sqrt((sums**2).sum()) / len(d))


def slope(y: np.ndarray, p: np.ndarray) -> float:
    """The slope of a logistic regression of ``y`` on the log odds of ``p``."""
    z = np.log(np.clip(p, 1e-7, 1 - 1e-7) / (1 - np.clip(p, 1e-7, 1 - 1e-7)))
    x = np.column_stack([np.ones_like(z), z])
    b = np.array([0.0, 1.0])
    for _ in range(25):
        q = 1 / (1 + np.exp(-x @ b))
        b = b + np.linalg.solve((x * (q * (1 - q))[:, None]).T @ x, x.T @ (y - q))
    return float(b[1])


def cell(actions: pl.DataFrame) -> np.ndarray:
    """The cell of the grid the ball is in after each action."""
    if "dx" in actions.columns:
        place = actions.select(x=pl.col("x") + pl.col("dx"), y=pl.col("y") + pl.col("dy"))
    else:
        place = actions.select(x="end_x", y="end_y")
    x, y = place["x"].fill_null(52.5).to_numpy(), place["y"].fill_null(34.0).to_numpy()  # 9 of StatsBomb's have none
    col = np.clip((x / 105 * GRID[0]).astype(int), 0, GRID[0] - 1)
    row = np.clip((y / 68 * GRID[1]).astype(int), 0, GRID[1] - 1)
    cells: np.ndarray = col * GRID[1] + row
    return cells


def possession(data: Path, kind: str, names: tuple[str, ...]) -> dict[str, Any]:
    """Part 1 of the rule on the matches of ``names``."""
    choice = json.loads((data / f"choice_{kind}.json").read_text())
    model = SoccerVAEP.load(data / f"model_{kind}_{choice['depth']}")
    train, test = read(data, kind, FIT), read(data, kind, names)
    y_train, y_test, p = model.labels(train), model.labels(test), model.probabilities(test)
    game = test["game_id"].to_numpy()
    out: dict[str, Any] = {"matches": test["game_id"].n_unique(), "actions": test.height}
    for target in model.TARGETS:
        y0, y, q = y_train[target].to_numpy(), y_test[target].to_numpy().astype(float), p[f"p_{target}"].to_numpy()
        n = np.bincount(cell(train), minlength=GRID[0] * GRID[1])
        rate = (np.bincount(cell(train), weights=y0, minlength=GRID[0] * GRID[1]) + y0.mean()) / (n + 1)
        loss = {"model": log_loss(y, q), "rate": log_loss(y, np.full(len(y), y0.mean()))}
        loss["location"] = log_loss(y, rate[cell(test)])
        result: dict[str, Any] = {f"log_loss_{k}": float(v.mean()) for k, v in loss.items()}
        for other in ("rate", "location"):
            result[f"against_{other}"] = clustered(loss["model"] - loss[other], game)
        result |= {"slope": slope(y, q), "estimated_over_happened": float(q.sum() / y.sum()), "happened": int(y.sum())}
        result["holds"] = (
            all(d + 2 * se < 0 for d, se in (result["against_rate"], result["against_location"]))
            and 0.9 <= result["slope"] <= 1.1
            and 0.9 <= result["estimated_over_happened"] <= 1.1
        )
        out[target] = result
    out["holds"] = all(out[t]["holds"] for t in model.TARGETS)
    return out


def player_matches(data: Path, league: str) -> pl.DataFrame:
    """One row per outfield player and match: minutes, values, goals and assists, and where the match is in the season."""
    roles = pl.DataFrame(
        [(str(p["wyId"]), p["role"]["name"]) for p in json.loads((data / "players.json").read_text())],
        schema=["player_id", "position"],
        orient="row",
    )
    valued = pl.read_parquet(data / f"valued_{league}.parquet")
    goal = pl.col("type_name").is_in(["shot", "shot_freekick"]) & (pl.col("result_name") == "success")
    done = valued.group_by("game_id", "player_id").agg(
        pl.col("offensive_value", "vaep_value").sum(), goals=goal.sum().cast(pl.Float64)
    )
    assists = pl.read_parquet(data / f"assists_{league}.parquet").group_by("game_id", "player_id").len("assists")
    order = (
        pl.read_parquet(data / f"matches_{league}.parquet")
        .sort("team_id", "date")
        .with_columns(
            match=pl.int_range(pl.len()).over("team_id"),
            half=(pl.int_range(pl.len()).over("team_id") * 2 >= pl.len().over("team_id")).cast(pl.Int64),
        )
    )
    return (
        pl.read_parquet(data / f"minutes_{league}.parquet")
        .join(order.select("game_id", "team_id", "match", "half"), on=["game_id", "team_id"])
        .join(roles, on="player_id")
        .filter(pl.col("position") != "Goalkeeper")
        .join(done, on=["game_id", "player_id"], how="left")
        .join(assists, on=["game_id", "player_id"], how="left")
        .with_columns(pl.col("offensive_value", "vaep_value", "goals", "assists").fill_null(0))
        .with_columns(league=pl.lit(league), scored=pl.col("goals") + pl.col("assists"), odd=pl.col("match") % 2)
    )


def two_parts(rows: pl.DataFrame, part: str) -> pl.DataFrame:
    """Per 90 minutes in each of two parts of the season, for a player with 600 minutes for one club in both."""
    key = ["league", "team_id", "player_id", "position"]
    each = rows.group_by(*key, part).agg(pl.col("minutes_played", "offensive_value", "vaep_value", "scored").sum())
    each = each.filter(pl.col("minutes_played") >= 600).with_columns(
        pl.col("offensive_value", "vaep_value", "scored") * 90 / pl.col("minutes_played")
    )
    return each.filter(pl.col(part) == 0).join(each.filter(pl.col(part) == 1), on=key, suffix="_2").sort(key)


def ranks(x: np.ndarray) -> np.ndarray:
    ranked: np.ndarray = pl.Series(x).rank().to_numpy()
    return ranked


def repeats(rows: pl.DataFrame) -> dict[str, Any]:
    """Part 2, condition 1: odd against even matches."""
    both = two_parts(rows, "odd")
    columns = ["vaep_value", "vaep_value_2", "scored", "scored_2"]
    both = both.with_columns(pl.col(columns) - pl.col(columns).mean().over("league", "position"))
    v = both.select(columns).to_numpy()
    club = both["team_id"].to_numpy()
    where = {c: np.flatnonzero(club == c) for c in np.unique(club)}

    def correlations(i: np.ndarray) -> tuple[float, float]:
        r = [np.corrcoef(ranks(v[i, a]), ranks(v[i, a + 1]))[0, 1] for a in (0, 2)]
        return float(r[0]), float(r[1])

    rating, scored = correlations(np.arange(len(v)))
    rng = np.random.default_rng(0)
    clubs = list(where)
    draws = [correlations(np.concatenate([where[c] for c in rng.choice(clubs, len(clubs))])) for _ in range(2000)]
    se = float(np.std([a - b for a, b in draws], ddof=1))
    return {
        "players": len(v), "rating": rating, "goals_and_assists": scored, "difference": (rating - scored, se),
        "holds": rating >= 0.5 and rating - scored > 2 * se,
    }  # fmt: skip


def out_of_league(x: np.ndarray, y: np.ndarray, league: np.ndarray) -> np.ndarray:
    """Least squares for each league from the other four."""
    out = np.empty(len(y))
    for name in np.unique(league):
        here = league == name
        out[here] = x[here] @ np.linalg.lstsq(x[~here], y[~here], rcond=None)[0]
    return out


def later(rows: pl.DataFrame) -> dict[str, Any]:
    """Part 2, condition 2: the first half of the season against goals and assists in the second."""
    both = two_parts(rows, "half")
    y, league, club = (both[c].to_numpy() for c in ("scored_2", "league", "team_id"))
    position = both.select(
        (pl.col("position") == p).cast(pl.Float64).alias(p) for p in ("Defender", "Midfielder", "Forward")
    )
    ones = position.to_numpy()
    designs = {"position": ones}
    designs |= {c: np.column_stack([ones, both[c].to_numpy()]) for c in ("offensive_value", "scored")}
    error = {k: (y - out_of_league(x, y, league)) ** 2 for k, x in designs.items()}
    gaps = {k: clustered(error["offensive_value"] - error[k], club) for k in ("scored", "position")}
    return {
        "players": len(y), **{f"squared_error_{k}": float(v.mean()) for k, v in error.items()},
        "against_goals_and_assists": gaps["scored"], "against_position": gaps["position"],
        "holds": all(d + 2 * se < 0 for d, se in gaps.values()),
    }  # fmt: skip


def elevens(data: Path, rows: pl.DataFrame) -> dict[str, Any]:
    """Part 2, condition 3: the two starting elevens' first-half ratings against the goal difference."""
    first = rows.filter(pl.col("half") == 0)
    average = first.group_by("league", "position").agg(
        average=pl.col("vaep_value").sum() * 90 / pl.col("minutes_played").sum()
    )
    known = first.group_by("league", "team_id", "player_id").agg(pl.col("vaep_value", "minutes_played").sum())
    starters = (
        rows.filter((pl.col("half") == 1) & pl.col("is_starter"))
        .select("league", "game_id", "team_id", "player_id", "position")
        .join(average, on=["league", "position"])
        .join(known, on=["league", "team_id", "player_id"], how="left")
        .with_columns(pl.col("vaep_value", "minutes_played").fill_null(0))
        .with_columns(
            rating=(pl.col("vaep_value") + pl.col("average") * SHRINK / 90) * 90 / (pl.col("minutes_played") + SHRINK)
        )
    )
    teams = starters.group_by("league", "game_id", "team_id").agg(pl.col("rating").sum())
    games = pl.concat([pl.read_parquet(data / f"matches_{n}.parquet").with_columns(league=pl.lit(n)) for n in LEAGUES])
    pairs = games.filter(pl.col("side") == "home").join(
        games.filter(pl.col("side") == "away"), on="game_id", suffix="_a"
    )
    halves = rows.select("game_id", "team_id", "half").unique()
    margin = pl.concat(
        [
            pairs.select("game_id", "team_id", d=pl.col("goals") - pl.col("goals_a")),
            pairs.select("game_id", team_id=pl.col("team_id_a"), d=pl.col("goals_a") - pl.col("goals")),
        ]
    ).join(halves, on=["game_id", "team_id"])
    before = margin.filter(pl.col("half") == 0).group_by("team_id").agg(before=pl.col("d").mean())
    df = (
        pairs.join(teams.select("game_id", "team_id", "rating"), on=["game_id", "team_id"])
        .join(teams.select("game_id", "rating", team_id_a="team_id"), on=["game_id", "team_id_a"], suffix="_a")
        .join(before, on="team_id")
        .join(before.rename({"team_id": "team_id_a", "before": "before_a"}), on="team_id_a")
        .sort("game_id")
    )
    y = (df["goals"] - df["goals_a"]).to_numpy().astype(float)
    league, one = df["league"].to_numpy(), np.ones(df.height)
    designs = {
        "home": one[:, None],
        "elevens": np.column_stack([one, (df["rating"] - df["rating_a"]).to_numpy()]),
        "goal_difference": np.column_stack([one, (df["before"] - df["before_a"]).to_numpy()]),
    }
    error = {k: (y - out_of_league(x, y, league)) ** 2 for k, x in designs.items()}
    game = df["game_id"].to_numpy()
    gap = clustered(error["elevens"] - error["home"], game)
    return {
        "matches": len(y), **{f"squared_error_{k}": float(v.mean()) for k, v in error.items()},
        "against_home": gap, "against_goal_difference": clustered(error["elevens"] - error["goal_difference"], game),
        "holds": gap[0] + 2 * gap[1] < 0,
    }  # fmt: skip


def test(data: Path) -> dict[str, Any]:
    rows = pl.concat([player_matches(data, n) for n in LEAGUES])
    return {
        "possession_value": possession(data, "atomic", TEST),
        "spadl_on_the_same_matches": possession(data, "spadl", TEST),
        "rating_repeats": repeats(rows),
        "rating_later": later(rows),
        "rating_elevens": elevens(data, rows),
        "statsbomb_atomic": possession(data, "atomic", ("statsbomb",)),
        "statsbomb_spadl": possession(data, "spadl", ("statsbomb",)),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", type=Path, required=True)
    ap.add_argument("--kind", choices=KINDS, help="with --fit: one of the two models")
    for step in ("collect", "fit", "cross", "statsbomb", "test"):
        ap.add_argument(f"--{step}", action="store_true")
    args = ap.parse_args()
    if args.collect:
        collect(args.data)
    if args.fit:
        for kind in (args.kind,) if args.kind else KINDS:
            fit(args.data, kind)
    if args.cross:
        cross(args.data)
    if args.statsbomb:
        collect_statsbomb(args.data)
    if args.test:
        result = json.dumps(test(args.data), indent=2)
        (args.data / "result.json").write_text(result)
        print(result)


if __name__ == "__main__":
    main()
