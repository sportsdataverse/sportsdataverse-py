"""Points per inch of height that the box prior of the newest joint impact rating lacks on each side of the ball.

Run it after ``every_step.py more``, on the same folders::

    python tools/models/joint_impact/height.py --panel PANEL --data DATA --out OUT

A box score sees little of what a tall defender does, so the box prior rates him too low on defense and a small one too
high. ``every_step.py`` fits on margins, which a shift between the two sides hardly moves. This stage scores each side
by itself: the points per 100 possessions every team scored the season after, against its players' offense and its
opponents' defense, each weighted by minutes. The amounts are fitted walk forward at the anchors of ``every_step.py``,
with that stage's settings of the same anchor, and written to ``result_<league>_height.json``. The offense is fitted
beside the defense once, to show it is not clear, and then left out.

The rule, set before the fit: the defense amount is used if the error by side is lower with its 95% interval below zero,
and the error of the margin is no more than 0.05 higher, as played and without the shooters' luck.
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import time
from pathlib import Path
from typing import Any

import every_step as es
import numpy as np
import polars as pl
from fit import compare
from scipy.sparse import csr_matrix

from sportsdataverse.nba._joint_impact_build import lean_by_height
from sportsdataverse.nba.nba_joint_impact import JointImpactParams, _newcomers, _roll

#: Squared points per 100 possessions that one team's game leaves unexplained.
GAME_VARIANCE = {"nba": 111.0, "wnba": 140.0}
#: The prior: no lean, give or take this many points per inch.
WIDE = 0.1
_GAMES: dict[int, tuple[Any, ...]] = {}


def side_games(at: es.Paths, season: int) -> tuple[Any, ...]:
    """Every team's points per 100 possessions in a season's games, and who played on either side.

    Returns:
        The player ids, the minutes of a team's own players and of its opponents' (a row for each team's game, the
        five on the floor adding to 5), the points per 100 possessions, and the intercept and home court beside them.
    """
    count = pl.col("min", "pts", "fga", "fta", "oreb", "tov").cast(pl.Float64).fill_null(0.0)
    logs = at.stats("player_game_logs", season).filter(
        pl.col("player_id").is_not_null() & (pl.col("season_type") == "regular-season")
    )
    logs = (
        es.whole_ids(logs)
        .select(
            "game_id",
            pl.col("player_id", "team_id").cast(pl.Int64),
            count,
            home=pl.col("matchup").str.contains(" vs. "),
        )
        .unique(["game_id", "player_id"], keep="first", maintain_order=True)
        .with_columns(share=5 * pl.col("min") / pl.col("min").sum().over("game_id", "team_id"))
    )
    used = pl.col("fga").sum() + 0.44 * pl.col("fta").sum() - pl.col("oreb").sum() + pl.col("tov").sum()
    teams = logs.group_by("game_id", "team_id").agg(pl.col("pts").sum(), pl.col("home").first(), used=used)
    other = teams.select("game_id", other_id="team_id", other_home="home", other_used="used")
    teams = teams.join(other, on="game_id").filter(pl.col("team_id") != pl.col("other_id")).sort("game_id", "team_id")
    teams = teams.with_row_index("row")
    who, column = np.unique(logs["player_id"].to_numpy(), return_inverse=True)
    logs = logs.with_columns(column=pl.Series(column))

    def minutes(team: str) -> Any:
        m = logs.join(teams.select("game_id", "row", team_id=team), on=["game_id", "team_id"])
        at = (m["row"].to_numpy().astype(np.int64), m["column"].to_numpy())
        return csr_matrix((m["share"].to_numpy(), at), shape=(teams.height, len(who)))

    scored = 200.0 * teams["pts"].to_numpy() / (teams["used"] + teams["other_used"]).to_numpy()
    home = teams["home"].to_numpy().astype(float) - teams["other_home"].to_numpy().astype(float)
    return who, minutes("team_id"), minutes("other_id"), scored, np.column_stack([np.ones(len(home)), home])


def side_forecasts(season: int, rated: dict[int, Any], box: pl.DataFrame, p: JointImpactParams) -> pl.DataFrame:
    """The study's forecasts for the season after ``season``, split into offense ``o`` and defense ``d``."""
    data = es._DATA
    assert data is not None
    total = data.forecast(season, rated, p)
    now, state = rated[season]
    w = pl.col("off_poss") + pl.col("def_poss")
    lean = pl.col("o_skill") - pl.col("d_skill")
    ahead = _roll(state, season + 1, p).select("player_id", "o_skill", "d_skill", lean=lean)
    step = (pl.col("o_box_next") - pl.col("o_box_prior")).fill_null(0.0).fill_nan(0.0) - (
        pl.col("d_box_next") - pl.col("d_box_prior")
    ).fill_null(0.0).fill_nan(0.0)
    own = box.filter(pl.col("season") == season).select(pl.col("player_id").cast(pl.Int64), step=step)
    known = ahead.join(now.select("player_id", "off_poss", "def_poss"), on="player_id", how="left")
    known = known.join(own, on="player_id", how="left").with_columns(
        lean=pl.col("lean")
        + p.projection_share
        * pl.when(pl.col("off_poss").is_not_null()).then(pl.col("step").fill_null(0.0)).otherwise(0)
    )
    known = known.with_columns(lean=pl.col("lean") - (pl.col("lean") * w).sum() / w.sum())
    history = pl.concat([ratings for s, (ratings, _) in rated.items() if s <= season])
    history = history.with_columns(joint_impact=pl.col("o_joint_impact") - pl.col("d_joint_impact"))
    new = _newcomers(total.select("player_id"), season + 1, history, data.ages, data.players)
    both = total.join(known.select("player_id", "lean"), on="player_id", how="left", maintain_order="left")
    both = both.join(new, on="player_id", how="left", maintain_order="left")
    lean = pl.coalesce("lean", "first")
    return both.select("player_id", "forecast", o=(pl.col("forecast") + lean) / 2, d=(pl.col("forecast") - lean) / 2)


def misses(
    job: tuple[int, tuple[float, float], int, int], using: tuple[JointImpactParams, np.ndarray] | None = None
) -> dict[int, dict[str, np.ndarray]]:
    """What the forecasts miss by, by predicted season: each side, and the margin with and without luck.

    The job is the anchor whose settings are used, the points per inch on offense and defense, and the first and last
    season forecast from. ``using`` has other settings and box amounts than the anchor's.
    """
    data = es._DATA
    assert data is not None
    anchor, (offense, defense), first, last = job
    p, x = using or settings(data.league, anchor)
    box = lean_by_height(data.box(x), data.players, {"o": offense, "d": defense}, es.LEAGUES[data.league])
    rated, out = data.rate(x, last, box, p), {}
    for s in range(first, last + 1):
        f = side_forecasts(s, rated, box, p)
        if s + 1 not in _GAMES:
            _GAMES[s + 1] = side_games(es.Paths(*_AT), s + 1)
        who, own, other, scored, beside = _GAMES[s + 1]
        j = pl.DataFrame({"player_id": who}).join(f, on="player_id", how="left", maintain_order="left")
        o, d = (j[side].fill_null(0.0).to_numpy() for side in "od")
        left = scored - own @ o + other @ d
        q, _ = np.linalg.qr(beside)
        margin = data.misses(s, f)
        out[s + 1] = {"side": left - q @ (q.T @ left), "margin": margin, "luck_free": margin - data.luck[s]}
    return out


def settings(league: str, anchor: int) -> tuple[JointImpactParams, np.ndarray]:
    """The settings and the box amounts ``every_step.py more`` found at an anchor; the last season's are the final ones."""
    found = json.loads((es.HERE / f"result_{league}_more_steps{es.RESULT}.json").read_text(encoding="utf-8"))
    values = found["walk_forward_settings"].get(str(anchor)) or found["settings"] | found["box_amounts"]
    x = np.zeros(len(es.ALL))
    for n in es.BOXES:
        x[es.AT[n]] = values.get(n, 0.0)
    return JointImpactParams(**{n: v for n, v in values.items() if n in JointImpactParams.__dataclass_fields__}), x


_AT: tuple[Any, ...] = ()


def _open(at: tuple[Any, ...]) -> None:
    global _AT
    _AT = at
    es._open(es.Paths(*at))


def fit(anchor: int, first: int, pool: Any, sides: tuple[int, ...], variance: float) -> tuple[np.ndarray, np.ndarray]:
    """Points per inch on the ``sides`` (0 offense, 1 defense) that best predict the seasons through ``anchor``.

    Returns:
        The two amounts and their standard errors, 0 for a side left out.
    """
    amount, error, tries = np.zeros(2), np.zeros(2), 0.5 * WIDE * np.eye(2)
    for _ in range(2):  # a second step from where the first one ended: the filter is not quite linear in them
        jobs = [amount, *(amount + tries[i] for i in sides)]
        here, *moved = (
            np.concatenate([e["side"] for e in found.values()])
            for found in pool.map(
                misses, [(anchor, (float(a), float(b)), first, anchor - 1) for a, b in jobs], chunksize=1
            )
        )
        slope = np.column_stack([(m - here) / (0.5 * WIDE) for m in moved])
        left = slope.T @ slope / variance + np.eye(len(sides)) / WIDE**2
        on = list(sides)
        amount[on] -= np.linalg.solve(left, slope.T @ here / variance + amount[on] / WIDE**2)
        error[on] = np.sqrt(np.diag(np.linalg.inv(left)))
    return amount, error


def main(argv: list[str] | None = None) -> None:
    """Fit the amounts, score them walk forward and write the result file."""
    ap = argparse.ArgumentParser()
    for name in ("panel", "data", "out"):
        ap.add_argument(f"--{name}", type=Path, required=True)
    ap.add_argument("--league", choices=tuple(es.LEAGUES), default="nba")
    ap.add_argument("--raw", default="")
    ap.add_argument("--workers", type=int, default=3)
    args = ap.parse_args(argv)
    if es.HEIGHT_FREE:
        raise SystemExit("a height-free fit has no points per inch: skip this stage")
    at = (args.panel, args.data, args.out, args.raw or es.panel_tool.LEAGUES[args.league].raw, args.league)
    t0, last, variance = time.time(), es.SEASONS[-1], GAME_VARIANCE[args.league]
    found: dict[str, dict[int, dict[str, np.ndarray]]] = {"with": {}, "without": {}}
    amounts: dict[str, Any] = {}
    with mp.get_context("spawn").Pool(args.workers, _open, (at,)) as pool:
        for anchor in (*es.ANCHORS, last):
            value, error = np.zeros(2), np.zeros(2)
            if anchor > es.ANCHORS[0]:  # before it nothing has been forecast yet
                value, error = fit(anchor, es.ANCHORS[0], pool, (1,), variance)
            amounts[str(anchor)] = {"defense": round(float(value[1]), 4), "error": round(float(error[1]), 4)}
            print(anchor, round(time.time() - t0), amounts[str(anchor)], flush=True)
            if anchor == last:
                continue
            through = min(anchor + 2, last - 1)
            jobs = [(anchor, (0.0, a), anchor, through) for a in (0.0, float(value[1]))]
            for name, part in zip(("without", "with"), pool.map(misses, jobs, chunksize=1), strict=True):
                found[name].update(part)
        both, error = fit(last, es.ANCHORS[0], pool, (0, 1), variance)
    seasons = [s for s in sorted(found["with"]) if s > es.ANCHORS[1]]  # the first anchor has no amount
    scores = {
        kind: compare(*({s: found[name][s][kind] ** 2 for s in seasons} for name in ("with", "without")))
        for kind in ("side", "margin", "luck_free")
    }
    used = scores["side"]["interval"][1] < 0 and all(scores[k]["delta_mse"] <= 0.05 for k in ("margin", "luck_free"))
    result = {
        "per_inch": {"o": 0.0, "d": amounts[str(last)]["defense"] if used else 0.0},
        "used": used,
        "with_minus_without": scores,
        "walk_forward": amounts,
        "both_sides": {n: [round(float(v[i]), 4) for i in (0, 1)] for n, v in (("amount", both), ("error", error))},
    }
    text = json.dumps(json.loads(json.dumps(result), parse_float=lambda v: round(float(v), 4)), indent=2)
    path = es.HERE / f"result_{args.league}_height{es.RESULT}.json"
    path.write_text(text + "\n", encoding="utf-8", newline="\n")
    print("done", round(time.time() - t0), text, flush=True)


if __name__ == "__main__":
    main()
