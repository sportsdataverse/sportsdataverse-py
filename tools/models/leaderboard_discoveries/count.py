"""How many names at the top of our player leaderboards are there by more than luck? (ACC-2026-0201, item 1.4)

A leaderboard is the extremes of thousands of noisy estimates, and we print it without saying so. This counts,
board by board, how many players are better than average once the number of players looked at is allowed for.

Rule, written before any number below was computed
--------------------------------------------------
* **Boards.** One-season plus-minus ratings, each as offense, defense and net:

  - men's and women's college, the published ``ncaa_mbb_rapm`` and ``ncaa_wbb_rapm``, 2022 to 2026, players with
    1,000 possessions (both ends added);
  - NBA (2,000 possessions) and WNBA (1,000), 2009 to 2013, refitted from the published possessions with the
    shipped ``ridge_rapm_coef`` and ``RAPM_PENALTY``, because their files carry no error. Seasons from 2014 on
    are left alone in both leagues. Checked before counting: the refit equals the published NBA rating (2012, to
    1e-14); the published WNBA ratings came from an earlier build of the same possessions with a few lineups
    different (correlation 0.995 to 0.999, the same spread), so the WNBA boards are the refit's, not the file's.

* **From a rating to a test.** The files print a shrunken estimate ``e`` and its posterior error ``s``. With the
  prior error ``t`` (what a player with no possessions gets) the evidence of the season alone is
  ``e / s**2 / sqrt(1/s**2 - 1/t**2)``, a standard normal for a player who is exactly average. That is algebra,
  not an approximation, as long as the model's own assumptions hold.
* **Corrections.** Benjamini-Hochberg over every qualified player on the board, one-sided (better than average),
  at a false discovery rate of 10%. Beside it, the shrunken view: a player's chance of being better than average,
  and of being at least one point per 100 possessions better, straight from ``e`` and ``s``.
* **Precondition, on the NBA and WNBA boards.** The season's points are dealt out again at random among its
  possessions 200 times, so that no player matters. The correction must then find anyone at all in at most 15%
  of the redrawn boards (10% is the target; the rest is room for 200 draws). A league that fails has errors
  that are too small, and its counts are not to be used. The college boards have no possessions here, so they
  rest on the split-half check of their errors in ``mbb_ncaa_rapm_league``.
* **Verdict, per board.** It "needs a caution" if in the middle season fewer than half of its top 25 names
  survive the correction.
* **Also reported:** a harder redraw that keeps each team's points in each game and only shuffles them among its
  own possessions. What it finds is team quality landing on players, not chance.
* **Whatever the result,** no page and no file changes here; a caution on a board is a proposal.

Result, 2026-12-26. Names in the top 25 that survive the correction, by season, and the middle season's verdict
(college 2022 to 2026, professional 2009 to 2013):

=======  ==================  =====================  =====================
board    offense             defense                net
=======  ==================  =====================  =====================
men      10 11 18 25 22      0 2 1 5 2, caution     25 in every season
women    25 in every season  25 in every season     25 in every season
NBA      13 8 13 13 4        4 0 2 2 1, caution     11 7 10 2 6, caution
WNBA     3 1 2 7 7, caution  0 0 0 0 0, caution     0 0 0 3 6, caution
=======  ==================  =====================  =====================

* So six of the twelve boards need a caution: every WNBA one, NBA defense and net, and men's college defense. NBA
  offense clears the line by half a name (13 of 25), and no more than that should be read into it.
* The precondition holds: with the season's points dealt out at random, the correction finds anyone in 3% to 4% of
  redrawn boards, against the 15% allowed.
* The shrunken view is kinder, as it should be. In the middle season the top 25 on NBA net average a 94% chance of
  being better than average; on WNBA defense, 75%. A name that does not survive is unproven from one season, not shown to be
  ordinary.
* "Better than average" is a low bar in college, where teams differ far more. The women's top 25 on net comes from 13
  to 18 teams, and one season of plus-minus shares credit among teammates. Keeping each team's points in each game
  and shuffling them only inside it still finds someone on 0% to 20% of professional boards; there is no such check here
  for college.
* These are one-season plus-minus ratings alone. Ratings that also use a box score or earlier seasons are not judged.

Usage::

    uv run python tools/models/leaderboard_discoveries/count.py --board mbb
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from statistics import median
from typing import Any

import numpy as np
import polars as pl
from scipy.stats import norm

from sportsdataverse.mbb import load_ncaa_mbb_rapm
from sportsdataverse.nba import load_nba_stats_possessions, load_nba_stats_schedules
from sportsdataverse.nba.nba_player_factor_rapm import nba_factor_rapm_rows
from sportsdataverse.nba.nba_rapm import RAPM_PENALTY, build_rapm_design, ridge_rapm_coef
from sportsdataverse.wbb import load_ncaa_wbb_rapm
from sportsdataverse.wnba import load_wnba_stats_possessions, load_wnba_stats_schedules

HERE = Path(__file__).resolve().parent
COLLEGE = {"mbb": load_ncaa_mbb_rapm, "wbb": load_ncaa_wbb_rapm}
COLLEGE_SEASONS = tuple(range(2022, 2027))
PRO_SEASONS = tuple(range(2009, 2014))
FLOOR = {"mbb": 1000, "wbb": 1000, "nba": 2000, "wnba": 1000}
STATS = ("offense", "defense", "net")
RATE = 0.10
TOP = 25
MATTERS = 1.0
DRAWS = 200
MAX_NULL = 0.15
SEED = 20261226


def season_z(est: np.ndarray, se: np.ndarray, prior: float) -> np.ndarray:
    """The season's own evidence that a player is not average, with the prior taken back out."""
    info = np.maximum(1.0 / se**2 - 1.0 / prior**2, 0.0)
    return np.divide(est / se**2, np.sqrt(info), out=np.zeros_like(est), where=info > 1e-9 / prior**2)


def discoveries(z: np.ndarray, rate: float = RATE) -> np.ndarray:
    """Benjamini-Hochberg, one-sided: which players are better than average at this false discovery rate."""
    p = norm.sf(z)
    order = np.argsort(p)
    ok = np.flatnonzero(p[order] <= rate * np.arange(1, len(p) + 1) / len(p))
    found = np.zeros(len(p), dtype=bool)
    if len(ok):
        found[order[: ok[-1] + 1]] = True
    return found


def board(est: np.ndarray, se: np.ndarray, prior: float) -> dict[str, Any]:
    """One leaderboard's counts."""
    found = discoveries(season_z(est, se, prior))
    top = np.argsort(-est)[:TOP]
    return {
        "players": len(est),
        "found": int(found.sum()),
        "top_found": int(found[top].sum()),
        "top_chance_above_average": float(np.median(norm.cdf(est[top] / se[top]))),
        "top_chance_matters": float(np.median(norm.cdf((est[top] - MATTERS) / se[top]))),
    }


def college_season(league: str, season: int) -> dict[str, Any]:
    """The three boards of one published college season."""
    d = COLLEGE[league]([season])
    names = {"offense": "orapm", "defense": "drapm", "net": "rapm_net"}
    prior = {k: float(d[f"{c}_se"].max()) for k, c in names.items()}
    q = d.filter(pl.col("off_poss") + pl.col("def_poss") >= FLOOR[league])
    return {k: board(q[c].to_numpy(), q[f"{c}_se"].to_numpy(), prior[k]) for k, c in names.items()}


def pro_rows(league: str, season: int) -> pl.DataFrame:
    """The regular-season possessions of the season ending in ``season``, all ten players known."""
    if league == "nba":
        poss, schedule = load_nba_stats_possessions(season - 1), load_nba_stats_schedules(season - 1)
    else:
        poss, schedule = load_wnba_stats_possessions(season), load_wnba_stats_schedules(season)
    games = nba_factor_rapm_rows(poss, schedule, "regular-season")["game_id"].unique()
    slots = [f"{side}_player_{i}" for side in ("off", "def") for i in range(1, 6)]
    rows = poss.with_columns(pl.col("game_id").cast(pl.String)).filter(pl.col("game_id").is_in(games.implode()))
    return rows.drop_nulls(slots).select("game_id", "offense_team_id", "points", *slots)


def split_coef(coef: np.ndarray) -> dict[str, np.ndarray]:
    """Offense, defense (positive is good) and net per 100 from the design's ``2P`` coefficients."""
    half = len(coef) // 2
    off, deff = 100.0 * coef[:half], -100.0 * coef[half:]
    return {"offense": off, "defense": deff, "net": off + deff}


def pro_season(league: str, season: int, draws: int = DRAWS) -> dict[str, Any]:
    """The three boards of one refitted season, and what the two redraws find on them."""
    rows = pro_rows(league, season)
    x, y, _ = build_rapm_design(rows)
    n, penalty = len(y), RAPM_PENALTY["00" if league == "nba" else "10"]
    mean = np.asarray(x.mean(axis=0)).ravel()
    gram = (x.T @ x).toarray() - n * np.outer(mean, mean)
    inverse = np.linalg.inv(gram + penalty * np.eye(len(gram)))
    half, at = len(gram) // 2, np.arange(len(gram) // 2)
    cross = -2.0 * inverse[at, half + at]  # net is offense minus the raw defense coefficient
    unit = {"offense": np.diag(inverse)[:half], "defense": np.diag(inverse)[half:]}
    unit["net"] = unit["offense"] + unit["defense"] + cross
    unit_prior = {"offense": 1 / penalty, "defense": 1 / penalty, "net": 2 / penalty}
    df = float(np.sum(inverse * gram))
    keep = np.asarray(x.sum(axis=0)).ravel()
    keep = np.flatnonzero(keep[:half] + keep[half:] >= FLOOR[league])

    def boards(points: np.ndarray, coef: np.ndarray) -> dict[str, tuple[np.ndarray, np.ndarray, float]]:
        fitted = points.mean() + x @ coef - mean @ coef
        sigma = 100.0 * (((points - fitted) ** 2).sum() / (n - df)) ** 0.5
        est = split_coef(coef)
        return {s: (est[s][keep], sigma * np.sqrt(unit[s][keep]), sigma * unit_prior[s] ** 0.5) for s in STATS}

    out: dict[str, Any] = {s: board(*b) for s, b in boards(y, ridge_rapm_coef(x, y, penalty)).items()}
    rng = np.random.default_rng(SEED + season)
    side = rows.select(pl.struct("game_id", "offense_team_id").rank("dense")).to_series().to_numpy()
    side_order = np.argsort(side, kind="stable")
    for kind in ("redraw", "within_team_game"):
        counts: dict[str, list[int]] = {s: [] for s in STATS}
        for _ in range(draws):
            if kind == "redraw":
                y_new = rng.permutation(y)
            else:
                y_new = np.empty(n)
                y_new[side_order] = y[np.lexsort((rng.random(n), side))]
            coef = inverse @ (x.T @ y_new - n * mean * y_new.mean())
            for s, b in boards(y_new, coef).items():
                counts[s].append(int(discoveries(season_z(*b)).sum()))
        for s in STATS:
            out[s][f"{kind}_any"] = float(np.mean(np.array(counts[s]) > 0))
            out[s][f"{kind}_found"] = float(np.mean(counts[s]))
    return out


def summarize(seasons: dict[int, dict[str, Any]]) -> dict[str, Any]:
    """The rule in the module docstring, for one league."""
    out: dict[str, Any] = {}
    for s in STATS:
        rows = [v[s] for v in seasons.values()]
        middle = median(r["top_found"] for r in rows)
        out[s] = {
            "players": median(r["players"] for r in rows),
            "found": median(r["found"] for r in rows),
            "top_found": middle,
            "top_chance_above_average": median(r["top_chance_above_average"] for r in rows),
            "top_chance_matters": median(r["top_chance_matters"] for r in rows),
            "needs_a_caution": middle < TOP / 2,
        }
        if "redraw_any" in rows[0]:
            out[s]["redraw_any"] = float(np.mean([r["redraw_any"] for r in rows]))
            out[s]["within_team_game_found"] = float(np.mean([r["within_team_game_found"] for r in rows]))
            out[s]["errors_usable"] = out[s]["redraw_any"] <= MAX_NULL
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--board", choices=sorted(FLOOR), required=True)
    args = parser.parse_args()
    if args.board in COLLEGE:
        seasons = {s: college_season(args.board, s) for s in COLLEGE_SEASONS}
    else:
        seasons = {s: pro_season(args.board, s) for s in PRO_SEASONS}
    result = {"summary": summarize(seasons), "seasons": seasons}
    (HERE / f"result_{args.board}.json").write_text(json.dumps(result, indent=1) + "\n")
    print(json.dumps(result["summary"], indent=1))


if __name__ == "__main__":
    main()
