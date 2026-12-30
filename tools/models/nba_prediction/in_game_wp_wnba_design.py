"""Why the WNBA in-game win probability never opens above 80%, and the formula that may replace it (2026-12-30).

The shipped WNBA booster opens between 10% and 80% whatever the pregame chance. Two causes, both measured here:

* The start it was fit on is not the one it is served. It was fit on the weekly as-of rating, which is overconfident:
  its starts of 80% or more said 87.5% and won 81.0% (2013 to 2025, 368 games). The booster learned to pull them in. The
  game pages start it from the rated prior (``nba_rated_prior``), which is not: 84.9% said, 86.0% won (293 games).
* The trees count plays while the pregame chance is one number a game, the fault the NBA booster had
  (``in_game_wp_design.py``).

The rule was written before any candidate was scored:

* **Choosing.** Forward folds: test 2022, 2023, 2024 and 2025, each trained on 2013 up to the season before (the
  three-season booster, the shipped recipe, on the three seasons before). The score,
  the paired comparison and the shape checks are the NBA script's: play log loss averaged inside a game, then over
  games; a tie at the tip within 6 points of the start for any start from 3% to 97%; a 10% underdog up 25 with five
  minutes left at 95% or more, and the mirror. Take the simplest candidate within one standard error of the best among
  those that pass every shape check on every fold.
* **Adopting**, once, on the finished 2027 season: against the shipped booster, the mean paired difference plus two
  standard errors is at most +0.002, and the largest calibration gap over tenths of the chance, on every play, is at
  most 0.05 or no larger than the booster's. A miss is a miss: the owner decides, the limits stay.

**First look, weekly start.** No candidate passed the shape checks. The formula missed by the least (12 to 15 points at
the tip), which is what led to the start itself.
**Second look, rated start, same rule.** The formula is the best and the only one that passes every check: 0.4205
against 0.4303 for the shipped recipe as it is served, -0.0098 with a standard error of 0.0025 over 1,079 games. It is
the choice. Being a second look, that is a lead for 2027 to confirm, not a pass.

Not settled by it: calibration. The largest gap was smaller for the served recipe in three of the four seasons (2023 6.4
points against the formula's 7.0, 2024 3.0 against 3.2, 2025 7.5 against 8.2) and larger only in 2022 (10.1 against 5.3).
By the 2027 rule the formula would have missed that check in 2023 and 2025. A WNBA season is 240 to 310 games, so these
gaps are noisy. 2024 and 2025 are not untouched either: the shipped booster trained on 2024 and was
gated on 2025. 2026 is not read here: ``wp_model_cards.py`` reserves it for the simulation-against-market test.
``wnba_win_prob.build_wnba_season_wp`` still starts from the weekly rating, so adopting the formula means giving it the
rated prior too.

Run (any IP; the pbp, schedule, team box and possession releases; about 6 minutes without the cache)::

    uv run python tools/models/nba_prediction/in_game_wp_wnba_design.py --cache .cache/wp_design
"""

from __future__ import annotations

import argparse
import importlib.util
import json
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_game_page import home_prior
from sportsdataverse.nba.nba_rated_prior import nba_rated_priors

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("in_game_wp_design", HERE / "in_game_wp_design.py")
assert _spec is not None and _spec.loader is not None
nba = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(nba)
fit = nba.fit

FIRST, LAST = 2013, 2025
TESTS = (2022, 2023, 2024, 2025)
nba.SECS = SECS = fit.REGULATION_SECONDS["10"]  # the shared shape checks open at the league's own regulation length


def frame(season: int, cache: Path, start: str) -> pl.DataFrame:
    """One season's plays, starting from the ``weekly`` rating the booster was fit on or the ``rated`` one it is served."""
    path, ratings = cache / f"wnba_{season}.parquet", cache / f"wnba_rated_{season}.parquet"
    cache.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        fit.season_frame("10", season).write_parquet(path)
    plays = pl.read_parquet(path)
    if start == "weekly":
        return plays
    if not ratings.exists():
        nba_rated_priors(season, league_id="10").select("game_id", "rated_home_prob").write_parquet(ratings)
    rated = pl.read_parquet(ratings).with_columns(pl.col("game_id").cast(plays.schema["game_id"]))
    chance = pl.col("rated_home_prob").fill_null(home_prior(None, False, league="wnba")[0])
    return (
        plays.join(rated, on="game_id", how="left", validate="m:1", maintain_order="left")
        .with_columns((chance / (1 - chance)).log().alias("pregame_logit"))
        .drop("rated_home_prob")
    )


def passes(shape: dict[str, float]) -> bool:
    return (
        shape["largest_opening_gap"] <= 0.06
        and shape["underdog_up_25_5_min"] >= 0.95
        and shape["favorite_down_25_5_min"] <= 0.05
    )


def folds(cache: Path, fit_on: str, scored_on: str) -> tuple[dict[str, np.ndarray], dict[str, dict[str, Any]]]:
    """Game losses of every candidate over the four test seasons, with each fold's shape and calibration gap."""
    losses: dict[str, list[np.ndarray]] = {}
    seen: dict[str, dict[str, Any]] = {}
    for test in TESTS:
        plays = pl.concat([frame(s, cache, fit_on) for s in range(FIRST, test)])
        held = frame(test, cache, scored_on)
        for name, model in nba.candidates(plays, test - 1).items():
            losses.setdefault(name, []).append(nba.game_log_loss(held, nba.predict(model, held)))
            seen.setdefault(name, {})[str(test)] = nba.shape(model) | {"largest_gap": nba.largest_gap(model, held)}
    return {n: np.concatenate(v) for n, v in losses.items()}, seen


def starts(cache: Path) -> dict[str, dict[str, float]]:
    """How each start does as a forecast of the game: its Cox slope, its Brier score, and its starts of 80% or more."""
    out = {}
    for start in ("weekly", "rated"):
        games = pl.concat(
            [
                frame(s, cache, start).group_by("game_id").agg(pl.col("pregame_logit", "home_win").first())
                for s in range(FIRST, LAST + 1)
            ]
        )
        p, y = 1 / (1 + np.exp(-games["pregame_logit"].to_numpy())), games["home_win"].to_numpy()
        high = p >= 0.8
        out[start] = {
            "games": games.height,
            "calibration_slope": round(fit.calibration_slope(y, p), 3),
            "brier": round(float(((p - y) ** 2).mean()), 4),
            "starts_at_80_or_more": int(high.sum()),
            "said": round(float(p[high].mean()), 3),
            "won": round(float(y[high].mean()), 3),
        }
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--cache", type=Path, default=Path(".cache/wp_design"))
    cache = ap.parse_args().cache
    first, first_seen = folds(cache, "weekly", "weekly")
    today, today_seen = folds(cache, "weekly", "rated")
    second, second_seen = folds(cache, "rated", "rated")
    served = today["booster_three_seasons"]

    def table(losses: dict[str, np.ndarray], seen: dict[str, Any], against: np.ndarray) -> dict[str, Any]:
        return {
            n: nba.paired(x, against)
            | {"passes_every_shape_check": all(map(passes, seen[n].values())), "folds": seen[n]}
            for n, x in sorted(losses.items(), key=lambda kv: float(kv[1].mean()))
        }

    shipped = fit.load_model(fit.MODELS_DIR / fit.LEAGUES["10"]["artifact"])
    coefficients = fit.fit_formula(pl.concat([frame(s, cache, "rated") for s in range(FIRST, LAST + 1)]), SECS)
    report = {
        "rule": "see the docstring of in_game_wp_wnba_design.py",
        "starts": starts(cache),
        "first_look_weekly_start": table(first, first_seen, first["booster_three_seasons"]),
        "second_look_rated_start": table(
            second | {"booster_as_served_today": served},
            second_seen | {"booster_as_served_today": today_seen["booster_three_seasons"]},
            served,
        ),
        "shipped_booster_shape": nba.shape(shipped),
        "formula": {
            "train_seasons": [FIRST, LAST],
            "coefficients": list(coefficients),
            "shape": nba.shape(fit._ClockFormula(SECS, coefficients, {})),
        },
    }
    out = HERE / "in_game_wp_wnba_design.json"
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
