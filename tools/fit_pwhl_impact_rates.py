# tools/fit_pwhl_impact_rates.py
"""Fit ``LEAGUE_CONSTANTS["pwhl"]``'s expected-goals rates and even-strength replacement level.

The same numbers ``tools/fit_nhl_special_teams_rates.py`` and ``tools/fit_nhl_replacement_level.py`` fit for the
NHL, by their own functions, on the path the ``pwhl_*`` functions run: ``adapt_pwhl_impact_inputs`` (the season's own
fitted ``PwhlCoordXGModel`` and the strength replayed from the penalties), then ``build_stints``. A PWHL team dresses
19 skaters, one more than an NHL one, so the pool is every skater below the top ``19 * n_teams`` by 5v5 time.

Shift charts start in 2024-25. Refit after a change to the PWHL shot model, to ``replay_strength``, ``build_stints``,
the RAPM or its penalty grid, after a rebuild of the PWHL files, and once a season is over.

Usage::

    uv run python tools/fit_pwhl_impact_rates.py --seasons 2025 2026
"""

from __future__ import annotations

import argparse
import math
import sys
from pathlib import Path

import polars as pl

from sportsdataverse.nhl.nhl_rapm import build_stints, nhl_skater_rapm
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
from sportsdataverse.pwhl._impact_contract import adapt_pwhl_impact_inputs

sys.path.insert(0, str(Path(__file__).parent))
from fit_nhl_replacement_level import ev_rate, replacement_pool, selected_penalty  # noqa: E402
from fit_nhl_special_teams_rates import pp_rate  # noqa: E402

REGULARS_PER_TEAM = 19


def season_rates(pbp: pl.DataFrame, shifts: pl.DataFrame) -> dict[str, float]:
    """One season's rates per 60, the pool's RAPM and the counts behind them."""
    plays, chart = adapt_pwhl_impact_inputs(pbp, shifts)
    stints = build_stints(chart, plays)
    league, seconds = ev_rate(stints)
    power_play, short = pp_rate(stints)
    penalty = selected_penalty(stints, league="pwhl")
    rapm = nhl_skater_rapm(
        pl.DataFrame(), pl.DataFrame(), league="pwhl", lam=penalty, strength_states=["5v5"], _stints=stints
    )
    teams = pl.concat([plays["home_abbr"], plays["away_abbr"]]).drop_nulls().n_unique()
    off, dfn, pool = replacement_pool(rapm, REGULARS_PER_TEAM * teams)
    return {
        "ev": league,
        "pp": power_play,
        "off": off,
        "def": dfn,
        "games": stints["game_id"].n_unique(),
        "ev_hours": seconds / 3600,
        "pp_hours": short / 3600,
        "teams": teams,
        "lambda": penalty,
        "pool": pool,
        "skaters": rapm.height,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--seasons", type=int, nargs="+", required=True, help="END years, e.g. 2025 = 2024-25")
    args = ap.parse_args(argv)
    fits = []
    for season in args.seasons:
        fit = season_rates(load_pwhl_pbp([season]), load_pwhl_shifts([season]))
        if not all(math.isfinite(fit[k]) for k in ("ev", "pp", "off", "def")):  # never average a NaN in
            print(f"{season}: no rate or no replacement pool (missing release asset?): {fit}", file=sys.stderr)
            return 1
        fits.append(fit)
        print(f"{season}: " + ", ".join(f"{k} {v:.4g}" for k, v in fit.items()), flush=True)
    ev, pp, off, dfn = (sum(f[k] for f in fits) / len(fits) for k in ("ev", "pp", "off", "def"))
    print(
        f"mean: league_xg_rate_ev {ev:.3f}, league_xg_rate_pp {pp:.3f}, pool off {off:+.4f} def {dfn:+.4f} -> "
        f"replacement_ev_off {ev + 5 * off:.3f}, replacement_ev_def {ev - 5 * dfn:.3f}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
