"""BB-D10 evidence: the numbers in ``tests/fixtures/bb_factor_rapm/README.md``, from the release assets.

Reads the ``{nba,wnba}_stats_possessions`` / ``_schedules`` and ``{nba,wnba}_player_impact`` releases
(network; about 4 GB peak for an NBA season) and prints, per league-season:

* the recombination error of the split and its totals against the published plain RAPM;
* the share of possessions whose remainder part (``other``) is non-zero;
* each part's own RidgeCV penalty beside the shared one;
* the year-over-year Spearman of every component over consecutive seasons.

``--transition`` prints the transition split's numbers instead, over ten seasons per league: the recombination error,
the points per possession in transition and on the rest, and every component's year-over-year Spearman, spread and
median standard error.

Usage::

    uv run --frozen python tools/models/factor_rapm/factor_rapm_evidence.py [--transition]
"""

from __future__ import annotations

import sys

import numpy as np
import polars as pl
from sklearn.linear_model import RidgeCV

from sportsdataverse._common.factor_rapm import FACTORS, TRANSITION_PARTS, factor_rapm, factor_targets
from sportsdataverse.nba import nba_loaders as N
from sportsdataverse.nba.nba_player_factor_rapm import nba_factor_rapm_rows
from sportsdataverse.nba.nba_rapm import DEFAULT_RAPM_ALPHAS, build_rapm_design
from sportsdataverse.wnba import wnba_loaders as W

#: league -> (seasons named by their end year, rank gate, year-over-year possession floor).
_LEAGUES = {"nba": ((2025, 2026), 400, 2000), "wnba": ((2024, 2025), 200, 1000)}
_OFF = [f"o_{f}_rapm" for f in FACTORS]
_DEF = [f"d_{'drb' if f == 'orb' else f}_rapm" for f in FACTORS]
_COMPONENTS = ["rapm", "o_rapm", "d_rapm", *_OFF, *_DEF]
_TRANSITION = [f"{side}_{p}_rapm" for side in "od" for p in TRANSITION_PARTS]
#: The ten seasons of the transition evidence, by end year.
_TRANSITION_SEASONS = range(2017, 2027)


def _rows(league: str, season: int) -> pl.DataFrame:
    """The regular-season possession rows of one season."""
    if league == "nba":
        poss, sched = N.load_nba_stats_possessions(season - 1), N.load_nba_stats_schedules(season - 1)
    else:
        poss, sched = W.load_wnba_stats_possessions(season), W.load_wnba_stats_schedules(season)
    return nba_factor_rapm_rows(poss, sched, "regular-season")


def _season(league: str, season: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The regular-season possession rows and the published regular-season player_impact of one season."""
    impact = N.load_nba_player_impact(season) if league == "nba" else W.load_wnba_player_impact(season)
    return _rows(league, season), impact.filter(pl.col("season_type") == "Regular Season")


def transition() -> None:
    """The transition split over ten seasons per league (README, "The transition split")."""
    metrics = [*_COMPONENTS, *_TRANSITION]
    for league, (_, gate, floor) in _LEAGUES.items():
        fits = []
        for season in _TRANSITION_SEASONS:
            out = factor_rapm(_rows(league, season), player_dtype=pl.Int64(), min_poss=gate)
            worst = max(
                out.select(
                    (pl.sum_horizontal(f"{s}_{p}_rapm" for p in TRANSITION_PARTS) - pl.col(f"{s}_rapm")).abs().max()
                ).item()
                for s in "od"
            )
            print(
                f"{league} {season}: {out.height} players, recombination {worst:.1e}, points per possession "
                f"{out['pts_per_trans_poss'][0]:.3f} in transition, {out['pts_per_nontrans_poss'][0]:.3f} on the rest"
            )
            fits.append(out.filter(pl.col("off_poss") + pl.col("def_poss") >= floor))
        pairs = [a.join(b, on="player_id", suffix="_next") for a, b in zip(fits, fits[1:])]
        n = np.array([p.height for p in pairs])
        print(f"{league}: {n.sum()} pairs of seasons over {floor} possessions")
        for m in metrics:
            rho = np.array([p.select(pl.corr(m, f"{m}_next", method="spearman")).item() for p in pairs])
            sd = np.mean([f[m].std() for f in fits])
            se = np.mean([f[f"{m}_se"].median() for f in fits])
            print(
                f"  {m}: Spearman {(rho * n).sum() / n.sum():.3f} ({rho.min():.2f} to {rho.max():.2f}), "
                f"sd {sd:.2f}, median se {se:.2f}"
            )


def main() -> None:
    for league, (seasons, gate, yoy_floor) in _LEAGUES.items():
        fits = {}
        for season in seasons:
            rows, impact = _season(league, season)
            out = factor_rapm(rows, player_dtype=pl.Int64(), min_poss=gate)
            fits[season] = out
            off = out.select((pl.sum_horizontal(_OFF) - pl.col("o_rapm")).abs().max()).item()
            deff = out.select((pl.sum_horizontal(_DEF) - pl.col("d_rapm")).abs().max()).item()
            both = out.join(impact, on="player_id", suffix="_pub", validate="1:1")
            vs = both.select(
                pl.corr("o_rapm", "o_rapm_pub").alias("r_o"),
                pl.corr("d_rapm", "d_rapm_pub").alias("r_d"),
                (pl.col("o_rapm") - pl.col("o_rapm_pub")).abs().max().alias("max_o"),
                (pl.col("d_rapm") - pl.col("d_rapm_pub")).abs().max().alias("max_d"),
                (pl.col("off_poss") - pl.col("off_poss_pub")).abs().max().alias("max_poss"),
            ).row(0, named=True)
            v = out["pts_per_fga"][0]
            parts = factor_targets(rows, v)
            other = parts.filter(pl.col("other").abs() > 1e-9).height / parts.height
            X, _, _ = build_rapm_design(rows)
            own = {f: float(RidgeCV(alphas=DEFAULT_RAPM_ALPHAS).fit(X, parts[f].to_numpy()).alpha_) for f in FACTORS}
            print(
                f"{league} {season}: {out.height} players, {rows.height} possessions, recombination "
                f"{off:.1e} / {deff:.1e}; vs player_impact ({both.height} matched) {vs}; other non-zero "
                f"{100 * other:.2f}%; shared alpha {out['ridge_alpha'][0]:.0f}, own alphas "
                + ", ".join(f"{f} {a:.0f}" for f, a in own.items())
            )
        a, b = (fits[s].filter(pl.col("off_poss") + pl.col("def_poss") >= yoy_floor) for s in seasons)
        pairs = a.join(b, on="player_id", suffix="_next")
        rho = {c: round(pairs.select(pl.corr(c, f"{c}_next", method="spearman")).item(), 3) for c in _COMPONENTS}
        print(f"{league} {seasons[0]} -> {seasons[1]}, {pairs.height} players over {yoy_floor} possessions: {rho}")


if __name__ == "__main__":
    transition() if "--transition" in sys.argv[1:] else main()
