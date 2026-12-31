"""What college 2-for-1 chances bring: go rate, extra possessions and points by situation, from the published files.

Run (the ``ncaa_{mbb,wbb}_pbp`` and ``ncaa_{mbb,wbb}_possessions`` releases in one folder; every season found for both
is used; ``--pro`` adds an NBA and a WNBA row per season from their possessions releases)::

    uv run python tools/models/ncaa_two_for_one_points.py <releases_dir> [--pro]

Writes ``ncaa_two_for_one_points.csv`` beside this file: one row per league and season, from
``ncaa_two_for_one_flags`` and ``ncaa_two_for_one_summary`` with their defaults (periods before regulation's last one,
outside garbage time), Division I against Division I. ``chances`` counts went, held and other; ``other_shot`` is the
share of ``other`` with a first shot (it left too little clock to be ``went`` and the possession ended too early to be
``held``). The pro rows are quarters 1-3 on the NBA rules. Each row checks that the flags left the possessions
unchanged.

Result, five seasons a league (2014, 2016, 2019, 2024, 2026): the ball comes back after 0.77 to 0.84 of ``went`` and
0.26 to 0.42 of ``held`` possessions, and ``went`` nets 0.44 to 0.66 points more to the period's end than ``held`` from
the same clock (every season's 90% interval is above 0.35). The NBA in the same seasons: 0.88 to 0.90, 0.40 to 0.49 and
0.56 to 0.83 points; the WNBA 0.82 to 0.88, 0.40 to 0.51 and 0.35 to 0.86. The go rate is the difference: 0.36 to 0.46
in college, rising in both leagues, against 0.62 to 0.71 in the NBA and 0.43 to 0.55 in the WNBA. A college clock never
shows a fraction, so ``extra_rate_1s_*`` equals ``extra_rate_*``.
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse.mbb.mbb_ncaa_two_for_one import (
    _PBP_COLS,
    _rules,
    ncaa_two_for_one_flags,
    ncaa_two_for_one_summary,
)
from sportsdataverse.nba.nba_loaders import load_nba_stats_possessions
from sportsdataverse.nba.nba_possession_flags import two_for_one_summary
from sportsdataverse.wnba.wnba_loaders import load_wnba_stats_possessions

if TYPE_CHECKING or __package__:
    from .release_season import release_season
else:  # Standalone script
    from release_season import release_season

LEAGUES = {"mens": "mbb", "womens": "wbb"}
POSS_COLS = [
    "contest_id", "season", "period", "poss_num", "poss_team", "home", "away", "home_espn_team_id",
    "away_espn_team_id", "is_garbage_time",
]  # fmt: skip


def division_one(poss: pl.DataFrame) -> pl.DataFrame:
    """Possessions of games between two teams with an ESPN id (a non-Division I team has none)."""
    ids = ("home_espn_team_id", "away_espn_team_id")
    return poss.filter(pl.all_horizontal(pl.col(c).cast(pl.Utf8).fill_null("").str.len_chars() > 0 for c in ids))


def line(league: str, season: int, summary: pl.DataFrame, flagged: pl.DataFrame, last_period: int) -> pl.DataFrame:
    """One output row; ``flagged`` gives ``other_shot``, from the same possessions as the summary's ``n_other``."""
    other = flagged.filter(
        pl.col("two_for_one") == "other",
        pl.col("period") < last_period,
        pl.col("is_garbage_time").cast(pl.Boolean) == False,  # noqa: E712
        pl.col("poss_team" if "poss_team" in flagged.columns else "offense_team_id").is_not_null(),
    )["first_shot_clock"]
    if other.len() != summary["n_other"].item():
        raise ValueError(f"{league} {season}: {other.len()} other possessions, {summary['n_other'].item()} summarized")
    return summary.select(
        pl.lit(league).alias("league"),
        pl.lit(season).alias("season"),
        pl.sum_horizontal("n_went", "n_held", "n_other").alias("chances"),
        pl.all(),
        pl.lit(other.is_not_null().mean()).alias("other_shot"),
    )


def college_season(folder: Path, league: str, season: int) -> pl.DataFrame:
    code = LEAGUES[league]
    poss = pl.read_parquet(folder / f"ncaa_{code}_possessions_{season}.parquet", columns=POSS_COLS)
    pbp = pl.read_parquet(folder / f"ncaa_{code}_pbp_{season}.parquet", columns=_PBP_COLS)
    flagged = ncaa_two_for_one_flags(poss, pbp, league=league)
    if not flagged.select(POSS_COLS).equals(poss):
        raise ValueError(f"{league} {season}: the flags changed the possessions")
    d1 = division_one(flagged)
    last_period = [r for r in _rules(league) if r.first_season <= season][-1].last_period
    return line(league, season, ncaa_two_for_one_summary(d1, league=league, by=()), d1, last_period)


def pro_season(league: str, season: int) -> pl.DataFrame:
    """The pro possessions release already carries the flags; -1 leaves out the 4th quarter and overtime."""
    # the NBA loader takes the season's START year, the WNBA one its year
    poss = (
        release_season(load_nba_stats_possessions, season - 1)
        if league == "nba"
        else release_season(load_wnba_stats_possessions, season)
    )
    return line(league, season, two_for_one_summary(poss, by=(), late_margin_max=-1), poss, 4)


def seasons_in(folder: Path, code: str) -> list[int]:
    have = [
        {int(f.stem.rsplit("_", 1)[1]) for f in folder.glob(f"ncaa_{code}_{kind}_*.parquet")}
        for kind in ("pbp", "possessions")
    ]
    return sorted(have[0] & have[1])


def main(folder: Path, pro: bool) -> None:
    found = {league: seasons_in(folder, code) for league, code in LEAGUES.items()}
    rows = [college_season(folder, league, s) for league, seasons in found.items() for s in seasons]
    if pro:
        rows += [
            pro_season(league, s) for league in ("nba", "wnba") for s in sorted({*found["mens"], *found["womens"]})
        ]
    out = pl.concat(rows)
    out.write_csv(Path(__file__).with_suffix(".csv"), float_precision=4)
    print(out)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="College 2-for-1 go rates and points, from the published files.")
    ap.add_argument(
        "folder", type=Path, metavar="releases_dir", help="ncaa_{mbb,wbb}_{pbp,possessions}_<season>.parquet"
    )
    ap.add_argument("--pro", action="store_true", help="add NBA and WNBA rows for the same seasons")
    args = ap.parse_args()
    main(args.folder, args.pro)
