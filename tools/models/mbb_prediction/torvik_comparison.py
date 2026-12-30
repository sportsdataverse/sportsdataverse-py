"""Our men's ratings against Bart Torvik's T-Rank, each as it stood the day before the game (ACC-2026-0269).

A comparison only: it changes no rating and sets no gate. Written down before the first run:

* **Ratings.** Ours is the shipped configuration (``rating_ideas.rate_season``'s ``today``, from games before the date).
  Torvik's is the last daily row dated before the game, at most :data:`MAX_AGE` days old. A day's row already counts that
  day's games, so the row of the game day itself is never read.
* **Games.** The same finished Division I games for both, 2023 to 2026.
* **Scale.** Each rating's points of margin per point of gap, its home edge and its win probability spread are fitted the
  same way on 2022 alone, not taken from the shipped ones, which were fitted on 2024. Two things inside our rating were still
  chosen with scored seasons in view: its home edge (2024) and the prior's conference target (2023 to 2026).
* **Measure.** Log loss of the home win probability, ours minus Torvik's, with a 95% range clustered by date. "Better" or
  "worse" needs the whole range on one side of zero. Margin error, each season and each part of the season are reported beside it,
  and so is a mix of both ratings, whose gain over ours alone says how much Torvik's knows that ours does not.

The season files are downloaded by a person and read from ``--bundles``; this script never requests them. Torvik's page
states no terms for republishing, so ``--out`` must be outside this repository, and neither the rows nor the scores are committed::

    uv run python -m tools.models.mbb_prediction.torvik_comparison --bundles DIR --dir CACHE --out DIR/result.json

``DIR`` holds ``{year}_team_results_daily.zip`` for 2022 to 2026.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import polars as pl
from scipy.optimize import minimize_scalar
from scipy.stats import norm

from sportsdataverse._common_crosswalk_basketball import normalize_college_team
from sportsdataverse.mbb.mbb_crosswalk import _bart_keys
from sportsdataverse.mbb.torvik_timemachine import _read_bundle
from tools.models.mbb_prediction.rating_ideas import Z95, by_date, load_season, log_loss, rate_season

FIT = 2022
TEST = (2023, 2024, 2025, 2026)
MAX_AGE = 3
REPO = Path(__file__).resolve().parents[3]

#: T-Rank names the crosswalk's alias table does not reach, by ESPN team id: a name a daily file uses only for some dates.
NAMES = {"Texas A&M Commerce": "2837", "St. Francis NY": "2597", "St. Francis PA": "2598", "Saint Francis": "2598"}
#: Months of each part of the season.
PARTS = {"November": (11,), "December": (12,), "January and February": (1, 2), "March and April": (3, 4)}


def team_ids(names: list[str], teams: pl.DataFrame) -> dict[str, str]:
    """ESPN team id of each T-Rank name, from a season's ``load_mbb_team_crosswalk`` rows; an unknown name is left out."""
    known = {t: str(i) for t, i in teams.select("bart_team", "espn_team_id").drop_nulls().iter_rows()}
    by_key = {normalize_college_team(t): str(i) for t, i in teams.select("espn_location", "espn_team_id").iter_rows()}
    found = {}
    for name, key in zip(names, _bart_keys(list(names)), strict=True):
        team = known.get(name) or NAMES.get(name) or by_key.get(key)
        if team is not None:
            found[name] = team
    return found


def daily_ratings(bundle: Path, teams: pl.DataFrame) -> pl.DataFrame:
    """One season file as ``team_id, rated_on, em, counted``: the net rating and the games in the record, per team and day."""
    record = pl.col("record").cast(pl.Utf8).str.extract_groups(r"^\s*(\d+)\s*-\s*(\d+)")
    raw = _read_bundle(bundle.read_bytes(), str(bundle)).with_columns(
        (record.struct[0].cast(pl.Int64) + record.struct[1].cast(pl.Int64)).alias("counted")
    )
    ids = team_ids(raw["team"].unique().sort().to_list(), teams)
    # the last days of a file can list next season's new Division I teams, 0-0 (three of them from 2022-04-05)
    raw = raw.filter(pl.col("team").is_in(list(ids)) | (pl.col("counted").max().over("team").fill_null(1) > 0))
    unknown = sorted(set(raw["team"].to_list()) - set(ids))
    if unknown:
        raise ValueError(f"{bundle.name}: no ESPN team for {unknown}; add them to NAMES")
    out = raw.select(
        pl.col("team").replace_strict(ids, return_dtype=pl.Utf8).alias("team_id"),
        pl.col("date").alias("rated_on"),
        (pl.col("adjoe").cast(pl.Float64) - pl.col("adjde").cast(pl.Float64)).alias("em"),
        "counted",
    )
    twice = out.filter(pl.struct("team_id", "rated_on").is_duplicated())
    if twice.height:
        raise ValueError(
            f"{bundle.name}: two names for one team on a day: {twice['team_id'].unique().sort().to_list()}"
        )
    return out.sort("rated_on")


def before_game(games: pl.DataFrame, daily: pl.DataFrame, max_age: int = MAX_AGE) -> pl.DataFrame:
    """``games`` plus ``torvik``, the home net rating minus the away one, and each side's games counted by it.

    Reads the last row dated strictly before the game; ``torvik`` is null where a side has none within ``max_age`` days.
    """
    out = games.with_columns((pl.col("date") - pl.duration(days=1)).cast(pl.Date).alias("cut")).sort("cut")
    for side in ("home", "away"):
        out = out.join_asof(
            daily.rename({"em": f"{side}_em", "counted": f"{side}_counted", "rated_on": f"{side}_rated_on"}),
            left_on="cut",
            right_on=f"{side}_rated_on",
            by_left=f"{side}_team_id",
            by_right="team_id",
            strategy="backward",
            tolerance=f"{max_age - 1}d",
            check_sortedness=False,
        )
    return out.with_columns((pl.col("home_em") - pl.col("away_em")).alias("torvik")).drop("cut").sort("date", "game_id")


@dataclass(frozen=True)
class Scale:
    """How one set of rating gaps turns into a margin and a win probability."""

    points: tuple[float, ...]
    home: float
    spread: float

    def margin(self, gaps: np.ndarray, at_home: np.ndarray) -> np.ndarray:
        """Home minus away points, adding home advantage only off neutral sites."""
        if gaps.ndim != 2 or gaps.shape[1] != len(self.points) or at_home.shape != (len(gaps),):
            raise ValueError("expected one rating gap per coefficient and one venue flag per game")
        margin: np.ndarray = gaps @ np.array(self.points) + self.home * at_home
        return margin

    def prob(self, gaps: np.ndarray, at_home: np.ndarray) -> np.ndarray:
        probabilities: np.ndarray = norm.cdf(self.margin(gaps, at_home) / self.spread)
        return probabilities


def _arrays(g: pl.DataFrame, columns: tuple[str, ...]) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    at_home = (~g["neutral_site"].to_numpy()).astype(float)
    return g.select(columns).to_numpy(), at_home, g["margin"].to_numpy()


def fit_scale(g: pl.DataFrame, columns: tuple[str, ...]) -> Scale:
    """Least squares for the margin, then the spread that gives the lowest log loss."""
    gaps, at_home, margin = _arrays(g, columns)
    beta = np.linalg.lstsq(np.column_stack([gaps, at_home]), margin, rcond=None)[0]
    expected, y = gaps @ beta[:-1] + beta[-1] * at_home, (margin > 0).astype(float)
    best = minimize_scalar(
        lambda s: log_loss(norm.cdf(expected / s), y).mean(),
        bounds=(5.0, 25.0),
        method="bounded",
        options={"xatol": 1e-6},
    )
    return Scale(tuple(float(b) for b in beta[:-1]), float(beta[-1]), float(best.x))


def _difference(d: np.ndarray, date: np.ndarray) -> dict[str, object]:
    mean, se = by_date(d, date)
    low, high = mean - Z95 * se, mean + Z95 * se
    verdict = "better" if high < 0 else "worse" if low > 0 else "no clear difference"
    return {"games": len(d), "change": round(mean, 5), "range": [round(low, 5), round(high, 5)], "verdict": verdict}


def compare(fit: pl.DataFrame, test: pl.DataFrame, ours: str = "today", other: str = "torvik") -> dict[str, object]:
    """Log loss and margin error of ``ours`` minus ``other`` on ``test``, each scaled on ``fit``; below zero, ours is better."""
    versions: dict[str, tuple[str, ...]] = {ours: (ours,), other: (other,), "mix": (ours, other)}
    fitted = {name: fit_scale(fit, cols) for name, cols in versions.items()}
    loss, error = {}, {}
    for name, cols in versions.items():
        gaps, at_home, margin = _arrays(test, cols)
        loss[name] = log_loss(fitted[name].prob(gaps, at_home), (margin > 0).astype(float))
        error[name] = np.abs(fitted[name].margin(gaps, at_home) - margin)
    date, d = test["date"].to_numpy(), loss[ours] - loss[other]
    season, month = test["season"].to_numpy(), test["date"].dt.month().to_numpy()
    return {
        "scale": {
            n: {"points": [round(p, 4) for p in s.points], "home": round(s.home, 3), "spread": round(s.spread, 3)}
            for n, s in fitted.items()
        },
        "log_loss": {n: round(float(v.mean()), 5) for n, v in loss.items()},
        "margin_error": {n: round(float(v.mean()), 4) for n, v in error.items()},
        "ours_minus_other": _difference(d, date),
        "margin_error_ours_minus_other": _difference(error[ours] - error[other], date),
        "mix_minus_ours": _difference(loss["mix"] - loss[ours], date),
        "by_season": {str(s): _difference(d[season == s], date[season == s]) for s in np.unique(season)},
        "by_part": {p: _difference(d[at], date[at]) for p, m in PARTS.items() if (at := np.isin(month, m)).any()},
    }


def played_before(games: pl.DataFrame, finished: pl.DataFrame) -> pl.DataFrame:
    """``games`` plus ``home_before`` and ``away_before``: how many of ``finished`` each side played before the date.

    ``finished`` holds every finished game, those against teams outside Division I too: T-Rank's records count them.
    """
    sides = pl.concat(finished.select("date", pl.col(f"{s}_team_id").alias("team_id")) for s in ("home", "away"))
    day = sides.group_by("team_id", "date").len().sort("team_id", "date")
    count = day.select(
        "team_id", "date", (pl.col("len").cum_sum().over("team_id") - pl.col("len")).cast(pl.Int64).alias("n")
    )
    for side in ("home", "away"):
        names = {"team_id": f"{side}_team_id", "n": f"{side}_before"}
        games = games.join(count.rename(names), on=[f"{side}_team_id", "date"], how="left", validate="m:1")
    return games


def season_games(season: int, bundles: Path, cache: Path) -> pl.DataFrame:
    """One season's rated games with both gaps and the games each side had finished before the date."""
    from sportsdataverse.mbb.mbb_loaders import load_mbb_team_crosswalk

    rated = rate_season("mbb", season, (), 1.0, cache)
    schedule = load_season("mbb", season, cache).schedule
    ids = schedule.select("game_id", "home_team_id", "away_team_id")
    finished = schedule.filter(pl.col("completed") == True)  # noqa: E712
    games = played_before(rated.join(ids, on="game_id", how="left", validate="1:1"), finished)
    daily = daily_ratings(bundles / f"{season}_team_results_daily.zip", load_mbb_team_crosswalk([season]))
    return before_game(games, daily)


def run(frames: dict[int, pl.DataFrame]) -> dict[str, object]:
    """The comparison, each season's coverage, and the comparison again on the games both ratings knew equally well.

    ``ahead`` counts games where a side's T-Rank record held more games than it had finished before the date, which would mean
    the row knows the game itself or one our schedule lacks; ``behind`` those where it held fewer, and ``old_row`` those read
    from a row more than a day old. ``same_games`` keeps the games with equal counts on both sides and rows of the day before.
    """
    every = pl.concat(frames.values())
    more = [pl.col(f"{s}_counted") > pl.col(f"{s}_before") for s in ("home", "away")]
    fewer = [pl.col(f"{s}_counted") < pl.col(f"{s}_before") for s in ("home", "away")]
    old = [(pl.col("date") - pl.col(f"{s}_rated_on")).dt.total_days() > 1 for s in ("home", "away")]
    both = every.drop_nulls(["today", "torvik"]).with_columns(
        pl.any_horizontal(more).alias("ahead"),
        pl.any_horizontal(fewer).alias("behind"),
        pl.any_horizontal(old).alias("old_row"),
    )
    level = both.filter(~pl.any_horizontal("ahead", "behind", "old_row"))

    def split(g: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
        return g.filter(pl.col("season") == FIT), g.filter(pl.col("season").is_in(TEST))

    count = every.group_by("season").agg(pl.len().alias("games"))
    seen = both.group_by("season").agg(
        pl.len().alias("with_torvik"),
        pl.min_horizontal("home_rated_on", "away_rated_on").min().cast(pl.Utf8).alias("first_row_used"),
        *(pl.col(c).sum() for c in ("ahead", "behind", "old_row")),
    )
    return {
        "fit_season": FIT,
        "coverage": count.join(seen, on="season", how="left").sort("season").to_dicts(),
        "result": compare(*split(both)),
        "same_games": {"games": level.height, **compare(*split(level))},
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--bundles", type=Path, required=True, help="folder with the downloaded season files")
    ap.add_argument("--dir", type=Path, required=True, help="rating_ideas.py's cache")
    ap.add_argument("--out", type=Path, required=True, help="result file, outside this repository")
    args = ap.parse_args()
    if args.out.resolve().is_relative_to(REPO):
        sys.exit("--out must be outside this repository: T-Rank results are not published")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    result = run({s: season_games(s, args.bundles, args.dir) for s in (FIT, *TEST)})
    args.out.write_text(json.dumps(result, indent=1) + "\n")
    print(args.out)


if __name__ == "__main__":
    main()
