"""Most needed player, keys to victory and neutral-court results, men's college basketball (ACC-2026-0724).

The questions, the seasons and the pass marks are in ``PLAN.md``, written before any score was seen; what came out is in
``RESULT.md`` and ``result.json``. Nothing here publishes anything.

Stages, in order (``--dir`` holds the release files, and the as-of ratings once made)::

    uv run python -m tools.models.mbb_team_insights.study asof  --dir D     # blended ratings at six dates a season, slow
    uv run python -m tools.models.mbb_team_insights.study tune  --dir D     # 2015 to 2022 -> frozen.json
    (commit frozen.json)
    uv run python -m tools.models.mbb_team_insights.study check --dir D     # 2023 to 2026 -> result.json, once
    uv run python -m tools.models.mbb_team_insights.study describe --dir D  # the usual gaps the page shows -> described.json

``D`` holds ``root/`` (stats.ncaa.org ``<dataset>_<season>.parquet``, downloaded when missing) and ``espn/``
(``schedule_``, ``team_box_`` and ``ledger_<season>.parquet``: ``espn_mens_college_basketball_schedules``,
``espn_mens_college_basketball_team_boxscores`` and ``mbb_team_adjustment_ledger``).
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable, Iterator
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace
from datetime import date
from multiprocessing import get_context
from pathlib import Path
from typing import Any, TypeAlias

import numpy as np
import numpy.typing as npt
import polars as pl

from sportsdataverse._common.possessions import ft_possession_weight
from tools.models.cbb_blended_rating.data import Season, load_seasons, split
from tools.models.cbb_blended_rating.fit import look_at
from tools.models.cbb_blended_rating.model import Constants, Rating, blend
from tools.models.cbb_blended_rating.run import name_changes

HERE = Path(__file__).resolve().parent
CONSTANTS = HERE.parent / "cbb_blended_rating" / "constants_mens.json"
FROZEN, RESULT = HERE / "frozen.json", HERE / "result.json"
CHOOSE, CHECK, NO_CROWDS = (2015, 2016, 2017, 2018, 2019, 2020, 2022), (2023, 2024, 2025, 2026), 2021
FIRST = 2012
CUTOFFS = ((-1, 12, 15), (0, 1, 1), (0, 1, 15), (0, 2, 1), (0, 2, 15), (0, 3, 1))
ABSENT_SHARE, ABSENT_MINUTES, TEAM_GAMES, BOX_PLAYERS = 0.8, 15.0, 5, 7
FULL = 36.0
FIXED = [x / 2 for x in range(-12, 5)]
DRAWS = 4000
HOME_EDGE = 2.9281
MIN_EACH, KEYS = 5, 5
FACTORS = ("efg_pct", "tov_pct", "orb_pct", "ft_rate")
NUMBERS = (*FACTORS, *(f"opp_{f}" for f in FACTORS))
CROWDS = ("log", "fill")

Floats: TypeAlias = npt.NDArray[np.float64]


def dates(season: int) -> list[date]:
    """The season's six cutoffs."""
    return [date(season + back, month, day) for back, month, day in CUTOFFS]


def least_squares(x: Floats, y: Floats) -> Floats:
    out: Floats = np.linalg.lstsq(x, y, rcond=None)[0]
    return out


def groups_sum(values: Floats, groups: npt.NDArray[Any]) -> Floats:
    _, where = np.unique(groups, return_inverse=True)
    out: Floats = np.bincount(where, weights=values)
    return out


def spread(change: Floats, groups: npt.NDArray[Any]) -> dict[str, float]:
    """Mean of ``change`` and its 95% range, resampling whole ``groups``."""
    total, count = groups_sum(change, groups), groups_sum(np.ones(len(change)), groups)
    pick = np.random.default_rng(724).integers(0, len(total), (DRAWS, len(total)))
    means = total[pick].sum(1) / count[pick].sum(1)
    low, high = np.percentile(means, [2.5, 97.5])
    return {"mean": float(change.mean()), "low": float(low), "high": float(high)}


# ------------------------------------------------------------------------------------------- part 1: most needed player


def _asof_season(folder: Path, season: Season, last_team: pl.DataFrame | None, past: list[Rating]) -> Path:
    """Write ``asof_<season>.parquet``: players and teams as known at each cutoff of one season, one row per player."""
    k = constants()
    parts = []
    for cut in dates(season.season):
        look = look_at(*split(season, cut), k, last_team, past)
        rated = blend(look.seen, look.features, look.team, k.starting, k)
        rows = known_players(look.seen).join(
            rated.players.select("person_id", "team", "rapm_net", "team_net"), on=["person_id", "team"], how="inner"
        )
        parts.append(rows.with_columns(pl.lit(season.season).alias("season"), pl.lit(cut).alias("cutoff")))
    out = folder / f"asof_{season.season}.parquet"
    pl.concat(parts).write_parquet(out)
    return out


def known_players(seen: Season) -> pl.DataFrame:
    """Per player through the cutoff: games, minutes and points a game played, team games, in the last game, on-off."""
    team = seen.box.group_by("team").agg(
        pl.col("contest_id").n_unique().alias("team_games"),
        pl.col("contest_id").sort_by("game_date", "contest_id").last().alias("last_game"),
    )
    sides = [
        seen.stints.select(
            pl.col(ids).alias("person_id"), pl.col(club).alias("team"), (sign * pl.col("pts")).alias("net"), "n_poss"
        )
        for ids, club, sign in (("off_ids", "off_team", 1), ("def_ids", "def_team", -1))
    ]
    floor = pl.concat(sides)
    whole = floor.group_by("team").agg(pl.col("net").sum().alias("net_all"), pl.col("n_poss").sum().alias("n_all"))
    on = (
        floor.explode("person_id", empty_as_null=False)
        .group_by("person_id", "team")
        .agg(pl.col("net").sum().alias("net_on"), pl.col("n_poss").sum().alias("n_on"))
        .join(whole, on="team", how="left")
        .with_columns((pl.col("n_all") - pl.col("n_on")).alias("n_off"))
        .with_columns(
            pl.when((pl.col("n_off") > 0) & (pl.col("n_on") > 0))
            .then(
                200.0 * pl.col("net_on") / pl.col("n_on")
                - 200.0 * (pl.col("net_all") - pl.col("net_on")) / pl.col("n_off")
            )
            .fill_null(0.0)
            .alias("on_off")
        )
        .select("person_id", "team", "on_off")
    )
    return (
        seen.box.join(team, on="team", how="left")
        .group_by("person_id", "team")
        .agg(
            pl.col("contest_id").n_unique().alias("games"),
            pl.col("minutes").sum().alias("minutes"),
            pl.col("points").sum().alias("points"),
            pl.col("team_games").first(),
            (pl.col("contest_id") == pl.col("last_game")).any().alias("in_last"),
        )
        .join(on, on=["person_id", "team"], how="left")
        .with_columns(
            pl.col("on_off").fill_null(0.0),
            (pl.col("minutes") / pl.col("games")).alias("mpg"),
            (pl.col("points") / pl.col("games")).alias("ppg"),
        )
    )


def constants() -> Constants:
    """The blended rating's frozen men's constants."""
    return Constants(**json.loads(CONSTANTS.read_text(encoding="utf-8"))["constants"])


def rated_seasons(root: Path, last: int) -> Iterator[tuple[Season, pl.DataFrame | None, list[Rating], Rating]]:
    """Each season through ``last``, what was known before it (last teams, past ratings) and its final blended rating."""
    k = constants()
    seasons = load_seasons(list(range(FIRST, last + 1)), root, name_changes=name_changes("mens"))
    finals: dict[int, Rating] = {}
    last_team: pl.DataFrame | None = None
    for year in sorted(seasons):
        season = seasons[year]
        past = [finals[y] for y in (year - 1, year - 2) if y in finals]
        whole = look_at(
            season, replace(season, stints=season.stints.clear(), box=season.box.clear()), k, last_team, past
        )
        finals[year] = blend(season, whole.features, whole.team, k.starting, k)
        yield season, last_team, past, finals[year]
        last_team = whole.team


def asof(folder: Path) -> None:
    """Write ``asof_<season>.parquet`` and the box rows needed to see who played, for every season."""
    # spawn: polars' threads do not survive a fork, and the workers would wait for them forever
    with ProcessPoolExecutor(3, mp_context=get_context("spawn")) as pool:
        running = []
        for season, last_team, past, _ in rated_seasons(folder / "root", CHECK[-1]):
            season.box.select("contest_id", "game_date", "team", "person_id", "minutes").write_parquet(
                folder / f"played_{season.season}.parquet"
            )
            if season.season in (*CHOOSE, *CHECK):
                running.append(pool.submit(_asof_season, folder, season, last_team, past))
        for done in running:
            print(done.result().name, flush=True)


def losses(players: pl.DataFrame) -> pl.DataFrame:
    """Each player's loss to his team per 100 possessions (``points``: per game) under every forecast, unscaled."""
    key = ["season", "cutoff", "team"]
    share = pl.col("mpg") / 40.0
    weight, room = pl.col("minutes"), (FULL - pl.col("mpg")).clip(lower_bound=0.0) * (pl.col("mpg") >= 5)
    rating = pl.col("rapm_net")

    def others(w: pl.Expr) -> pl.Expr:
        left = w.sum().over(key) - w
        return pl.when(left > 0).then(((w * rating).sum().over(key) - w * rating) / left)

    return players.with_columns(
        share.alias("minutes_"),
        pl.col("ppg").alias("points_"),
        (share * pl.col("on_off")).alias("on-off_"),
        (share * (rating - others(weight))).alias("team_"),
        # nobody with room left: the teammates by the minutes they play (no team of 2015 to 2026 needed it)
        (share * (rating - pl.coalesce(others(room), others(weight)))).alias("room_"),
        (share * rating).alias("rated_"),
        (
            (pl.col("games") >= ABSENT_SHARE * pl.col("team_games"))
            & pl.col("in_last")
            & (pl.col("mpg") >= ABSENT_MINUTES)
            & (pl.col("team_games") >= TEAM_GAMES)
        ).alias("regular"),
    )


LOSS = ("minutes_", "points_", "on-off_", "team_", "room_", "rated_")


def absence_games(folder: Path, season: int) -> pl.DataFrame:
    """One row per game: home margin, possessions, rating gap, neutral site, and the home-less-away loss by forecast."""
    players = losses(pl.read_parquet(folder / f"asof_{season}.parquet"))
    played = pl.read_parquet(folder / f"played_{season}.parquet")
    ids = (
        pl.read_parquet(folder / "root" / f"player_box_{season}.parquet")
        .select(
            "contest_id",
            "home",
            "away",
            # the loader gives Int32, the ledger strings
            pl.col("home_espn_team_id", "away_espn_team_id", "espn_game_id").cast(pl.Utf8),
        )
        .drop_nulls()
        .unique("contest_id")
        .unique("espn_game_id", keep="none")
    )
    ledger = pl.read_parquet(folder / "espn" / f"ledger_{season}.parquet").select(
        pl.col("game_id").alias("espn_game_id"),
        pl.col("team_id").alias("home_espn_team_id"),
        pl.col("opp_team_id").alias("away_espn_team_id"),
        "neutral_site",
        "poss",
        ((pl.col("off_eff") - pl.col("def_eff")) * pl.col("poss") / 100.0).alias("margin"),
    )
    games = ids.join(ledger, on=["espn_game_id", "home_espn_team_id", "away_espn_team_id"], how="inner").join(
        played.group_by("contest_id").agg(pl.col("game_date").first()), on="contest_id", how="inner"
    )
    cuts = pl.DataFrame({"cutoff": dates(season)}).sort("cutoff")
    games = (
        games.with_columns((pl.col("game_date") - pl.duration(days=1)).alias("eve"))
        .sort("eve")
        .join_asof(cuts, left_on="eve", right_on="cutoff", strategy="backward")
        .drop_nulls("cutoff")
    )
    sides = []
    for side, sign in (("home", 1.0), ("away", -1.0)):
        sides.append(games.select("contest_id", "cutoff", pl.col(side).alias("team"), pl.lit(sign).alias("sign")))
    both = pl.concat(sides)
    boxed = played.group_by("contest_id", "team").agg(pl.len().alias("boxed"))
    regulars = both.join(players.filter("regular"), on=["cutoff", "team"], how="inner").join(
        played.select("contest_id", "team", "person_id", pl.lit(True).alias("there")),
        on=["contest_id", "team", "person_id"],
        how="left",
    )
    out = (
        regulars.filter(pl.col("there").is_null())
        .group_by("contest_id", "team")
        .agg(pl.len().alias("absent"), *[pl.col(c).sum() for c in LOSS])
    )
    teams = players.select("cutoff", "team", "team_net").unique(["cutoff", "team"])
    full = (
        both.join(boxed, on=["contest_id", "team"], how="left")
        .join(teams, on=["cutoff", "team"], how="left")
        .join(out, on=["contest_id", "team"], how="left")
        .with_columns(pl.col("absent", *LOSS).fill_null(0))
        .group_by("contest_id")
        .agg(
            pl.len().alias("sides"),
            pl.col("boxed").fill_null(0).min(),  # a side without a box score is not a side of absences
            pl.col("team_net").is_null().any().alias("unrated"),
            (pl.col("sign") * pl.col("team_net")).sum().alias("gap"),
            pl.col("absent").sum(),
            *[(pl.col("sign") * pl.col(c)).sum().alias(c) for c in LOSS],
        )
        .filter((pl.col("sides") == 2) & (pl.col("boxed") >= BOX_PLAYERS) & ~pl.col("unrated"))
    )
    return (
        games.select("contest_id", "neutral_site", "poss", "margin")
        .join(full, on="contest_id", how="inner")
        .with_columns(pl.lit(season).alias("season"))
        .sort("contest_id")
    )


def loss_column(games: pl.DataFrame, name: str, level: float = 0.0) -> Floats:
    """The home-less-away loss in points for one forecast."""
    each = games["poss"].to_numpy() / 100.0
    if name == "points":
        each = np.ones(games.height)
    if name == "fixed":
        value: Floats = (games["rated_"] - level * games["minutes_"]).to_numpy() * each
        return value
    column: Floats = games[f"{name}_"].to_numpy().astype(float) * each
    return column


def design(games: pl.DataFrame) -> Floats:
    """Rating gap in points for the game's length, and home court."""
    home = 1.0 - games["neutral_site"].cast(pl.Float64).to_numpy()
    return np.column_stack([games["gap"].to_numpy() * games["poss"].to_numpy() / 100.0, home])


def fit_absence(games: pl.DataFrame, name: str, level: float = 0.0) -> Floats:
    """Least squares: rating scale, home court and (but for ``nobody``) the multiplier on the loss."""
    x = design(games)
    if name != "nobody":
        x = np.column_stack([x, -loss_column(games, name, level)])
    return least_squares(x, games["margin"].to_numpy())


def absence_error(games: pl.DataFrame, name: str, beta: Floats, level: float = 0.0) -> Floats:
    guess = design(games) @ beta[:2]
    if name != "nobody":
        guess = guess - beta[2] * loss_column(games, name, level)
    error: Floats = (games["margin"].to_numpy() - guess) ** 2
    return error


def tune_absence(folder: Path) -> dict[str, Any]:
    games = pl.concat([absence_games(folder, s) for s in CHOOSE])
    fits: dict[str, Any] = {}
    for name in ("nobody", "minutes", "points", "on-off", "team", "room"):
        beta = fit_absence(games, name)
        fits[name] = {"beta": beta.tolist(), "level": 0.0, "mse": float(absence_error(games, name, beta).mean())}
    tried = {}
    for level in FIXED:
        beta = fit_absence(games, "fixed", level)
        tried[level] = (float(absence_error(games, "fixed", beta, level).mean()), beta)
    level = min(tried, key=lambda x: tried[x][0])
    fits["fixed"] = {"beta": tried[level][1].tolist(), "level": level, "mse": tried[level][0]}
    chosen = min(("team", "room", "fixed"), key=lambda n: fits[n]["mse"])
    return {
        "games": games.height,
        "games_with_absence": games.filter(pl.col("absent") > 0).height,
        "absences": int(games["absent"].sum()),
        "fits": fits,
        "levels": {str(x): v[0] for x, v in tried.items()},
        "chosen": chosen,
    }


def check_absence(folder: Path, frozen: dict[str, Any]) -> dict[str, Any]:
    games = pl.concat([absence_games(folder, s) for s in CHECK])
    fits, chosen = frozen["fits"], frozen["chosen"]
    error = {n: absence_error(games, n, np.array(f["beta"]), f["level"]) for n, f in fits.items()}
    ids, season = games["contest_id"].to_numpy(), games["season"].to_numpy()
    level, used = fits[chosen]["level"], fits[chosen]["beta"][2]
    x = np.column_stack([design(games), -loss_column(games, chosen, level)])
    y = games["margin"].to_numpy()
    rng, slopes = np.random.default_rng(724), []
    for _ in range(1000):
        pick = rng.integers(0, len(y), len(y))
        slopes.append(least_squares(x[pick], y[pick])[2] / used)
    low, high = np.percentile(slopes, [2.5, 97.5])
    versus = {n: spread(error[chosen] - error[n], ids) for n in fits if n != chosen}
    by_season = {str(s): float((error[chosen] - error["nobody"])[season == s].mean()) for s in CHECK}
    slope = {"mean": float(least_squares(x, y)[2] / used), "low": float(low), "high": float(high)}
    passes = {
        "beats_nobody": versus["nobody"]["high"] < 0,
        "beats_minutes": versus["minutes"]["high"] < 0,
        "seasons": sum(v < 0 for v in by_season.values()) >= 3,
        "slope": slope["low"] <= 1 <= slope["high"] and slope["low"] > 0.5,
    }
    return {
        "games": games.height,
        "games_with_absence": games.filter(pl.col("absent") > 0).height,
        "absences": int(games["absent"].sum()),
        "chosen": chosen,
        "mse": {n: float(v.mean()) for n, v in error.items()},
        "chosen_less": versus,
        "by_season_less_nobody": by_season,
        "slope": slope,
        "passes": passes,
        "pass": all(passes.values()),
    }


# ------------------------------------------------------------------------------------------- part 2: keys to victory


def factor_games(folder: Path, season: int, free_throw: float = 0.44) -> pl.DataFrame:
    """One row per team and game between rated teams: won, and the eight four-factor numbers of the team page."""
    box = pl.read_parquet(folder / "espn" / f"team_box_{season}.parquet").select(
        pl.col("game_id").cast(pl.Utf8),
        pl.col("team_id").cast(pl.Utf8),
        pl.col("opponent_team_id").cast(pl.Utf8).alias("opp"),
        "game_date",
        (pl.col("team_score") - pl.col("opponent_team_score")).alias("margin"),
        pl.col("field_goals_made").alias("fgm"),
        pl.col("three_point_field_goals_made").alias("fg3m"),
        pl.col("field_goals_attempted").alias("fga"),
        pl.col("free_throws_attempted").alias("fta"),
        pl.col("offensive_rebounds").alias("orb"),
        pl.col("defensive_rebounds").alias("drb"),
        pl.col("turnovers").alias("tov"),
    )
    rated = pl.read_parquet(folder / "espn" / f"ledger_{season}.parquet").select("game_id", "team_id")
    other = box.select("game_id", pl.col("team_id").alias("opp"), pl.col("drb").alias("opp_drb"))
    one = (
        box.join(rated, on=["game_id", "team_id"], how="semi")
        .join(other, on=["game_id", "opp"], how="inner")
        .filter((pl.col("fga") > 0) & (pl.col("orb") + pl.col("opp_drb") > 0))
        .with_columns(
            ((pl.col("fgm") + 0.5 * pl.col("fg3m")) / pl.col("fga")).alias("efg_pct"),
            (pl.col("tov") / (pl.col("fga") + free_throw * pl.col("fta") + pl.col("tov"))).alias("tov_pct"),
            (pl.col("orb") / (pl.col("orb") + pl.col("opp_drb"))).alias("orb_pct"),
            (pl.col("fta") / pl.col("fga")).alias("ft_rate"),
        )
    )
    theirs = one.select("game_id", pl.col("team_id").alias("opp"), *[pl.col(f).alias(f"opp_{f}") for f in FACTORS])
    return (
        one.join(theirs, on=["game_id", "opp"], how="inner")
        .filter(pl.col("margin") != 0)
        .select(
            "game_id", "team_id", "game_date", (pl.col("margin") > 0).alias("won"), *NUMBERS,
            pl.lit(season).alias("season"),
        )
        .drop_nulls()
        .sort("team_id", "game_date", "game_id")
    )  # fmt: skip


def gaps(won: npt.NDArray[np.bool_], x: Floats) -> tuple[Floats, Floats, Floats]:
    """Standardized win-less-loss gap of every number (pooled spread), and the two averages."""
    w, lost = x[won], x[~won]
    a, b = w.mean(0), lost.mean(0)
    pooled = np.sqrt((w.var(0, ddof=1) + lost.var(0, ddof=1)) / 2)
    gap: Floats = np.divide(a - b, pooled, out=np.zeros_like(a), where=pooled > 0)
    return gap, a, b


def met(x: Floats, which: npt.NDArray[np.int64], a: Floats, b: Floats) -> Floats:
    """How many of the numbers ``which`` fall on the winning side of halfway."""
    half = (a + b) / 2
    hit = np.where(a >= b, x >= half, x <= half)[:, which]
    out: Floats = hit.sum(1).astype(float)
    return out


def key_teams(folder: Path, seasons: tuple[int, ...]) -> list[dict[str, Any]]:
    """Teams with enough wins and losses on both sides of January 31, and everything measured on each side."""
    out = []
    for season in seasons:
        for (team,), g in factor_games(folder, season).group_by(["team_id"], maintain_order=True):
            early = g["game_date"].to_numpy() <= np.datetime64(date(season, 1, 31))
            won, x = g["won"].to_numpy(), g.select(NUMBERS).to_numpy()
            if any(v < MIN_EACH for side in (early, ~early) for v in ((won & side).sum(), (~won & side).sum())):
                continue
            gap, a, b = gaps(won[early], x[early])
            later, _, _ = gaps(won[~early], x[~early])
            out.append(
                {"season": season, "team": f"{season}:{team}", "gap": gap, "a": a, "b": b, "later_gap": later,
                 "won": won[~early], "x": x[~early]}
            )  # fmt: skip
    return out


def counts(teams: list[dict[str, Any]], common: npt.NDArray[np.int64]) -> dict[str, Any]:
    """Targets met in every later game by the team's own five keys and by everyone's."""
    own = [met(t["x"], np.argsort(-np.abs(t["gap"]), kind="stable")[:KEYS], t["a"], t["b"]) for t in teams]
    every = [met(t["x"], common, t["a"], t["b"]) for t in teams]
    return {
        "own": np.concatenate(own),
        "every": np.concatenate(every),
        "won": np.concatenate([t["won"] for t in teams]),
        "team": np.concatenate([[t["team"]] * len(t["won"]) for t in teams]),
        "season": np.concatenate([[t["season"]] * len(t["won"]) for t in teams]),
    }


def logistic(count: Floats, won: npt.NDArray[np.bool_]) -> Floats:
    """Newton's method for ``P(won) = 1 / (1 + exp(-(a + b * count)))``."""
    x = np.column_stack([np.ones(len(count)), count])
    beta = np.zeros(2)
    for _ in range(30):
        p = 1 / (1 + np.exp(-x @ beta))
        beta = beta + np.linalg.solve((x * (p * (1 - p))[:, None]).T @ x, x.T @ (won - p))
    return beta


def log_loss(count: Floats, won: npt.NDArray[np.bool_], beta: Floats) -> Floats:
    p = 1 / (1 + np.exp(-(beta[0] + beta[1] * count)))
    out: Floats = -np.where(won, np.log(p), np.log(1 - p))
    return out


def repeats(teams: list[dict[str, Any]]) -> dict[str, float]:
    """Correlation across teams of each number's gap before and after January 31, season averages taken out."""
    season = np.array([t["season"] for t in teams])
    first, second = np.array([t["gap"] for t in teams]), np.array([t["later_gap"] for t in teams])
    for s in np.unique(season):
        first[season == s] -= first[season == s].mean(0)
        second[season == s] -= second[season == s].mean(0)
    return {n: float(np.corrcoef(first[:, i], second[:, i])[0, 1]) for i, n in enumerate(NUMBERS)}


def tune_keys(folder: Path) -> dict[str, Any]:
    teams = key_teams(folder, CHOOSE)
    typical = np.mean([t["gap"] for t in teams], axis=0)
    common = np.argsort(-np.abs(typical), kind="stable")[:KEYS]
    c = counts(teams, common)
    return {
        "teams": len(teams),
        "typical_gap": dict(zip(NUMBERS, typical.tolist())),
        "everyone": [NUMBERS[i] for i in common],
        "own_beta": logistic(c["own"], c["won"]).tolist(),
        "every_beta": logistic(c["every"], c["won"]).tolist(),
        "repeat": repeats(teams),
    }


def check_keys(folder: Path, frozen: dict[str, Any]) -> dict[str, Any]:
    teams = key_teams(folder, CHECK)
    c = counts(teams, np.array([NUMBERS.index(n) for n in frozen["everyone"]]))
    own = log_loss(c["own"], c["won"], np.array(frozen["own_beta"]))
    every = log_loss(c["every"], c["won"], np.array(frozen["every_beta"]))
    less = spread(own - every, c["team"])
    shared = [len({NUMBERS[i] for i in np.argsort(-np.abs(t["gap"]))[:KEYS]} & set(frozen["everyone"])) for t in teams]
    return {
        "teams": len(teams),
        "later_games": len(own),
        "log_loss": {"own": float(own.mean()), "every": float(every.mean())},
        "own_less_every": less,
        "by_season": {str(s): float((own - every)[c["season"] == s].mean()) for s in CHECK},
        "repeat": repeats(teams),
        "own_keys_also_everyones": float(np.mean(shared)),
        "pass": less["high"] < 0,
    }


# ------------------------------------------------------------------------------------------- part 3: neutral court


def court_games(folder: Path, season: int) -> pl.DataFrame:
    """One row per game from the home side: margin per 100 possessions, site and crowd."""
    crowd = pl.read_parquet(folder / "espn" / f"schedule_{season}.parquet").select(
        pl.col("game_id").cast(pl.Utf8), pl.col("attendance").cast(pl.Float64)
    )
    return (
        pl.read_parquet(folder / "espn" / f"ledger_{season}.parquet")
        .filter("is_home")
        .join(crowd.unique("game_id"), on="game_id", how="left")
        .select(
            pl.lit(season).alias("season"),
            "game_id",
            "team_id",
            "opp_team_id",
            (pl.col("off_eff") - pl.col("def_eff")).alias("margin"),
            (~pl.col("neutral_site")).cast(pl.Float64).alias("home"),
            pl.when(pl.col("attendance") > 0).then("attendance").alias("attendance"),
        )
        .with_columns(pl.col("attendance").filter(pl.col("home") == 1).max().over("team_id").alias("largest"))
        .with_columns(
            (pl.col("attendance") / 1000).log().alias("log"), (pl.col("attendance") / pl.col("largest")).alias("fill")
        )
        .sort("game_id")
    )


def schedule_matrix(games: pl.DataFrame) -> Floats:
    """+1 for the home team and -1 for its guest, one column per team."""
    teams = {t: i for i, t in enumerate(sorted({*games["team_id"], *games["opp_team_id"]}))}
    x = np.zeros((games.height, len(teams)))
    rows = np.arange(games.height)
    x[rows, [teams[t] for t in games["team_id"]]] = 1.0
    x[rows, [teams[t] for t in games["opp_team_id"]]] = -1.0
    return x


def crowd_term(games: pl.DataFrame, name: str, center: float) -> Floats:
    """The crowd of a home game against the average one; 0 where nobody counted it or the site is neutral."""
    out: Floats = ((pl.col(name) - center) * pl.col("home")).fill_null(0.0).pipe(games.select).to_series().to_numpy()
    return out


def edges(seasons: list[pl.DataFrame], crowd: str | None = None) -> dict[str, Any]:
    """The home edge, and the crowd term if asked for, solved together with every team's strength in every season."""
    center = 0.0
    if crowd is not None:
        center = float(pl.concat([g.filter(pl.col("home") == 1)[crowd].drop_nulls() for g in seasons]).mean())
    xs, ys = [], []
    for g in seasons:
        teams = schedule_matrix(g)
        terms = np.column_stack([g["home"].to_numpy(), *([] if crowd is None else [crowd_term(g, crowd, center)])])
        both = np.column_stack([terms, g["margin"].to_numpy()])
        left = both - teams @ least_squares(teams, both)
        xs.append(left[:, :-1])
        ys.append(left[:, -1])
    x, y = np.vstack(xs), np.concatenate(ys)
    beta = least_squares(x, y)
    bread = np.linalg.inv(x.T @ x)
    error = y - x @ beta
    se = np.sqrt(np.diag(bread @ ((x * (error**2)[:, None]).T @ x) @ bread))
    out = {"home": float(beta[0]), "se": float(se[0]), "low": float(beta[0] - 1.96 * se[0]),
           "high": float(beta[0] + 1.96 * se[0]), "games": len(y)}  # fmt: skip
    if crowd is not None:
        out.update({"center": center, "crowd": float(beta[1]), "crowd_se": float(se[1])})
    return out


def left_out_error(games: pl.DataFrame, edge: Floats) -> Floats:
    """Squared error of each game once ``edge`` is taken out, predicted by team strengths solved without that game."""
    teams = schedule_matrix(games)
    y = games["margin"].to_numpy() - edge
    hat = teams @ np.linalg.pinv(teams.T @ teams)
    left = y - hat @ (teams.T @ y)
    out: Floats = (left / np.maximum(1 - (hat * teams).sum(1), 1e-9)) ** 2
    return out


def tune_court(folder: Path) -> dict[str, Any]:
    games = [court_games(folder, s) for s in CHOOSE]
    fitted = edges(games)
    keep = fitted["low"] <= HOME_EDGE <= fitted["high"]
    return {
        "fitted": fitted,
        "by_season": {str(s): edges([g]) for s, g in zip(CHOOSE, games)},
        "edge": HOME_EDGE if keep else fitted["home"],
        "crowd_games": sum(g.filter((pl.col("home") == 1) & pl.col("attendance").is_not_null()).height for g in games),
        "crowd": {n: edges(games, n) for n in CROWDS},
    }


def check_court(folder: Path, frozen: dict[str, Any]) -> dict[str, Any]:
    seasons = [court_games(folder, s) for s in CHECK]
    edge, fitted = frozen["edge"], edges(seasons)
    errors: dict[str, list[Floats]] = {"none": [], "ledger": [], "constant": [], **{n: [] for n in CROWDS}}
    ids, years = [], []
    for g in seasons:
        home = g["home"].to_numpy()
        versions = {"none": 0.0 * home, "ledger": HOME_EDGE * home, "constant": edge * home}
        for n in CROWDS:
            f = frozen["crowd"][n]
            versions[n] = f["home"] * home + f["crowd"] * crowd_term(g, n, f["center"])
        scored = ((pl.col("home") == 1) & pl.col("attendance").is_not_null()).pipe(g.select).to_series().to_numpy()
        for n, e in versions.items():
            errors[n].append(left_out_error(g, e)[scored])
        ids.append(g["game_id"].to_numpy()[scored])
        years.append(g["season"].to_numpy()[scored])
    error = {n: np.concatenate(v) for n, v in errors.items()}
    game, season = np.concatenate(ids), np.concatenate(years)
    crowds = {}
    for n in CROWDS:
        change = error[n] - error["constant"]
        by = {str(s): float(change[season == s].mean()) for s in CHECK}
        range_ = spread(change, game)
        crowds[n] = {
            "less_constant": range_,
            "by_season": by,
            "refit": edges(seasons, n),
            "pass": range_["high"] < 0 and sum(v < 0 for v in by.values()) >= 3,
        }
    pairs = rematches(pl.concat(seasons))
    first, second = pairs["first"].to_numpy(), pairs["second"].to_numpy()
    raw, flat = (first - second) ** 2, (first - second - 2 * edge) ** 2
    less = spread(flat - raw, pairs["pair"].to_numpy())
    off = abs(fitted["home"] - edge)
    passes = {
        "edge": off < 0.5 and off <= abs(fitted["home"] - HOME_EDGE),
        "rematch": less["high"] < 0,
    }
    return {
        "edge": edge,
        "fitted": fitted,
        "by_season": {str(s): edges([g]) for s, g in zip(CHECK, seasons)},
        "no_crowds": edges([court_games(folder, NO_CROWDS)]),
        "scored_games": len(game),
        "left_out_mse": {n: float(v.mean()) for n, v in error.items()},
        "constant_less_ledger": spread(error["constant"] - error["ledger"], game),
        "crowd": crowds,
        "rematch": {
            "pairs": pairs.height,
            "half_difference": float((first - second).mean() / 2),
            "raw": float(raw.mean()),
            "neutral": float(flat.mean()),
            "less": less,
        },
        "passes": passes,
        "pass": all(passes.values()),
    }


def rematches(games: pl.DataFrame) -> pl.DataFrame:
    """Pairs of teams that met exactly once at each gym: one team's margin at home and away, in its own terms."""
    home = games.filter(pl.col("home") == 1).unique(["season", "team_id", "opp_team_id"], keep="none")
    back = home.select(
        "season",
        pl.col("team_id").alias("opp_team_id"),
        pl.col("opp_team_id").alias("team_id"),
        (-pl.col("margin")).alias("second"),
    )
    return (
        home.filter(pl.col("team_id") < pl.col("opp_team_id"))
        .join(back, on=["season", "team_id", "opp_team_id"], how="inner")
        .select(
            pl.concat_str("season", "team_id", "opp_team_id", separator=":").alias("pair"),
            pl.col("margin").alias("first"),
            "second",
        )
        .sort("pair")
    )


# ------------------------------------------------------------------------------------------- stages


def save(path: Path, value: dict[str, Any]) -> None:
    def short(v: Any) -> Any:
        if isinstance(v, dict):
            return {k: short(x) for k, x in v.items()}
        if isinstance(v, list):
            return [short(x) for x in v]
        return round(v, 6) if isinstance(v, float) else v

    half = path.with_suffix(".tmp")
    half.write_text(json.dumps(short(value), indent=1) + "\n", encoding="utf-8")
    half.replace(path)


def tune(folder: Path) -> None:
    if RESULT.exists():
        raise SystemExit("result.json exists: these are the settings it was scored with")
    parts: dict[str, Callable[[Path], dict[str, Any]]] = {
        "player": tune_absence, "keys": tune_keys, "court": tune_court,
    }  # fmt: skip
    save(FROZEN, {name: part(folder) for name, part in parts.items()})


def check(folder: Path) -> None:
    if RESULT.exists():
        raise SystemExit("result.json exists: 2023 to 2026 are scored once")
    frozen = json.loads(FROZEN.read_text(encoding="utf-8"))
    parts: dict[str, Callable[[Path, dict[str, Any]], dict[str, Any]]] = {
        "player": check_absence, "keys": check_keys, "court": check_court,
    }  # fmt: skip
    save(RESULT, {name: part(folder, frozen[name]) for name, part in parts.items()})


def usual_gaps(folder: Path) -> dict[str, Any]:
    """What a team averages in its wins less its losses, over every team with enough of both in a whole season."""
    by_season = {}
    for season in (*CHOOSE, *CHECK):
        own = []
        # the page's turnover rate counts a college free throw as 0.475 of a possession; the scored study used 0.44
        games = factor_games(folder, season, ft_possession_weight("mbb"))
        for _, g in games.group_by(["team_id"], maintain_order=True):
            won = g["won"].to_numpy()
            if min(won.sum(), (~won).sum()) >= MIN_EACH:
                _, a, b = gaps(won, g.select(NUMBERS).to_numpy())
                own.append(a - b)
        by_season[season] = (len(own), np.mean(own, axis=0))
    teams = sum(n for n, _ in by_season.values())
    mean = sum(n * v for n, v in by_season.values()) / teams
    each = np.array([v for _, v in by_season.values()])
    return {
        "team_seasons": teams,
        "gap": dict(zip(NUMBERS, mean.tolist())),
        "lowest_season": dict(zip(NUMBERS, each.min(0).tolist())),
        "highest_season": dict(zip(NUMBERS, each.max(0).tolist())),
    }


def describe(folder: Path) -> None:
    """Numbers the page shows that decide nothing: the usual gaps."""
    save(HERE / "described.json", {"usual_gaps": usual_gaps(folder)})


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("stage", choices=("asof", "tune", "check", "describe"))
    parser.add_argument("--dir", type=Path, required=True)
    args = parser.parse_args()
    {"asof": asof, "tune": tune, "check": check, "describe": describe}[args.stage](args.dir)


if __name__ == "__main__":
    main()
