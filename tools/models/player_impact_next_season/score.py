"""Do last season's player ratings say anything about this season's games?

Run (any IP: release assets only)::

    uv run python tools/models/player_impact_next_season/score.py --league nba
    uv run python tools/models/player_impact_next_season/score.py --league wnba

The rule below was written before any score was seen.

Protocol. Each rating in ``{nba,wnba}_player_impact`` is frozen at the end of season T and used on every regular-season
game of season T + 1. A team's strength is the sum of its players' ratings, each weighted by the share of the
game he or she played (minutes over the team's minutes, times five). The predicted home margin is the strength gap
times season T's possessions per team and game over 100, plus season T's average home margin. The minutes are the ones really
played in the game, so this is a test of the ratings and not a forecast: nobody knows the minutes beforehand.

Nothing is fitted on the scored season. A player without a rating in T gets the newcomers' value: the
possession-weighted mean rating in T of the players who had no row in T - 1. The spread that turns a margin into a
win chance is the root mean squared error of the same rating's earlier scored seasons, so the first season has no win chances.

Ratings. ``rapm``, ``adj_rapm``, ``spm``, ``bpm`` and ``boban_projected_rating`` on every scored season.
``box_prior`` and ``reml_rapm`` only where T is 2006 or later: before that their box model was trained on later
seasons too. What else has seen later seasons, and cannot be undone here: the ridge penalties of ``rapm``,
``adj_rapm`` and ``spm`` (one number each per league, picked over all seasons), and the ``bpm`` weights
(Basketball-Reference's own). ``boban_projected_rating`` is not on that list: the
producers refit its aging curve and noise on the seasons up to T only.

Rivals. ``home_only`` is season T's home margin alone. ``team_margin`` is the gap of the two teams' average margins in
T. ``team_margin_minutes`` gives every player a fifth of his or her T team's margin per 100 possessions (weighted by
minutes over several teams) and the same minutes as the ratings: it knows who moved and who played, and nothing about
who on a team was good. That is the rival the rule reads.

Seasons. Scored: 1999 to 2013, by ending year. 2014 to 2026 were left out of that run, because another rating test had
used them. They were scored later, on the maintainer's yes (below). Both windows are now used up for this question.
Amended after the NBA run and before any WNBA score: the WNBA starts at 2000, because
``boban_projected_rating`` is empty in its 1997 and 1998 files and every rating is read on the same games. The first
WNBA run was thrown away: its margins missed by 76 points a game, because the WNBA logs also hold a team-total row for
one side of a game and it was read as a player. With those rows left out (a separate check, not in the result files), 3,369 of the 3,372 games the schedule holds
have the schedule's margin (NBA: 18,687 of 18,688). The rule did not change.

2014 to 2026 (``--spent-seasons``). The maintainer said yes on 2026-12-26, after the 1999 to 2013 results were in. Written
before any score on these seasons: they are read once, as their own window, with the same seven ratings, the same
rival and the same pass mark (at least 9 of 13 seasons), and nothing is pooled with 1999 to 2013. Another rating test has
already used these seasons, so a pass here backs up the first window and doesn't stand alone. One amendment, made when
the inputs were checked and before any rating met a result: ten NBA games on neutral courts in 2025 and 2026 (Cup
semifinals and games abroad) are logged as away games for both teams. They stay in, with no home margin in any
prediction. 1999 to 2013 has no such game. Games are now also sorted before the win chances are grouped: the split of
the Brier score for ``team_margin`` and ``home_only``, which have many equal chances, used to depend on row order. In the 1999
to 2013 files only those two rows' reliability and resolution moved (by 0.0004 at most); every other number is the same.

Pass mark, for each league and rating on its own. Both:

1. squared error below ``team_margin_minutes`` on the same games, with an interval below 0 over whole-season
   resamples (10,000 draws), at 95% shared over the ratings scored (seven, so 99.29% each);
2. a lower squared error in at least two thirds of the scored seasons.

Said beside it, not part of the pass: the slope of the real margin on the predicted one (1 is right, under 1 means
ratings spread too wide), the correlation, the log loss and the Brier score with its parts. Seven seasons are few for
the two 2007 to 2013 ratings, so their intervals run narrow.

Whatever comes out, no rating changes here, and no rating is tuned on these seasons to pass a second time.

Result, 1999 to 2013, 2026-12-26 (``result_nba.json``, ``result_wnba.json``). The same five ratings pass in both leagues: ``rapm``,
``adj_rapm``, ``boban_projected_rating``, ``box_prior`` and ``reml_rapm``. ``spm`` and ``bpm`` fail in both. Root mean
squared error in points over every scored season, then log loss over every one but the first (16,774 and 2,926 games):

====================  ================  ================
column                NBA, 17,499       WNBA, 3,182
====================  ================  ================
``adj_rapm``          12.02, 0.614      11.73, 0.636
``boban``             12.14, 0.624      11.84, 0.643
``rapm``              12.14, 0.621      11.85, 0.643
``team_margin_...``   12.30, 0.634      12.24, 0.666
``spm``               12.50, 0.651      12.06, 0.657
``bpm``               12.50, 0.631      11.91, 0.641
``home_only``         12.84, 0.672      12.30, 0.671
====================  ================  ================

In the NBA ``spm`` and ``bpm`` have a higher squared error than the rival. In the WNBA theirs is lower, but the intervals
cross 0 and each is better in 9 of 14 seasons, one short. Both go with the real margin better than the rival does in
both leagues (NBA r 0.308 and 0.340 against 0.292), and both have the wrong spread: ``spm`` far too narrow (slope 3.0
NBA, 2.6 WNBA) and ``bpm`` far too wide (0.58, 0.61). Nothing pulls ``bpm`` in for players with few minutes: it
reaches -93 in 1999. Three of the NBA passes are narrow:
the intervals of ``rapm``, ``boban_projected_rating`` and ``reml_rapm`` end at -0.44, -0.38 and -0.10 squared points, and
the first two cross 0 when only 2007 to 2013 are read. Among the ratings that pass, ``reml_rapm``
has the lowest log loss on the 2007 to 2013 games in both leagues (0.603 and 0.634); gaps between passing ratings were
not tested. The rival knows season T alone, while ``adj_rapm``, ``boban_projected_rating``, ``box_prior`` and
``reml_rapm`` carry earlier seasons too, so part of their lead may be the extra seasons.

Result, 2014 to 2026, 2026-12-26 (``result_nba_2014_2026.json``, ``result_wnba_2014_2026.json``). ``rapm``, ``adj_rapm``,
``box_prior`` and ``reml_rapm`` pass in both leagues, as they did on the first window. ``spm`` fails in both again. Two
ratings split: ``bpm`` passes in the NBA and fails in the WNBA, and ``boban_projected_rating`` passes in the NBA and fails in
the WNBA. Here all seven ratings are read on every season. Errors over every season, log loss over every one but the first
(14,439 and 2,655 games), then the 99.29% interval of the squared error against the rival
and the seasons better:

====================  ============  =====================  ============  =====================
column                NBA, 15,669   against the rival      WNBA, 2,859   against the rival
====================  ============  =====================  ============  =====================
``reml_rapm``         13.42, 0.618  -19.20 to -8.17, 13    12.81, 0.624  -16.01 to -8.48, 13
``box_prior``         13.44, 0.623  -18.87 to -7.66, 13    12.91, 0.633  -17.54 to -0.94, 10
``adj_rapm``          13.48, 0.623  -15.54 to -7.95, 13    12.87, 0.630  -14.76 to -6.38, 13
``rapm``              13.62, 0.630  -12.10 to -4.41, 13    13.05, 0.643  -10.11 to -1.05, 9
``boban``             13.64, 0.633  -11.42 to -4.14, 13    13.08, 0.646  -9.67 to +0.47, 9
``bpm``               13.69, 0.627  -12.29 to -0.82, 9     12.99, 0.623  -14.30 to +2.05, 9
``team_margin_...``   13.91, 0.648                         13.26, 0.657
``spm``               14.11, 0.663  +1.65 to +9.74, 2      13.34, 0.663  -8.11 to +11.52, 6
``home_only``         14.51, 0.685                         13.79, 0.689
====================  ============  =====================  ============  =====================

The passing ratings lead by more than on the first window in the NBA and by less in the WNBA. The NBA pass of ``bpm``
has nothing to spare (9 of 13 seasons is the least that counts), and it doesn't cancel the first window's fail: its
spread is still too wide (slope 0.66 NBA, 0.68 WNBA), and that of ``spm`` still far too narrow (3.1 and 2.1). The WNBA
pass of ``rapm`` is also on the least number of seasons. Over the two windows only ``rapm``, ``adj_rapm``,
``box_prior`` and ``reml_rapm`` pass everywhere, and only ``adj_rapm`` and ``reml_rapm`` beat the rival in every
season of both leagues here. The rows are in order of NBA error, but gaps between ratings were not tested. The 2020
games played at one site keep the home side and the home margin the logs give them.

Traps. An ``nba_stats_player_game_logs`` file is named by the season's STARTING year and its ``season`` column holds
the ending one; ``nba_player_impact`` uses the ending year for both. The WNBA uses the calendar year throughout.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
from scipy.stats import norm

REPO = Path(__file__).resolve().parents[3]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from tools.models.nba_prediction.train_in_game_wp import calibration_line  # noqa: E402

HERE = Path(__file__).resolve().parent
FIRST_TARGET = {"nba": 1999, "wnba": 2000}
LAST_TARGET = 2013
SPENT = (2014, 2026)
RATINGS = ("rapm", "adj_rapm", "spm", "bpm", "boban_projected_rating")
#: only where the frozen season is at least this one (their box model is walk-forward from here)
LATE_RATINGS = {"box_prior": 2006, "reml_rapm": 2006}
RIVAL = "team_margin_minutes"
DRAWS = 10_000
SHARE_OF_SEASONS = 2 / 3


def load_ratings(lg: str, seasons: list[int]) -> pl.DataFrame:
    """The published regular-season ratings of ``seasons`` (ending years)."""
    from sportsdataverse.nba import load_nba_player_impact
    from sportsdataverse.wnba import load_wnba_player_impact

    load = load_nba_player_impact if lg == "nba" else load_wnba_player_impact
    cols = ["player_id", "season", "off_poss", "def_poss", *RATINGS, *LATE_RATINGS]
    return load(seasons).filter(pl.col("season_type") == "Regular Season").select(cols)


def load_games(lg: str, seasons: list[int]) -> pl.DataFrame:
    """One row per player and regular-season game: minutes, points, team, home flag; ``season`` is the ending year."""
    from sportsdataverse.nba import load_nba_stats_player_game_logs
    from sportsdataverse.wnba import load_wnba_stats_player_game_logs

    if lg == "nba":  # files are named by the starting year
        raw = load_nba_stats_player_game_logs([s - 1 for s in seasons])
    else:
        raw = load_wnba_stats_player_game_logs(seasons)
    df = (
        raw.filter(pl.col("player_id").is_not_null())  # the WNBA files also hold team totals, without a player
        .filter(pl.col("season_type").str.to_lowercase().str.replace_all("[ _]", "-") == "regular-season")
        .select(
            pl.col("season").cast(pl.Int64),
            pl.col("game_id").cast(pl.Utf8),
            pl.col("team_id").cast(pl.Int64),
            pl.col("player_id").cast(pl.Int64),
            pl.col("matchup").str.contains(" vs. ", literal=True).alias("home"),
            pl.col("min").cast(pl.Float64).fill_null(0.0),
            pl.col("pts").cast(pl.Float64).fill_null(0.0),
        )
        .unique(["game_id", "player_id"], keep="first", maintain_order=True)
    )
    if set(df["season"].unique().to_list()) != set(seasons):
        raise ValueError(f"asked for {seasons}, the logs hold {sorted(df['season'].unique().to_list())}")
    return df


def team_games(logs: pl.DataFrame) -> pl.DataFrame:
    """One row per game with a home and an away side: both team ids, both scores' gap (``margin``), ``neutral``.

    A game logged as away for both teams was on a neutral court: ``neutral`` is true and the lower team id is
    called home, which only sets the sign of the margin.
    """
    t = logs.group_by("season", "game_id", "team_id").agg(pl.col("home").first(), pl.col("pts").sum())
    t = t.with_columns((~pl.col("home").any().over("game_id")).alias("neutral")).with_columns(
        pl.when(pl.col("neutral"))
        .then(pl.col("team_id") == pl.col("team_id").min().over("game_id"))
        .otherwise(pl.col("home"))
        .alias("home")
    )
    h, a = t.filter(pl.col("home") == True), t.filter(pl.col("home") == False)
    g = h.join(a, on=["season", "game_id"], suffix="_away", validate="1:1")
    return g.select(
        "season",
        "game_id",
        pl.col("team_id").alias("home_id"),
        pl.col("team_id_away").alias("away_id"),
        (pl.col("pts") - pl.col("pts_away")).alias("margin"),
        "neutral",
    ).sort("season", "game_id")


def player_values(ratings: pl.DataFrame, before: pl.DataFrame, columns: list[str]) -> tuple[pl.DataFrame, dict]:
    """Frozen values per player and the newcomers' value per column.

    Args:
        ratings: Season T: ``player_id``, ``off_poss``, ``def_poss`` and ``columns``.
        before: Season T - 1, for its ``player_id`` (who is not a newcomer in T).
        columns: The value columns.

    Returns:
        ``(player_id + columns, {column: newcomers' value})``, the missing values filled with the latter.
    """
    new = ratings.join(before, on="player_id", how="anti").with_columns(
        (pl.col("off_poss") + pl.col("def_poss")).cast(pl.Float64).alias("_w")
    )
    fill = {}
    for c in columns:
        known = new.filter(pl.col(c).is_not_null() & pl.col(c).is_finite())
        if known.height == 0 or known["_w"].sum() <= 0:
            raise ValueError(f"no newcomer has a {c}: the missing players have no value")
        fill[c] = float((known[c] * known["_w"]).sum() / known["_w"].sum())
    out = ratings.select("player_id", *(pl.col(c).fill_nan(None).fill_null(fill[c]) for c in columns))
    return out, fill


def rival_values(logs: pl.DataFrame, games: pl.DataFrame, pace: float) -> pl.DataFrame:
    """``team_margin_minutes`` per player of season T: a fifth of the team's margin per 100, weighted by minutes."""
    sides = team_margins(games).with_columns(pl.col("avg_margin") / pace * 100 / 5)
    m = logs.group_by("player_id", "team_id").agg(pl.col("min").sum()).join(sides, on="team_id")
    return (
        m.filter(pl.col("min") > 0)
        .group_by("player_id")
        .agg(((pl.col("avg_margin") * pl.col("min")).sum() / pl.col("min").sum()).alias(RIVAL))
    )


def team_margins(games: pl.DataFrame) -> pl.DataFrame:
    """Average margin per team over a season's games."""
    return (
        pl.concat(
            [
                games.select(pl.col("home_id").alias("team_id"), "margin"),
                games.select(pl.col("away_id").alias("team_id"), -pl.col("margin")),
            ]
        )
        .group_by("team_id")
        .agg(pl.col("margin").mean().alias("avg_margin"))
    )


def strengths(logs: pl.DataFrame, values: pl.DataFrame, fill: dict[str, float]) -> pl.DataFrame:
    """Per game and team, the minutes-weighted sum of its players' values (five on the floor)."""
    j = logs.join(values, on="player_id", how="left").with_columns(pl.col(c).fill_null(v) for c, v in fill.items())
    return j.group_by("game_id", "team_id").agg(
        ((pl.col(c) * pl.col("min")).sum() / pl.col("min").sum() * 5).alias(c) for c in fill
    )


def predict_season(
    target: int, ratings: pl.DataFrame, logs: pl.DataFrame, games: pl.DataFrame
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Predicted home margins of season ``target`` from values frozen a season earlier, one column per rating or rival."""
    t = target - 1
    r, r0 = (ratings.filter(pl.col("season") == s) for s in (t, t - 1))
    lt, gt, l1, g1 = (
        d.filter(pl.col("season") == s) for d, s in ((logs, t), (games, t), (logs, target), (games, target))
    )
    cols = [*RATINGS, *(c for c, first in LATE_RATINGS.items() if t >= first)]
    pace = float(r["off_poss"].sum()) / 5 / (2 * gt.height)
    r = r.join(rival_values(lt, gt, pace), on="player_id", how="left")
    values, fill = player_values(r, r0, [*cols, RIVAL])
    s = strengths(l1, values, fill)
    hfa = float(gt.filter(pl.col("neutral") == False)["margin"].mean())  # type: ignore[arg-type]
    at_home = pl.when(pl.col("neutral")).then(0.0).otherwise(hfa)
    g = g1.join(s, left_on=["game_id", "home_id"], right_on=["game_id", "team_id"], validate="1:1").join(
        s, left_on=["game_id", "away_id"], right_on=["game_id", "team_id"], suffix="_away", validate="1:1"
    )
    tm = team_margins(gt)
    new_team = float(tm["avg_margin"].min())  # type: ignore[arg-type]  # an expansion team: last season's worst
    g = g.join(tm, left_on="home_id", right_on="team_id", how="left").join(
        tm, left_on="away_id", right_on="team_id", how="left", suffix="_a"
    )
    own = pl.col("avg_margin").fill_null(new_team) - pl.col("avg_margin_a").fill_null(new_team)
    out = g.select(
        "season",
        "game_id",
        "margin",
        *(((pl.col(c) - pl.col(f"{c}_away")) * pace / 100 + at_home).alias(c) for c in fill),
        (own + at_home).alias("team_margin"),
        at_home.alias("home_only"),
    ).sort("game_id")  # a join may return any order, and tied chances are split into groups in row order
    if out.height != g1.height or out.drop("season", "game_id").null_count().sum_horizontal().item() > 0:
        raise ValueError(f"{target}: {out.height} of {g1.height} games predicted, or a missing prediction")
    rated = l1.join(r.select("player_id", pl.lit(True).alias("_r")), on="player_id", how="left")
    share = rated.select((pl.col("min") * pl.col("_r").fill_null(False)).sum() / pl.col("min").sum()).item()
    info = {"games": g1.height, "pace": round(pace, 2), "home_margin": round(hfa, 3)}
    return out, info | {"share_of_minutes_rated": round(float(share), 4), "newcomer_value": _rounded(fill)}


def _rounded(d: dict[str, float], n: int = 4) -> dict[str, float]:
    return {k: round(float(v), n) for k, v in d.items()}


def brier_parts(y: np.ndarray, p: np.ndarray, bins: int = 10) -> dict[str, float]:
    """Murphy's split of the Brier score over ``bins`` equal-count groups: reliability, resolution, uncertainty."""
    groups = np.array_split(np.argsort(p, kind="stable"), bins)
    base = y.mean()
    rel = sum(len(i) * (p[i].mean() - y[i].mean()) ** 2 for i in groups) / len(y)
    res = sum(len(i) * (y[i].mean() - base) ** 2 for i in groups) / len(y)
    return {"reliability": float(rel), "resolution": float(res), "uncertainty": float(base * (1 - base))}


def metrics(df: pl.DataFrame, column: str) -> dict[str, float]:
    """Margin and win-chance scores of one prediction column over ``df`` (``season``, ``margin``, the column)."""
    y, p = df["margin"].to_numpy(), df[column].to_numpy()
    flat = float(np.std(p)) < 1e-9 or column == "home_only"
    out = {"games": float(len(y)), "rmse": float(np.sqrt(np.mean((y - p) ** 2)))}
    if not flat:
        out |= {"r": float(np.corrcoef(p, y)[0, 1]), "margin_slope": float(np.polyfit(p, y, 1)[0])}
    ps, ys = [], []
    for s in sorted(df["season"].unique().to_list())[1:]:  # the spread of the earlier seasons' misses
        past = df.filter(pl.col("season") < s)
        sd = float(np.sqrt(np.mean((past["margin"] - past[column]).to_numpy() ** 2)))
        now = df.filter(pl.col("season") == s)
        ps.append(norm.cdf(now[column].to_numpy() / sd))
        ys.append((now["margin"].to_numpy() > 0).astype(float))
    w, c = np.concatenate(ys), np.clip(np.concatenate(ps), 1e-9, 1 - 1e-9)
    out |= {
        "log_loss": float(-np.mean(w * np.log(c) + (1 - w) * np.log(1 - c))),
        "brier": float(np.mean((c - w) ** 2)),
        **brier_parts(w, c),
    }
    if not flat:
        out["win_chance_slope"] = float(calibration_line(w, c)[1])
    return out


def paired(df: pl.DataFrame, a: str, b: str, level: float, seed: int = 0) -> dict[str, Any]:
    """Squared error of ``a`` less that of ``b``, with an interval over whole-season resamples."""
    s = (
        df.group_by("season")
        .agg(((pl.col("margin") - pl.col(a)) ** 2 - (pl.col("margin") - pl.col(b)) ** 2).sum().alias("d"), pl.len())
        .sort("season")
    )
    d, n = s["d"].to_numpy(), s["len"].to_numpy().astype(float)
    w = np.random.default_rng(seed).multinomial(len(d), np.full(len(d), 1 / len(d)), size=DRAWS)
    lo, hi = np.percentile((w @ d) / (w @ n), [50 * (1 - level), 100 - 50 * (1 - level)])
    return {
        "delta_mse": float(d.sum() / n.sum()),
        "interval": [float(lo), float(hi)],
        "level": round(level, 4),
        "seasons_better": int((d < 0).sum()),
        "seasons": len(d),
    }


def passes(m: dict[str, Any]) -> bool:
    """The pass mark on one :func:`paired` result."""
    return m["interval"][1] < 0 and m["seasons_better"] >= SHARE_OF_SEASONS * m["seasons"]


def score(lg: str, targets: list[int]) -> dict[str, Any]:
    """Predict every target season and apply the pass mark (module docstring)."""
    need = [targets[0] - 1, *targets]
    ratings = load_ratings(lg, [targets[0] - 2, targets[0] - 1, *targets[:-1]])
    logs = load_games(lg, need)
    games = team_games(logs)
    frames, by_season = [], {}
    for s in targets:
        f, by_season[str(s)] = predict_season(s, ratings, logs, games)
        frames.append(f)
    every = pl.concat(frames, how="diagonal")
    level = 1 - 0.05 / (len(RATINGS) + len(LATE_RATINGS))
    late = every.filter(pl.col("season") > max(LATE_RATINGS.values()))
    sets: dict[str, tuple[pl.DataFrame, list[str]]] = {"all_seasons": (every, list(RATINGS))}
    if late.height and late["season"].n_unique() > 1:
        sets["late_seasons"] = (late, [*RATINGS, *LATE_RATINGS])
    out: dict[str, Any] = {"league": lg, "targets": targets, "by_season": by_season}
    for name, (df, cols) in sets.items():
        cell: dict[str, Any] = {"seasons": sorted(df["season"].unique().to_list()), "scores": {}, "minus_rival": {}}
        for c in [*cols, RIVAL, "team_margin", "home_only"]:
            cell["scores"][c] = metrics(df, c)
        for c in cols:
            cell["minus_rival"][c] = paired(df, c, RIVAL, level)
        out[name] = cell
    verdicts = {}
    for c in [*RATINGS, *LATE_RATINGS]:
        home = "all_seasons" if c in RATINGS else "late_seasons"
        if home not in out:
            continue
        m = out[home]["minus_rival"][c]
        verdicts[c] = {"read_on": home, "passed": passes(m)}
    out["rule"] = verdicts
    return out


def main(argv: list[str] | None = None) -> None:
    """Score one league and write ``result_<league>.json`` beside this script."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--league", choices=("nba", "wnba"), default="nba")
    ap.add_argument("--spent-seasons", action="store_true", help="2014 to 2026 (read once, 2026-12-26)")
    args = ap.parse_args(argv)
    first, last = SPENT if args.spent_seasons else (FIRST_TARGET[args.league], LAST_TARGET)
    res = score(args.league, list(range(first, last + 1)))
    name = f"result_{args.league}{'_2014_2026' if args.spent_seasons else ''}.json"
    res = json.loads(json.dumps(res), parse_float=lambda v: round(float(v), 6))  # sums differ in the last digits by run
    (HERE / name).write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps(res["rule"], indent=1))


if __name__ == "__main__":
    main()
