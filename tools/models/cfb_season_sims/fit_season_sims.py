"""Fit and check the uncertainty and committee constants of the college football season sims.

Three parts, each with a rule written before the 2024 and 2025 seasons were read (``season_sims.json``
holds the rules' outcomes). Fit seasons: 2014-2023 without 2020. Held out: 2024 and 2025.

* **Rating error.** A team's residuals over its remaining games share the error in its rating, so the mean
  product of two different residuals of one team estimates that error's variance. What is left of the
  squared residual is game noise. Rule: on the held-out seasons the CRPS of remaining wins and the coverage
  error of its 80% range must both fall, and the log loss of single games may not rise by more than 0.001.
* **Committee order.** Pairwise logistic on the committee's final rankings (``committee_rankings.csv``, read
  from ESPN's rankings/21): rating, wins above the 12th-best team on the same schedule, power conference.
  Rule: top-12 overlap and the rank correlation over the real top 25 must both beat win percentage, and
  neither season may be worse on both.
* **FCS gap.** How far below the lowest-rated FBS team an FCS opponent plays. Rule: the held-out mean
  absolute error and bias must both beat 0.15. It failed, so 0.15 stays (in sdv-db, which owns that number).

Reads the ``cfb_schedule`` and ``cfb_ratings_weekly`` releases (network). Run from the repo root (about a
minute; prints the results, and ``--write`` rewrites ``season_sims.json``)::

    uv run python tools/models/cfb_season_sims/fit_season_sims.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import polars as pl
from scipy.optimize import minimize
from scipy.special import ndtr
from scipy.stats import spearmanr

from sportsdataverse.cfb.cfb_prediction_constants import get_constants
from sportsdataverse.cfb.cfb_simulations import _POWER_CONFS

HERE = Path(__file__).resolve().parent
FIT = (2014, 2015, 2016, 2017, 2018, 2019, 2021, 2022, 2023)
HELD_OUT = (2024, 2025)
BUCKETS = ("0-3", "4-5", "6-7", "8-20")
C = get_constants("modern")
READ_WEEKS = (3, 5, 7, 9, 11)


def _bucket(games: pl.Series) -> np.ndarray:
    """Index into ``BUCKETS`` by games played; no count is the lowest."""
    return np.digitize(games.cast(pl.Float64).fill_null(0.0).to_numpy(), [4, 6, 8])


def load_games(schedule: pl.DataFrame) -> pl.DataFrame:
    """Played regular-season games with an FBS team; ``champ`` marks conference title games."""
    return schedule.filter(
        (pl.col("season_type") == "regular") & pl.col("fbs_participant") & pl.col("home_points").is_not_null()
    ).select(
        "season",
        pl.col("week").cast(pl.Int64),
        h=pl.col("home_id").cast(pl.Int64),
        a=pl.col("away_id").cast(pl.Int64),
        hname="home_team",
        aname="away_team",
        hd=pl.col("home_division").str.to_lowercase(),
        ad=pl.col("away_division").str.to_lowercase(),
        hc="home_conference",
        ac="away_conference",
        neutral=pl.col("neutral_site").fill_null(False),
        m=(pl.col("home_points") - pl.col("away_points")).cast(pl.Float64),
        champ=pl.col("notes").str.contains("(?i)championship").fill_null(False),
    )


def as_of(games: pl.DataFrame, weekly: pl.DataFrame, fcs_gap: float) -> pl.DataFrame:
    """Every remaining game at each week ``w``, with the expected margin from that week's ratings alone."""
    r = weekly.select("season", w=pl.col("through_week"), t="team_id", r="adj_net", n="games")
    level = r.group_by("season", "w").agg(floor=pl.col("r").min(), mean=pl.col("r").mean())
    g = games.filter(~pl.col("champ"))
    x = pl.concat([g.filter(pl.col("week") > w).with_columns(w=pl.lit(w, pl.Int64)) for w in range(1, 15)])
    x = x.join(level, on=["season", "w"])
    for s in "ha":
        x = x.join(r.rename({"t": s, "r": f"r{s}", "n": f"n{s}"}), on=["season", "w", s], how="left")
        unrated = pl.when(pl.col(f"{s}d") == "fbs").then(pl.col("mean")).otherwise(pl.col("floor") - fcs_gap)
        x = x.with_columns(pl.col(f"r{s}").fill_null(unrated))
    n = x.select(pl.min_horizontal("nh", "na")).to_series()
    slopes = np.array([C.slope_by_games[b] for b in BUCKETS])
    # no count on either side = a settled rating, as cfb_ratings_compute_results reads it
    slope = np.where(n.is_null().to_numpy(), slopes[-1], slopes[_bucket(n)])
    return x.with_columns(
        slope=pl.Series(slope), hfa=pl.when("neutral").then(0.0).otherwise(C.hfa_points)
    ).with_columns(e=pl.col("slope") * (pl.col("rh") - pl.col("ra")) + pl.col("hfa"))


def fit_rating_error(x: pl.DataFrame) -> tuple[np.ndarray, float]:
    """Rating-error SD per bucket and the game noise left, in points, from FBS-vs-FBS games."""
    b = x.filter(pl.col("season").is_in(FIT) & (pl.col("hd") == "fbs") & (pl.col("ad") == "fbs") & (pl.col("w") <= 11))
    b = b.with_columns(res=pl.col("m") - pl.col("e"))
    sides = pl.concat(
        [b.select("season", "w", t=s, res=sign * pl.col("res"), n=f"n{s}") for s, sign in (("h", 1), ("a", -1))]
    )
    k = sides.group_by("season", "w", "t").agg(
        s=pl.col("res").sum(), q=(pl.col("res") ** 2).sum(), k=pl.len(), n=pl.col("n").first()
    )
    k = k.with_columns(b=pl.Series(_bucket(k["n"])))
    pairs = (pl.col("s") ** 2 - pl.col("q")).sum() / (pl.col("k") * (pl.col("k") - 1)).sum()
    tau2 = k.group_by("b").agg(t2=pairs).sort("b")["t2"].to_numpy()
    noise2 = (b["res"].to_numpy() ** 2 - tau2[_bucket(b["nh"])] - tau2[_bucket(b["na"])]).mean()
    return np.sqrt(tau2), float(np.sqrt(noise2))


def check_wins(x: pl.DataFrame, seasons: tuple[int, ...], tau: np.ndarray, noise: float, n: int = 2000) -> dict:
    """CRPS and range coverage of remaining wins, and single-game log loss. ``tau`` of zeros = no rating error."""
    rng, pit = np.random.default_rng(1), np.random.default_rng(7)
    crps, u, logloss = [], [], []
    for y in seasons:
        for w in READ_WEEKS:
            d = x.filter((pl.col("season") == y) & (pl.col("w") == w))
            ids = np.unique(np.concatenate([d["h"].to_numpy(), d["a"].to_numpy()]))
            hi, ai = np.searchsorted(ids, d["h"].to_numpy()), np.searchsorted(ids, d["a"].to_numpy())
            sd, fbs = np.zeros(len(ids)), np.zeros(len(ids), bool)
            for i, s in ((hi, "h"), (ai, "a")):
                sd[i], fbs[i] = tau[_bucket(d[f"n{s}"])], (d[f"{s}d"] == "fbs").to_numpy()
            e, m = d["e"].to_numpy(), d["m"].to_numpy()
            err = rng.normal(size=(n, len(ids))) * sd
            win = (rng.normal(size=(n, len(e))) * noise + e + err[:, hi] - err[:, ai]) > 0
            p = np.clip(ndtr(e / np.sqrt(noise**2 + sd[hi] ** 2 + sd[ai] ** 2)), 1e-6, 1 - 1e-6)
            logloss += list(-np.where(m > 0, np.log(p), np.log(1 - p)))
            for j in np.flatnonzero(fbs):
                v = np.sort(win[:, hi == j].sum(1) + (~win[:, ai == j]).sum(1))
                actual = (m[hi == j] > 0).sum() + (m[ai == j] < 0).sum()
                crps.append(abs(v - actual).mean() - (v * (2 * np.arange(1, n + 1) - n - 1)).sum() / n**2)
                u.append((v < actual).mean() + pit.uniform() * (v == actual).mean())
    inside = abs(np.array(u) - 0.5)
    return {
        "crps_wins": round(float(np.mean(crps)), 4),
        "coverage": {str(q): round(float((inside < q / 200).mean()), 3) for q in (50, 80, 90)},
        "game_log_loss": round(float(np.mean(logloss)), 4),
    }


def committee_season(games: pl.DataFrame, weekly: pl.DataFrame, ranks: pl.DataFrame, season: int) -> dict:
    """One season's features (rating, wins above the 12th-best team, power conference) and committee ranks."""
    # Army-Navy is played after the selection
    service = pl.col("hname").is_in(["Army", "Navy"]) & pl.col("aname").is_in(["Army", "Navy"]) & (pl.col("week") >= 15)
    g = games.filter((pl.col("season") == season) & ~service)
    r = weekly.filter(pl.col("season") == season)
    last = min(games.filter(pl.col("season") == season)["week"].max(), r["through_week"].max())
    rating = dict(r.filter(pl.col("through_week") == last).select("team_id", "adj_net").iter_rows())
    fcs, bubble = min(rating.values()) - 0.15, sorted(rating.values(), reverse=True)[11]
    team: dict[int, dict] = {}
    for d in g.iter_rows(named=True):
        site = 0.0 if d["neutral"] else C.hfa_points
        for t, o, sign, conf, opp_conf, div in (
            (d["h"], d["a"], 1, d["hc"], d["ac"], d["hd"]),
            (d["a"], d["h"], -1, d["ac"], d["hc"], d["ad"]),
        ):
            if div != "fbs" or t not in rating:
                continue
            q = team.setdefault(t, {"w": 0, "n": 0, "above": 0.0, "conf": conf, "cw": 0, "cn": 0, "opp": []})
            won = sign * d["m"] > 0
            margin = C.slope_by_games["8-20"] * (bubble - rating.get(o, fcs)) + sign * site
            q["w"], q["n"], q["above"] = q["w"] + won, q["n"] + 1, q["above"] + won - ndtr(margin / C.margin_sd)
            if conf == opp_conf and not d["champ"]:
                q["cw"], q["cn"] = q["cw"] + won, q["cn"] + 1
                q["opp"].append((o, won))
    # the Pac-12 was a power conference until most of it left after 2023
    power = {*_POWER_CONFS, *(("Pac-12",) if season <= 2023 else ())}
    place = dict(ranks.filter(pl.col("season") == season).select("team_id", "rank").iter_rows())
    conf_pct = {t: q["cw"] / max(q["cn"], 1) for t, q in team.items()}
    beaten = [np.mean([conf_pct.get(o, 0) for o, won in q["opp"] if won] or [0]) for q in team.values()]
    faced = [np.mean([conf_pct.get(o, 0) for o, _ in q["opp"]] or [0]) for q in team.values()]
    pct = np.array([q["w"] / q["n"] for q in team.values()])
    return {
        "x": np.array([[rating[t], q["above"], q["conf"] in power] for t, q in team.items()], float),
        "losses": np.array([q["n"] - q["w"] for q in team.values()], float),
        "rank": np.array([place.get(t, 99) for t in team]),
        "win_pct_order": pct * 1e6 + np.array(beaten) * 1e3 + np.array(faced),
    }


def fit_committee(seasons: list[dict]) -> np.ndarray:
    """Pairwise logistic: each ranked team against the plausible teams below it, the top weighted up."""
    diff, weight = [], []
    for d in seasons:
        plausible = -d["x"][:, 0] + 0.08 * d["losses"]
        for i in np.flatnonzero(d["rank"] < 26):
            below = np.flatnonzero(d["rank"] > d["rank"][i])
            below = below[np.argsort(plausible[below])[:45]]
            diff.append(d["x"][i] - d["x"][below])
            weight.append(np.full(len(below), 1 / np.sqrt(d["rank"][i])))
    p, w = np.vstack(diff), np.concatenate(weight)
    sd = p.std(0)
    fit = minimize(lambda b: (w * np.logaddexp(0, -(p / sd) @ b)).sum() / w.sum() + 1e-4 * b @ b, np.zeros(p.shape[1]))
    b = fit.x / sd
    return b / b[0]


def check_committee(d: dict, score: np.ndarray) -> dict:
    """Overlap with the committee's top 12 and rank correlation over its top 25."""
    order = np.argsort(-score, kind="stable")
    place = np.empty(len(order))
    place[order] = np.arange(1, len(order) + 1)
    top = d["rank"] < 26
    return {
        "top12": len(set(np.flatnonzero(d["rank"] <= 12)) & set(order[:12])),
        "spearman_top25": round(float(spearmanr(d["rank"][top], place[top])[0]), 3),
    }


def check_fcs(x: pl.DataFrame, gap: float) -> dict:
    """Next-week FBS-vs-FCS margins of the held-out seasons at one gap."""
    q = x.filter(
        pl.col("season").is_in(HELD_OUT)
        & ((pl.col("hd") == "fbs") != (pl.col("ad") == "fbs"))
        & (pl.col("week") == pl.col("w") + 1)
    )
    e = ((q["m"] - q["e"]) * pl.Series(np.where(q["hd"] == "fbs", 1.0, -1.0))).to_numpy()
    return {"gap": gap, "games": q.height, "mae": round(float(abs(e).mean()), 3), "bias": round(float(e.mean()), 3)}


def main() -> dict:
    """Run the three parts and return what ``season_sims.json`` stores."""
    from sportsdataverse.cfb import load_cfb_ratings_weekly, load_cfb_schedule

    years = list(range(FIT[0], HELD_OUT[-1] + 1))
    games = load_games(pl.DataFrame(load_cfb_schedule(years))).filter(pl.col("season") != 2020)
    weekly = pl.DataFrame(load_cfb_ratings_weekly(years)).with_columns(
        pl.col("through_week").cast(pl.Int64), pl.col("team_id").cast(pl.Int64)
    )
    x = as_of(games, weekly, 0.15)
    tau, noise = fit_rating_error(x)
    ranks = pl.read_csv(HERE / "committee_rankings.csv")
    fit_seasons = [committee_season(games, weekly, ranks, y) for y in FIT]
    weights = fit_committee(fit_seasons)
    committee = {}
    for y in HELD_OUT:
        d = committee_season(games, weekly, ranks, y)
        committee[str(y)] = {
            "win_pct": check_committee(d, d["win_pct_order"]),
            "fitted": check_committee(d, d["x"] @ weights),
        }
    none = np.zeros(len(BUCKETS))
    return {
        "fit_seasons": list(FIT),
        "held_out_seasons": list(HELD_OUT),
        "rating_sd_points": dict(zip(BUCKETS, (round(float(t), 3) for t in tau))),
        "game_sd_points": round(noise, 3),
        "held_out_wins": {
            "without_rating_error": check_wins(x, HELD_OUT, none, C.margin_sd),
            "with_rating_error": check_wins(x, HELD_OUT, tau, noise),
        },
        "committee_weights_points": {
            "wins_above": round(float(weights[1]) * C.slope_by_games["8-20"], 3),
            "power_conference": round(float(weights[2]) * C.slope_by_games["8-20"], 3),
        },
        "held_out_committee": committee,
        "fcs_gap": {
            "adopted": False,
            "held_out": [check_fcs(x, 0.15), check_fcs(as_of(games, weekly, 0.05), 0.05)],
        },
    }


if __name__ == "__main__":
    result = json.dumps(main(), indent=2) + "\n"
    print(result)
    if "--write" in sys.argv[1:]:
        (HERE / "season_sims.json").write_text(result, encoding="utf-8")
