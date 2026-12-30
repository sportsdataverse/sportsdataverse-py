"""Do travel, altitude, rest or a team's own home court improve college live win probability? (ACC-2026-0237, task 4)

Today the live number knows one thing about the site: the pregame margin it starts from adds one league-wide home-court
constant, or nothing at a neutral site. This tests two additions to that margin. The booster is not refitted: it is the
shipped one, fed another pregame number, which is all that would change if an addition were adopted.

The rule and every choice below were written before any score was seen.

**Starting point.** ``today`` is the prior-blended projection (``mbb_pregame_projections``), the pregame number of
``build_mbb_season_wp(pregame="projection")``: ``margin = em_scale * rating gap + home court`` and
``P(home) = Phi(k * margin / margin_sd)``, all as shipped. The other versions add points to ``margin`` and change nothing else:

* ``court``: one new home-court constant. It is the yardstick for the next two and is not a candidate.
* ``travel`` (candidate): the constant, and three terms, each the away team's burden less the home team's, at neutral sites too:
  ``dist`` = log(1 + km from the team's home / 100), ``climb`` = km the site stands above the team's home (0 when lower), ``tired`` =
  3 less the days off since the last game (0 from three days on). From ``load_game_locations``; a game it cannot place gets 0.
* ``team_court`` (candidate): the constant, and at a true home game the host's own departure from it: its average miss at
  home less its average miss away, over its five seasons before this one (2021, without crowds, left out), shrunk by ``n / (n + K)``.

**Games.** Finished games between two Division I teams with a rating for both.

**Fit.** Least squares of the actual margin less today's on the terms of a version and the rating gap, over 2012 to 2022
without 2021. The gap is a control: strong hosts bring in weak teams from far away, so without it a term could take credit for a
rating scale that is off. Its coefficient is dropped. ``K`` is the value of :data:`SHRINK` with the smallest squared error over 2016 to
2022, each season from the five before it. Frozen in ``site_design_frozen.json``, committed before the check.

**Check.** 2023 to 2026, scored once. 2024 and 2026 are the booster's confirmation and holdout seasons; it was fit on 2023 and 2025. An
earlier study scored two other priors on 2024 and 2026: site, rest and travel without team strength (much worse than today's), and the same
with Elo. What the terms add to a rated number has not been scored on any season.

**Pass mark**, per league and candidate, on every play (End Period and End Game rows left out). A range is the paired bootstrap over
games, 97.5% because each league has two candidates. All five:

1. log loss at least 0.0005 lower than ``today``, with the range below 0. (The prior blend was worth about 0.009 and the
   possession input 0.0004 to 0.0007; less than this does not pay for a daily dependence on another release.)
2. the range against ``court`` below 0: the travel or the team's own court earns it, not the new constant;
3. no season more than 0.0005 worse than ``today``;
4. lower than ``today`` over 2024 and 2026 together, the two seasons the booster never saw;
5. a calibration slope no further from 1 than ``today``'s, give or take 0.02.

A pass is a reason to ask for the change; this script changes nothing that ships. A fail is recorded, and the same terms are not tried again
on these seasons with other settings.

**Described, never chosen on:** each pregame number on its own; the first ten minutes; neutral sites; the same additions to the weekly
number the published files still start from; 2027 to date; and whether the home side wins more often than today's live number says as the
game goes on (which would call for the site as an input to the booster itself).

Stages, in order (``--dir`` holds the cache)::

    uv run python tools/models/mbb_prediction/site_design.py cache --league mbb --season 2012   # each season, 2011 to 2027
    uv run python tools/models/mbb_prediction/site_design.py fit                                # -> site_design_frozen.json
    (commit site_design_frozen.json)
    uv run python tools/models/mbb_prediction/site_design.py check --league mbb                 # -> site_design_mbb.json, once
    uv run python tools/models/mbb_prediction/site_design.py check --league wbb
    uv run python tools/models/mbb_prediction/site_design.py terms                              # -> site_design_terms.json

``terms`` was added after the check: the same least squares on the check seasons, to see which effects are real. It decides nothing.

Result, 2026-12-26: both candidates fail in both leagues, each on the first two checks and on the unseen seasons. Log loss against
``today`` over all plays of 2023 to 2026, with its 97.5% range:

=======  ========================  ============================  =============================  =============================
league   plays                     ``court``                     ``travel``                     ``team_court``
=======  ========================  ============================  =============================  =============================
men      8.24M in 22,664 games     +0.00013 (-0.00019, 0.00047)  -0.00000 (-0.00044, 0.00043)   +0.00023 (-0.00021, 0.00068)
women    8.09M in 21,948 games     +0.00045 (-0.00008, 0.00101)  +0.00044 (-0.00013, 0.00105)   +0.00034 (-0.00014, 0.00083)
=======  ========================  ============================  =============================  =============================

Every range against ``today`` rules out the gain of 0.0005 the rule asks for. Against ``court`` the travel terms alone change it by
-0.00013 (-0.00050, 0.00021) for men and -0.00001 (-0.00043, 0.00043) for women.

Distance matters, but too little to show in a live number. An away team 1,000 km from home loses more than one playing at home by about
1.3 points for men in the fit seasons and 1.4 in the check seasons; for women by 1.5 and 0.6. For men the travel terms improve the
pregame number alone, by 0.00082 (0.00022 to 0.00142). That was described and not tested, so it is a lead for new games, not a finding.

Nor is the live number missing a home edge of its own, which would have called for the site as an input to the booster. In the
last ten minutes home teams win 0.1 to 0.5 in a hundred less often than it says, in both leagues. The women's starts too high:
home teams win 1.3 in a hundred less often than it says at the opening play (standard error 0.3), although their margins at home
are above the shipped constant. A larger constant raises it further, and makes it worse.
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

from tools.models.mbb_prediction import rating_ideas as ideas  # noqa: E402
from tools.models.mbb_prediction import train_in_game_wp as wp  # noqa: E402

HERE = Path(__file__).resolve().parent
FROZEN = HERE / "site_design_frozen.json"
TERMS_FILE = HERE / "site_design_terms.json"
FIT = (2012, 2013, 2014, 2015, 2016, 2017, 2018, 2019, 2020, 2022)
CHECK = (2023, 2024, 2025, 2026)
UNSEEN = (2024, 2026)
TO_DATE = 2027
#: The season without crowds: no fit, no check, and no part of a team's home-court record.
NO_CROWDS = 2021
LOOK_BACK = 5
SHRINK = (5.0, 10.0, 20.0, 40.0, 80.0, 160.0, 320.0, 640.0)
SHRINK_SEASONS = (2016, 2017, 2018, 2019, 2020, 2022)
TERMS = ("dist", "climb", "tired")
CANDIDATES = ("travel", "team_court")
MIN_GAIN = 0.0005
MAX_SEASON_LOSS = 0.0005
SLOPE_SLACK = 0.02
RANGE = (1.25, 98.75)
DRAWS = 2000
FULL_REST = 3
MARKS = (2400, 1800, 1200, 600, 300, 120)
_ENDS = ("End Period", "End Game")
_FEATURES = tuple(wp._IN_GAME_FEATURES)


# ------------------------------------------------------------------------------------------- data
def site_terms(locations: pl.DataFrame) -> pl.DataFrame:
    """One row per game: each of :data:`TERMS` for the away team less the home team, and ``placed``.

    Args:
        locations: ``load_game_locations`` rows (one per game and team).

    Returns:
        ``game_id`` (Utf8), ``home_team_id``, the terms (0 where a side is not placed) and ``placed`` (both sides are).
    """
    burden = locations.select(
        pl.col("game_id").cast(pl.Utf8),
        pl.col("team_id").cast(pl.Utf8),
        "is_home",
        (pl.col("dist_from_home_km") / 100).log1p().alias("dist"),
        (pl.col("elev_diff_m").clip(lower_bound=0) / 1000).alias("climb"),
        (FULL_REST - pl.col("rest_days").clip(0, FULL_REST).fill_null(FULL_REST)).cast(pl.Float64).alias("tired"),
    )
    home, away = (burden.filter(pl.col("is_home") == side).drop("is_home") for side in (True, False))
    both = home.join(away, on="game_id", suffix="_away", validate="1:1")
    return both.select(
        "game_id",
        pl.col("team_id").alias("home_team_id"),
        *((pl.col(f"{t}_away") - pl.col(t)).fill_null(0.0).alias(t) for t in TERMS),
        pl.all_horizontal(pl.col("dist", "dist_away", "climb", "climb_away").is_not_null()).alias("placed"),
    )


def season_games(lg: str, season: int, cache: Path) -> pl.DataFrame:
    """The season's rated Division I games with today's margin (``base``), the site terms and both teams."""
    path = cache / f"site_{lg}_{season}.parquet"
    if not path.exists():
        from sportsdataverse.venues import load_game_locations

        g = ideas.Games(ideas.rate_season(lg, season, (), 1.0, cache), ideas.LEAGUES[lg])
        teams = ideas.load_season(lg, season, cache).schedule.select("game_id", "home_team_id", "away_team_id")
        out = (
            g.frame.select("season", "game_id", "date", "neutral_site", "margin", pl.col("today").alias("gap"))
            .with_columns(pl.Series("base", g.expected("today")))
            .join(teams, on="game_id", how="left", validate="1:1")
            .join(site_terms(load_game_locations(lg, season)), on="game_id", how="left", suffix="_loc", validate="1:1")
        )
        wrong = out.filter(pl.col("home_team_id") != pl.col("home_team_id_loc")).height
        if wrong:
            raise ValueError(f"{lg} {season}: {wrong} games list another home team in game_locations")
        out.drop("home_team_id_loc").with_columns(
            pl.col(*TERMS).fill_null(0.0), pl.col("placed").fill_null(False)
        ).write_parquet(path)
    return pl.read_parquet(path)


def season_plays(lg: str, season: int, cache: Path) -> pl.DataFrame:
    """Every play of the season's finished games: the booster's inputs but the pregame one, the result, and the weekly prior."""
    path = cache / f"plays_{lg}_{season}.parquet"
    if not path.exists():
        reg = wp.game_regulation_periods(lg, season=season)
        tagged = wp.ot_adjusted_seconds(wp._load_pbp(lg, season), regulation_periods=reg)
        weekly = wp._priors(lg, season)
        frames = []
        for (gid,), g in tagged.join(wp._finished(tagged), on="game_id").group_by("game_id", maintain_order=True):
            frames.append(
                wp.in_game_features(g, 0.5)
                .select(*(f for f in _FEATURES if f != "pregame_logit"), "sec_left")
                .with_columns(
                    pl.lit(gid).alias("game_id"),
                    g["home_win"],
                    g["period_number"].cast(pl.Int32),
                    pl.lit(weekly.get(str(gid)), dtype=pl.Float64).alias("weekly_prob"),
                )
                .filter(~g["type_text"].is_in(_ENDS).fill_null(False))
            )
        pl.concat(frames).write_parquet(path)
    return pl.read_parquet(path)


# -------------------------------------------------------------------------------------------- fit
def coefficients(g: pl.DataFrame, terms: tuple[str, ...]) -> dict[str, float]:
    """Least-squares points per unit of a true home game (``home``), of ``terms`` and of the rating gap (the control)."""
    names = ("home", *terms, "gap")
    d = g.with_columns((~pl.col("neutral_site")).cast(pl.Float64).alias("home"))
    x = d.select(names).to_numpy()
    b, *_ = np.linalg.lstsq(x, (d["margin"] - d["base"]).to_numpy(), rcond=None)
    return dict(zip(names, (float(v) for v in b), strict=True))


def court_records(g: pl.DataFrame, coef: dict[str, float]) -> pl.DataFrame:
    """Per team and season: games and summed misses (points above expected, its own side) at home and away.

    Neutral games are left out. ``coef`` is ``court``'s, so a team at 0 has the league's home court.
    """
    miss = pl.col("margin") - pl.col("base") - coef["home"] - coef["gap"] * pl.col("gap")
    d = g.filter(~pl.col("neutral_site")).with_columns(miss.alias("miss"))
    sides = [
        d.select("season", pl.col("home_team_id").alias("team_id"), pl.lit("home").alias("side"), "miss"),
        d.select("season", pl.col("away_team_id").alias("team_id"), pl.lit("away").alias("side"), -pl.col("miss")),
    ]

    def at(side: str) -> list[pl.Expr]:
        own = pl.col("miss").filter(pl.col("side") == side)
        return [own.len().alias(f"n_{side}"), own.sum().alias(f"sum_{side}")]

    return pl.concat(sides).group_by("season", "team_id").agg(*at("home"), *at("away")).sort("season", "team_id")


def own_court(records: pl.DataFrame, season: int, shrink: float) -> pl.DataFrame:
    """``team_id`` and ``own``: a team's home court beyond the league's, from its last five seasons before ``season``."""
    past = [s for s in range(season - 1, 2011, -1) if s != NO_CROWDS][:LOOK_BACK]
    n = 1 / (1 / pl.col("n_home") + 1 / pl.col("n_away"))
    raw = pl.col("sum_home") / pl.col("n_home") - pl.col("sum_away") / pl.col("n_away")
    return (
        records.filter(pl.col("season").is_in(past))
        .group_by("team_id")
        .agg(pl.col("n_home", "n_away", "sum_home", "sum_away").sum())
        .filter((pl.col("n_home") > 0) & (pl.col("n_away") > 0))
        .select("team_id", (raw * n / (n + shrink)).alias("own"))
        .sort("team_id")
    )


def with_own_court(g: pl.DataFrame, records: pl.DataFrame, shrink: float) -> pl.DataFrame:
    """``g`` plus ``own``: the host's :func:`own_court` at a true home game, 0 at a neutral site or for a new team."""
    out = []
    for (season,), d in g.group_by("season", maintain_order=True):
        own = own_court(records, int(str(season)), shrink).rename({"team_id": "home_team_id"})
        out.append(d.join(own, on="home_team_id", how="left", validate="m:1", maintain_order="left"))
    host = pl.when(pl.col("neutral_site")).then(0.0).otherwise(pl.col("own").fill_null(0.0))
    return pl.concat(out).with_columns(host.alias("own"))


def shifts(g: pl.DataFrame, frozen: dict[str, Any]) -> pl.DataFrame:
    """Points each version adds to today's margin, one row per row of ``g`` (which carries ``own``)."""
    home = (~pl.col("neutral_site")).cast(pl.Float64)
    court, travel = frozen["court"], frozen["travel"]
    return g.select(
        pl.lit(0.0).alias("today"),
        (court["home"] * home).alias("court"),
        (travel["home"] * home + pl.sum_horizontal(travel[t] * pl.col(t) for t in TERMS)).alias("travel"),
        (court["home"] * home + pl.col("own")).alias("team_court"),
    )


def fit(cache: Path) -> dict[str, Any]:
    """The versions' numbers from the fit seasons only."""
    out: dict[str, Any] = {"fit_seasons": list(FIT), "check_seasons": list(CHECK)}
    for lg in ideas.LEAGUES:
        g = pl.concat([season_games(lg, s, cache) for s in FIT])
        court, travel = coefficients(g, ()), coefficients(g, TERMS)
        records = court_records(g, court)
        tried = {}
        for k in SHRINK:
            d = with_own_court(g.filter(pl.col("season").is_in(SHRINK_SEASONS)), records, k)
            left = (
                d["margin"]
                - d["base"]
                - court["home"] * (~d["neutral_site"]).cast(pl.Float64)
                - court["gap"] * d["gap"]
            )
            tried[k] = (float((left**2).mean()), float(((left - d["own"]) ** 2).mean()))
        k = min(tried, key=lambda x: tried[x][1])
        out[lg] = {
            "games": g.height,
            "placed": round(float(g["placed"].mean()), 4),
            "court": court,
            "travel": travel,
            "shrink": k,
            "shrink_squared_error": {"court": round(tried[k][0], 4)}
            | {str(x): round(v[1], 4) for x, v in tried.items()},
        }
    return out


def with_errors(g: pl.DataFrame, terms: tuple[str, ...]) -> dict[str, list[float]]:
    """:func:`coefficients`, each with its standard error clustered by date."""
    b = coefficients(g, terms)
    d = g.with_columns((~pl.col("neutral_site")).cast(pl.Float64).alias("home"))
    x = d.select(list(b)).to_numpy()
    left = (d["margin"] - d["base"]).to_numpy() - x @ np.array(list(b.values()))
    _, day = np.unique(d["date"].to_numpy(), return_inverse=True)
    score = np.zeros((int(day.max()) + 1, x.shape[1]))
    np.add.at(score, day, x * left[:, None])
    bread = np.linalg.inv(x.T @ x)
    se = np.sqrt(np.diag(bread @ (score.T @ score) @ bread))
    return {name: [round(v, 4), round(float(e), 4)] for (name, v), e in zip(b.items(), se, strict=True)}


def terms_by_period(cache: Path) -> dict[str, Any]:
    """Each term with its standard error in the fit and the check seasons, and the home-court constant season by season."""
    out: dict[str, Any] = {}
    for lg in ideas.LEAGUES:
        shipped = ideas.get_constants(ideas.LEAGUES[lg]).hfa
        years = {s: season_games(lg, s, cache) for s in (*FIT, *CHECK)}
        fit_games, check_games = (pl.concat([years[s] for s in ss]) for ss in (FIT, CHECK))
        court = {s: with_errors(g, ())["home"] for s, g in years.items()}
        out[lg] = {
            "fit": with_errors(fit_games, TERMS),
            "check": with_errors(check_games, TERMS),
            "home_court_shipped": shipped,
            "home_court_by_season": {str(s): [round(shipped + b, 2), round(e, 2)] for s, (b, e) in court.items()},
        }
    return out


# ------------------------------------------------------------------------------------------ check
def paired(a: pl.DataFrame, b: pl.DataFrame, seed: int = 0) -> dict[str, Any]:
    """``a`` less ``b``, log loss per play on the same games and plays, with the 97.5% bootstrap range over games."""
    j = a.join(b, on="game_id", suffix="_b", validate="1:1")
    if not (j.height == a.height == b.height and (j["n"] == j["n_b"]).all()):
        raise ValueError("both versions must score the same games and plays")
    n, d = j["n"].to_numpy().astype(float), (j["ll"] - j["ll_b"]).to_numpy()
    w = np.random.default_rng(seed).multinomial(j.height, np.full(j.height, 1 / j.height), size=DRAWS)
    low, high = np.percentile((w @ d) / (w @ n), RANGE)
    return {"change": round(float(d.sum() / n.sum()), 6), "range": [round(float(low), 6), round(float(high), 6)]}


def verdict(today: dict[str, Any], court: dict[str, Any], by_season: dict[str, float], unseen: float, off: float, off_today: float) -> dict[str, Any]:  # fmt: skip
    """The pass mark (module docstring): :func:`paired` against both, each season's change and how far each slope is from 1."""
    checks = {
        "gain": today["change"] <= -MIN_GAIN and today["range"][1] < 0,
        "beyond_the_constant": court["range"][1] < 0,
        "no_season_worse": max(by_season.values()) <= MAX_SEASON_LOSS,
        "unseen_seasons": unseen < 0,
        "calibration_slope": off <= off_today + SLOPE_SLACK,
    }
    return {"checks": checks, "passed": all(checks.values())}


def _logit(p: np.ndarray) -> np.ndarray:
    """Log odds for probabilities in [0, 1]. Clip both tails to keep endpoints finite.

    Values outside that interval saturate at the same limits. Missing probabilities stay NaN.
    """
    p = np.clip(p, 1e-6, 1 - 1e-6)
    logits: np.ndarray = np.log(p / (1 - p))
    return logits


def _live(lg: str, season: int, cache: Path, frozen: dict[str, Any], records: pl.DataFrame) -> dict[str, pl.DataFrame]:
    """Every play of the season's rated games under each version, from the projection (``rated``) and the weekly number."""
    from sportsdataverse.mbb.mbb_game_predict import _load_wp_artifact

    c = ideas.get_constants(ideas.LEAGUES[lg])
    k = ideas.PREGAME_PROB_CALIBRATION[ideas.LEAGUES[lg]]
    booster = _load_wp_artifact(ideas.LEAGUES[lg])["booster"]
    g = with_own_court(season_games(lg, season, cache), records, frozen["shrink"])
    add = shifts(g, frozen)
    pregame = g.select("game_id", "season", "neutral_site").with_columns(
        pl.Series(v, _logit(norm.cdf(k * (g["base"] + add[v]).to_numpy() / c.margin_sd))) for v in add.columns
    )
    plays = season_plays(lg, season, cache)
    out = {}
    for start in ("rated", "weekly"):
        d = plays.join(pregame, on="game_id", validate="m:1")
        if start == "weekly":
            points = pl.DataFrame({"game_id": g["game_id"]}).hstack(add.rename({v: f"{v}_points" for v in add.columns}))
            d = d.filter(pl.col("weekly_prob").is_not_null()).join(points, on="game_id", validate="m:1")
        for v in add.columns:
            start_logit = d[v].to_numpy()
            if start == "weekly":
                m = norm.ppf(np.clip(d["weekly_prob"].to_numpy(), 1e-6, 1 - 1e-6)) * c.margin_sd
                start_logit = _logit(norm.cdf((m + d[f"{v}_points"].to_numpy()) / c.margin_sd))
            x = d.with_columns(pl.Series("pregame_logit", start_logit)).select(_FEATURES).to_numpy()
            d = d.with_columns(pl.Series(f"p_{v}", booster.inplace_predict(x).astype(np.float64)))
        out[start] = d
    return out


def _sums(d: pl.DataFrame, version: str) -> pl.DataFrame:
    return wp._game_sums(d.select("game_id", pl.col("home_win").alias("y"), pl.col(version).alias("home_win_prob")))


def _view(d: pl.DataFrame) -> dict[str, Any]:
    """Log loss of today's number on ``d``, and what each other version changes."""
    sums = {v: _sums(d, f"p_{v}") for v in ("today", "court", *CANDIDATES)}
    total = float(sums["today"]["n"].sum())
    return {
        "games": sums["today"].height,
        "plays": d.height,
        "log_loss_today": round(float(sums["today"]["ll"].sum()) / total, 5),
        "against_today": {v: paired(sums[v], sums["today"]) for v in ("court", *CANDIDATES)},
        "against_court": {v: paired(sums[v], sums["court"]) for v in CANDIDATES},
    }


def home_edge_left(d: pl.DataFrame, regulation: int) -> list[dict[str, Any]]:
    """How much more often the home side wins than today's live number says, at set times, with standard errors by date.

    One row per game and time: its first play with that much regulation left or less (2400 is the opening play).
    """
    rows = []
    for mark in MARKS:
        at = (
            d.filter((pl.col("sec_left") <= mark) & (pl.col("period_number") <= regulation))
            .group_by("game_id", maintain_order=True)
            .first()
        )
        for name, part in (
            ("home", at.filter(~pl.col("neutral_site"))),
            ("neutral", at.filter(pl.col("neutral_site"))),
        ):
            miss = (part["home_win"] - part["p_today"]).to_numpy()
            mean, se = ideas.by_date(miss, part["date"].to_numpy())
            rows.append({"seconds_left": mark, "site": name, "games": part.height, "extra": round(mean, 4), "se": round(se, 4)})  # fmt: skip
    return rows


def check(lg: str, cache: Path) -> dict[str, Any]:
    """The one pass over the check seasons, with the committed numbers."""
    frozen = json.loads(FROZEN.read_text(encoding="utf-8"))[lg]
    seasons = (*FIT, *CHECK, TO_DATE)
    games = pl.concat([season_games(lg, s, cache) for s in seasons])
    records = court_records(games, frozen["court"])
    live = {s: _live(lg, s, cache, frozen, records) for s in (*CHECK, TO_DATE)}
    d = pl.concat([live[s]["rated"] for s in CHECK]).join(games.select("game_id", "date"), on="game_id", validate="m:1")
    slope = {
        v: wp.probability_metrics(d["home_win"].to_numpy(), d[f"p_{v}"].to_numpy())["calibration_slope"]
        for v in ("today", "court", *CANDIDATES)
    }
    everything = _view(d)
    by_season = {str(s): _view(d.filter(pl.col("season") == s)) for s in CHECK}
    unseen = _view(d.filter(pl.col("season").is_in(UNSEEN)))
    first = d.group_by("game_id", maintain_order=True).first().with_columns(
        (1 / (1 + (-pl.col(v)).exp())).alias(f"p_{v}") for v in ("today", "court", *CANDIDATES)
    )  # fmt: skip
    return {
        "league": lg,
        "seasons": list(CHECK),
        "range": "97.5%, paired bootstrap over games",
        "all_plays": everything | {"calibration_slope": {v: round(s, 4) for v, s in slope.items()}},
        "by_season": by_season,
        "unseen_seasons": unseen,
        "rule": {
            v: verdict(
                everything["against_today"][v],
                everything["against_court"][v],
                {s: r["against_today"][v]["change"] for s, r in by_season.items()},
                unseen["against_today"][v]["change"],
                abs(slope[v] - 1),
                abs(slope["today"] - 1),
            )
            for v in CANDIDATES
        },
        "described": {
            "pregame": _view(first),
            "pregame_neutral": _view(first.filter(pl.col("neutral_site"))),
            "first_ten_minutes": _view(d.filter(pl.col("sec_left") >= wp.REGULATION_SECONDS - 600)),
            "neutral_sites": _view(d.filter(pl.col("neutral_site"))),
            "weekly_start": _view(pl.concat([live[s]["weekly"] for s in CHECK])),
            "season_to_date_2027": _view(live[TO_DATE]["rated"]),
            "home_edge_left": home_edge_left(d, wp.game_regulation_periods(lg, season=CHECK[0])),
        },
    }


# ----------------------------------------------------------------------------------------- stages
def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("stage", choices=("cache", "fit", "check", "terms"))
    ap.add_argument("--dir", type=Path, default=Path("site_design_cache"))
    ap.add_argument("--league", choices=list(ideas.LEAGUES), default="mbb")
    ap.add_argument("--season", type=int, default=2026)
    args = ap.parse_args()
    if args.stage == "cache":
        ideas.load_season(args.league, args.season, args.dir)
        if args.season in (*FIT, *CHECK, TO_DATE):
            print(
                args.league, args.season, season_games(args.league, args.season, args.dir).height, "games", flush=True
            )
        if args.season in (*CHECK, TO_DATE):
            print(
                args.league, args.season, season_plays(args.league, args.season, args.dir).height, "plays", flush=True
            )
        return
    target = {"fit": FROZEN, "terms": TERMS_FILE}.get(args.stage, HERE / f"site_design_{args.league}.json")
    if target.exists():
        sys.exit(f"{target.name} exists: the numbers are frozen, and the check seasons are scored once")
    if args.stage == "check" and not ideas._committed(FROZEN):
        sys.exit(f"commit {FROZEN.name} before the check")
    if args.stage == "check":
        result = check(args.league, args.dir)
    else:
        result = fit(args.dir) if args.stage == "fit" else terms_by_period(args.dir)
    target.write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8", newline="\n")
    print(target)


if __name__ == "__main__":
    main()
