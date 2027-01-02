"""The NET formula, the blend and the ``auto`` switch between them, on real seasons and real rankings.

Oracles, all committed (``tests/fixtures/net_formula/README.md`` and ``../bb_college_season/README.md``):

* The NCAA's own daily NET rankings of four dates of 2023-24 and three of 2026-27 (men).
* The season-end NET as mirrored by WarrenNolan: Selection Sunday 2024 (men and women) and the end of 2025.
* The women's NET of 2021, 2022, 2023 and 2026 (WarrenNolan) and of 2027-01-02 (ncaa.com), with the released
  ESPN schedule and team box of each season.
* The blend as it was before the formula existed, from the commit before this module.

Every floor is the value observed on these files on 2027-01-02, less the margin stated beside it.
Raise a floor when the estimate improves; never lower one.
"""

from __future__ import annotations

import datetime
import hashlib
import sys

import numpy as np
import polars as pl
import pytest

from sportsdataverse.errors import InsufficientInputError, NetWeightWarning
from sportsdataverse.mbb import mbb_strength_of_schedule
from sportsdataverse.mbb import mbb_college_season as cs
from sportsdataverse.mbb.mbb_college_season import (
    BRACKETOLOGY_SCHEMA,
    NET_ESTIMATE_WEIGHTS,
    RESUME_SCHEMA,
    SEASON_SIM_SCHEMA,
    _d1_games,
    college_teams,
    load_season_inputs,
    net_estimate,
    season_bracketology,
    season_inputs,
    simulate_season,
    split_season,
)
from sportsdataverse.mbb.mbb_net_formula import (
    NET_AUTO_MIN_GAMES,
    NET_FORMULA_FIRST_SEASON,
    NET_FORMULA_WEIGHTS,
    NET_METHODS,
    fit_net_formula_weight,
    net_auto_method,
    net_formula_components,
    net_formula_weight,
    net_site_corrections,
)
from sportsdataverse.wbb import wbb_strength_of_schedule

FIX = "tests/fixtures"
NET = f"{FIX}/net_formula"
LEAGUE = {"mbb": "mens", "wbb": "womens"}
SELECTION_2024 = datetime.date(2024, 3, 18)  # every game before it: through Selection Sunday
D = datetime.date

pytestmark = [
    pytest.mark.filterwarnings("ignore:raw_game_efficiency.*0 turnovers:UserWarning"),
    pytest.mark.filterwarnings(
        r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
    ),
]


def _season(lg: str, season: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    if season == 2027 or (lg == "wbb" and season in (2021, 2022, 2023, 2026)):
        return (
            pl.read_parquet(f"{NET}/{lg}_schedule_{season}.parquet"),
            pl.read_parquet(f"{NET}/{lg}_team_box_{season}.parquet"),
        )
    box = (
        f"{lg}_prediction/team_box_2024.parquet" if season == 2024 else f"bb_college_season/{lg}_team_box_2025.parquet"
    )
    return pl.read_parquet(f"{FIX}/bb_college_season/{lg}_schedule_{season}.parquet"), pl.read_parquet(f"{FIX}/{box}")


@pytest.fixture(scope="module")
def seasons():
    cache: dict[tuple[str, int], tuple[pl.DataFrame, pl.DataFrame]] = {}

    def get(lg: str, season: int) -> tuple[pl.DataFrame, pl.DataFrame]:
        if (lg, season) not in cache:
            cache[lg, season] = _season(lg, season)
        return cache[lg, season]

    return get


def _miss(resume: pl.DataFrame, official: pl.DataFrame) -> tuple[int, int, int, float, int]:
    """Teams joined, on their exact official rank, within two places, the mean miss and the worst."""
    j = resume.join(official.select("team_id", pl.col("net_rank").alias("official")), on="team_id", validate="1:1")
    assert j.schema["team_id"] == pl.Utf8 and j["net_estimate_rank"].null_count() == 0
    d = (j["net_estimate_rank"] - j["official"]).abs()
    return j.height, int((d == 0).sum()), int((d <= 2).sum()), float(d.mean()), int(d.max())


# --- the formula against the official ranking ---------------------------------------------------

# (league, season, cut): observed (teams, exact, within two, mean miss, worst). Margins: 4 teams exact,
# 2 within two, 0.02 places of mean miss, 1 place of worst.
SEASON_END = {
    ("mbb", 2024, SELECTION_2024): (362, 205, 341, 0.7182, 8),
    ("wbb", 2024, SELECTION_2024): (360, 235, 346, 0.4833, 4),
    # Through the national final. The committed box (captured 2026-11-03) lacks six early games that the
    # release has since gained; with them the same season is 277 exact, 363 within two, 0.286, worst 4.
    ("mbb", 2025, None): (364, 247, 359, 0.4341, 12),
}


@pytest.mark.parametrize(("lg", "season", "cut"), list(SEASON_END))
def test_formula_reproduces_the_season_end_net(seasons, lg, season, cut):
    """The formula puts most teams on their exact official rank; the blend it replaces in season does not.

    The women's 2025 season is left out: the committed women's 2025 schedule is missing games (see the
    bb_college_season README), so no ranking can be rebuilt from it.
    """
    sched, box = seasons(lg, season)
    official = pl.read_parquet(f"{FIX}/bb_college_season/{lg}_warrennolan_{season}.parquet")
    r = season_inputs(sched, box, league=LEAGUE[lg], as_of_date=cut, net_method="formula").resume
    assert r["net_method"].unique().to_list() == ["formula"]
    assert r["net_weight"].unique().to_list() == [NET_FORMULA_WEIGHTS[(LEAGUE[lg], season)]]
    n, exact, near, mean, worst = _miss(r, official)
    o = SEASON_END[(lg, season, cut)]
    assert n == o[0]
    assert exact >= o[1] - 4, exact
    assert near >= o[2] - 2, near
    assert mean <= o[3] + 0.02, mean
    assert worst <= o[4] + 1, worst
    # the blend on the same games: 31 to 39 teams exact, a mean miss of 5.3 to 6.6 places
    blend = season_inputs(sched, box, league=LEAGUE[lg], as_of_date=cut, net_method="blend").resume
    assert _miss(blend, official)[3] >= 5.0 > mean


# Women's seasons from the ESPN releases as fetched 2027-01-02 (tests/fixtures/net_formula/README.md).
# season: observed (teams, exact, within two, mean miss, worst), the blend's mean miss on the same games,
# and the weight fit_net_formula_weight finds from that ranking. Same margins as above.
WBB_SEASONS = {
    2021: ((343, 162, 318, 0.8426, 6), 11.07, 0.62),
    2022: ((356, 222, 346, 0.6320, 46), 5.7275, 0.19),
    # three non-Division I teams are ranked as Division I in this season (364 rows, 361 in the official list)
    2023: ((361, 170, 328, 1.0803, 31), 5.1801, 0.79),
    2025: ((362, 283, 360, 0.2541, 3), 4.7348, 0.84),
    2026: ((363, 283, 363, 0.2424, 2), 5.0303, 1.26),
    2027: ((363, 307, 363, 0.1598, 2), 7.719, 0.96),
}


@pytest.mark.parametrize("season", list(WBB_SEASONS))
def test_formula_reproduces_the_womens_net_in_every_checked_season(season):
    """Each women's season the weights table covers, against the official ranking of that season.

    ``as_of_date`` in the ranking file is the first date it does not cover (null: the whole season).
    The default ``auto`` picks the formula on every one of these dates.
    """
    sched = pl.read_parquet(f"{NET}/wbb_schedule_{season}.parquet")
    box = pl.read_parquet(f"{NET}/wbb_team_box_{season}.parquet")
    official = pl.read_parquet(f"{NET}/wbb_net_season.parquet").filter(pl.col("season") == season)
    cut = official["as_of_date"][0]
    o, blend_mean, fitted = WBB_SEASONS[season]
    r = season_inputs(sched, box, league="womens", as_of_date=cut, ineligible=()).resume
    assert r["net_method"].unique().to_list() == ["formula"]
    assert r["net_weight"].unique().to_list() == [NET_FORMULA_WEIGHTS[("womens", season)]]
    assert r["net_weight_source"].unique().to_list() == ["bundled"]
    n, exact, near, mean, worst = _miss(r, official)
    assert n == o[0]
    assert exact >= o[1] - 4, exact
    assert near >= o[2] - 2, near
    assert mean <= o[3] + 0.02, mean
    assert worst <= o[4] + 1, worst
    blend = season_inputs(sched, box, league="womens", as_of_date=cut, ineligible=(), net_method="blend").resume
    assert _miss(blend, official)[3] == pytest.approx(blend_mean, abs=0.05)
    assert blend_mean > mean + 3
    # the mirror of 2021 to 2023 repeats a rank for two to four teams, which a fit refuses: leave them out
    untied = official.filter(pl.col("net_rank").is_unique())
    w = fit_net_formula_weight(split_season(sched, cut)[0], box, college_teams(sched), untied)
    assert w == pytest.approx(fitted, abs=0.021)
    assert abs(w - NET_FORMULA_WEIGHTS[("womens", season)]) <= 0.05 + 1e-9


# The NCAA's own ranking on the morning of each date (games through the day before), under the default
# ``auto``. Observed (exact, within two, mean miss, worst) of 362 teams in 2023-24 and 365 in 2026-27.
# 2023-12-05 is the day after the first ranking of that season came out: the earliest the formula is needed.
DAILY = {
    D(2023, 12, 5): (126, 314, 1.2707, 17),
    D(2024, 1, 15): (192, 339, 0.7514, 9),
    D(2024, 2, 15): (190, 339, 0.7735, 9),
    D(2024, 3, 17): (198, 338, 0.7569, 8),
    D(2026, 12, 9): (229, 355, 0.5260, 5),
    D(2026, 12, 20): (195, 356, 0.6301, 11),
    D(2027, 1, 1): (246, 358, 0.4384, 7),
}


@pytest.fixture(scope="module")
def daily():
    return pl.read_parquet(f"{NET}/mbb_net_daily.parquet")


@pytest.mark.parametrize("day", list(DAILY))
def test_auto_reproduces_the_daily_net_in_season(seasons, daily, day):
    official = daily.filter(pl.col("as_of_date") == day)
    season = official["season"][0]
    sched, box = seasons("mbb", season)
    r = season_inputs(sched, box, league="mens", as_of_date=day, ineligible=()).resume
    assert r["net_method"].unique().to_list() == ["formula"]  # what auto picks from December 1
    n, exact, near, mean, worst = _miss(r, official)
    o = DAILY[day]
    assert n == official.height == r.height
    assert exact >= o[0] - 4, exact
    assert near >= o[1] - 2, near
    assert mean <= o[2] + 0.02, mean
    assert worst <= o[3] + 1, worst


def test_site_corrections_are_what_the_ncaa_lists(seasons, daily):
    """61 games the NCAA places at another site than ESPN's ``neutral_site`` says; they buy a third of the miss."""
    fixes = net_site_corrections()
    assert fixes.height == 61 and fixes["game_id"].is_unique().all()
    assert set(fixes["site"].unique()) <= {"home", "away", "neutral"}
    assert (fixes["site"] != fixes["espn_site"]).all()  # a row that changes nothing is not a correction
    counts = {(lg, int(season)): n for lg, season, n in fixes.group_by("league", "season").len().iter_rows()}
    assert counts == {
        ("mens", 2024): 19,
        ("mens", 2025): 9,
        ("mens", 2026): 17,
        ("mens", 2027): 12,
        ("womens", 2027): 4,
    }
    for season in (2024, 2025, 2027):  # every correction of a committed season names a game of that season
        sched, box = seasons("mbb", season)
        mine = fixes.filter((pl.col("league") == "mens") & (pl.col("season") == season))
        found = sched.join(mine, on="game_id", how="inner")
        assert found.height == mine.height
        # ... and the flag it corrects is the one the schedule carries
        assert (found["neutral_site"] == (found["espn_site"] == "neutral")).all()
    # 2027-01-01, without them: 204 exact, 348 within two, 0.674 (observed); with them 246, 358, 0.438
    sched, box = seasons("mbb", 2027)
    day = D(2027, 1, 1)
    teams, played = college_teams(sched), split_season(sched, day)[0]
    w = NET_FORMULA_WEIGHTS[("mens", 2027)]
    miss = {}
    for on in (True, False):
        parts = net_formula_components(played, box, teams, site_corrections=on)
        ranked = parts.with_columns(
            (pl.col("net_efficiency") + w * pl.col("net_value"))
            .rank("ordinal", descending=True)
            .cast(pl.Float64)
            .alias("net_estimate_rank")
        )
        miss[on] = _miss(ranked, daily.filter(pl.col("as_of_date") == day))[3]
    assert miss[False] >= 0.65 and miss[True] <= miss[False] - 0.2, miss


@pytest.mark.parametrize(
    ("lg", "season", "cut", "observed"),
    [("mbb", 2024, SELECTION_2024, 1.96), ("wbb", 2024, SELECTION_2024, 0.58), ("mbb", 2025, None, 1.95)],
)
def test_fitting_a_weight_recovers_the_bundled_one(seasons, lg, season, cut, observed):
    """One official ranking sets a season's weight; refit on the package's inputs it lands on the bundled value.

    The bundled weights come from the NCAA's own box scores (the study behind the module); refit on ESPN's
    they agree within 0.05, and a weight 0.05 off costs under 0.02 places of mean miss.
    """
    sched, box = seasons(lg, season)
    official = pl.read_parquet(f"{FIX}/bb_college_season/{lg}_warrennolan_{season}.parquet")
    w = fit_net_formula_weight(split_season(sched, cut)[0], box, college_teams(sched), official)
    assert w == pytest.approx(observed, abs=0.021), w  # two grid steps
    assert abs(w - NET_FORMULA_WEIGHTS[(LEAGUE[lg], season)]) <= 0.05


def test_fitting_a_weight_refuses_a_ranking_it_cannot_trust(seasons):
    sched, box = seasons("mbb", 2024)
    played, teams = split_season(sched, SELECTION_2024)[0], college_teams(sched)
    official = pl.read_parquet(f"{FIX}/bb_college_season/mbb_warrennolan_2024.parquet").select("team_id", "net_rank")
    with pytest.raises(ValueError, match="repeats"):
        fit_net_formula_weight(played, box, teams, pl.concat([official, official.head(1)]))
    with pytest.raises(ValueError, match="matches only 200"):
        fit_net_formula_weight(played, box, teams, official.head(200))
    with pytest.raises(ValueError, match="edge"):
        fit_net_formula_weight(played, box, teams, official, grid=(0.05, 1.0, 0.01))


# --- the blend is what it was -------------------------------------------------------------------


@pytest.mark.parametrize("lg", ["mbb", "wbb"])
@pytest.mark.parametrize("case", ["24_sel", "25_dec10_prior", "25_nov12_prior"])
def test_blend_is_the_estimate_from_before_the_formula(seasons, lg, case):
    """``net_method="blend"`` returns the tables of the commit before the formula, on dates ``auto`` now splits.

    ``blend_golden.parquet`` holds the résumé columns the NET estimate feeds, written by that commit
    (9abd266a): Selection Sunday 2024, and 2024-12-10 and 2024-11-12 with the preseason prior.
    """
    golden = pl.read_parquet(f"{NET}/blend_golden.parquet").filter((pl.col("lg") == lg) & (pl.col("case") == case))
    s24 = seasons(lg, 2024)
    if case == "24_sel":
        args, kw = s24, {"as_of_date": SELECTION_2024}
    else:
        day = D(2024, 12, 10) if "dec10" in case else D(2024, 11, 12)
        args, kw = seasons(lg, 2025), {"as_of_date": day, "prior_season": s24}
    r = season_inputs(*args, league=LEAGUE[lg], net_method="blend", **kw).resume
    assert r["net_method"].unique().to_list() == ["blend"] and r["net_weight"].null_count() == r.height
    want = golden.drop("lg", "case")
    got = r.select(want.columns)
    assert got["team_id"].to_list() == want["team_id"].to_list()  # the same order, so the same ranks
    for c, t in want.schema.items():
        if t == pl.Float64:
            a, b = got[c].to_numpy(), want[c].to_numpy()
            assert np.array_equal(np.isnan(a), np.isnan(b)) and np.allclose(a, b, rtol=0, atol=1e-9, equal_nan=True), c
        else:
            assert got[c].to_list() == want[c].to_list(), c


def test_net_estimate_without_arguments_is_still_the_blend_expression(seasons):
    expr = net_estimate()
    assert isinstance(expr, pl.Expr) and expr.meta.output_name() == "net_estimate"
    assert dict(NET_ESTIMATE_WEIGHTS) == {"adj_em": 0.8, "wab": 0.2}
    sched, box = seasons("mbb", 2024)
    r = season_inputs(sched, box, league="mens", net_method="blend").resume  # no prior: adj_em and wab are the NET's
    again = r.drop("net_estimate").with_columns(expr)
    assert np.allclose(again["net_estimate"].to_numpy(), r["net_estimate"].to_numpy(), rtol=0, atol=1e-12)
    # naming the blend is the same expression; the formula needs the frames, and so does every other option
    assert net_estimate(net_method="blend").meta.eq(expr) and net_estimate(net_method="auto").meta.eq(expr)
    for bad in ({"net_method": "formula"}, {"net_weight": 2.0}, {"league": "womens"}, {"as_of_date": D(2024, 1, 1)}):
        with pytest.raises(TypeError, match="without frames"):
            net_estimate(**bad)
    with pytest.raises(ValueError, match="net_method"):
        net_estimate(net_method="NET")
    with pytest.raises(TypeError, match="together"):
        net_estimate(r)


def test_schemas_only_gained_columns_at_the_end():
    """The tables of the commit before the formula (9abd266a) are a prefix of today's: names, order and types."""

    def old(schema: dict, n: int) -> str:
        return hashlib.sha256(",".join(f"{c}:{t}" for c, t in list(schema.items())[:n]).encode()).hexdigest()[:16]

    assert list(RESUME_SCHEMA)[48:] == ["net_method", "net_weight", "net_weight_source"]
    assert list(BRACKETOLOGY_SCHEMA)[21:] == ["net_method"] and list(SEASON_SIM_SCHEMA)[45:] == ["net_method"]
    assert old(RESUME_SCHEMA, 48) == "dfba4f56fbfc6356"
    assert old(BRACKETOLOGY_SCHEMA, 21) == "df2f9668a6c48aee"
    assert old(SEASON_SIM_SCHEMA, 45) == "627be2b7d16eda00"
    assert RESUME_SCHEMA["net_method"] == pl.Utf8 and RESUME_SCHEMA["net_weight"] == pl.Float64
    assert RESUME_SCHEMA["net_weight_source"] == pl.Utf8
    assert NET_METHODS == ("auto", "blend", "formula")


# --- the switch ---------------------------------------------------------------------------------


def test_auto_rule():
    assert NET_FORMULA_FIRST_SEASON == {"mens": 2024, "womens": 2021}
    rule = net_auto_method
    assert rule(2027, D(2026, 11, 30)) == "blend"
    assert rule(2027, D(2026, 12, 1)) == "formula"
    assert rule(2027, D(2027, 4, 6)) == "formula"
    assert rule(2027, D(2026, 12, 1), league="womens") == "formula"
    # a season the formula was never checked on stays on the blend, whatever the date
    assert rule(2023, D(2023, 3, 1)) == "blend" and rule(2023, D(2023, 3, 1), league="womens") == "formula"
    assert rule(2020, D(2020, 3, 1), league="womens") == "blend"
    # a season that starts late: December 1 alone is not enough
    assert rule(2027, D(2026, 12, 1), games_per_team=NET_AUTO_MIN_GAMES - 0.01) == "blend"
    assert rule(2027, D(2026, 12, 1), games_per_team=NET_AUTO_MIN_GAMES) == "formula"
    assert rule(2027, D(2026, 12, 1), games_per_team=float("nan")) == "blend"
    with pytest.raises(ValueError, match="mens"):
        rule(2027, D(2026, 12, 1), league="mbb")


@pytest.mark.parametrize(("lg", "season"), [("mbb", 2024), ("wbb", 2024), ("mbb", 2025), ("wbb", 2025), ("mbb", 2027)])
def test_the_auto_rule_changes_once_in_a_real_season(seasons, lg, season):
    """The rule alone, day by day on a real season's game counts: the blend, then from December 1 the formula.

    It is monotone by construction; :func:`test_the_tables_change_method_once_in_a_late_season` and
    :func:`test_the_tables_switch_on_december_1` check the same through the tables."""
    sched, _ = seasons(lg, season)
    teams = college_teams(sched)
    dates = _d1_games(split_season(sched)[0], teams)["date"].sort().to_numpy()
    first, last = sched["date"].min(), sched["date"].max() + datetime.timedelta(days=1)
    picked = []
    day = first
    while day <= last:
        n = int(np.searchsorted(dates, np.datetime64(day), side="left"))  # games strictly before the day
        picked.append(net_auto_method(season, day, league=LEAGUE[lg], games_per_team=2.0 * n / teams.height))
        day += datetime.timedelta(days=1)
    changes = [k for k in range(1, len(picked)) if picked[k] != picked[k - 1]]
    assert len(changes) == 1 and picked[0] == "blend" and picked[-1] == "formula"
    assert first + datetime.timedelta(days=changes[0]) == D(season - 1, 12, 1)


@pytest.mark.parametrize(("lg", "season"), [("mbb", 2024), ("wbb", 2024), ("mbb", 2027)])
def test_the_tables_switch_on_december_1(seasons, lg, season):
    """The same rule through the public tables: every product of one call names one method."""
    sched, box = seasons(lg, season)
    league = LEAGUE[lg]
    before = season_inputs(sched, box, league=league, as_of_date=D(season - 1, 11, 30), ineligible=())
    after = season_inputs(sched, box, league=league, as_of_date=D(season - 1, 12, 1), ineligible=())
    assert before.resume["net_method"].unique().to_list() == ["blend"]
    assert before.resume["net_weight"].null_count() == before.resume.height
    assert after.resume["net_method"].unique().to_list() == ["formula"]
    assert after.resume["net_weight"].unique().to_list() == [NET_FORMULA_WEIGHTS[(league, season)]]
    assert dict(after.resume.schema) == RESUME_SCHEMA
    br = season_bracketology(after.resume, after.auto_bids, league=league)
    assert dict(br.schema) == BRACKETOLOGY_SCHEMA and br["net_method"].unique().to_list() == ["formula"]
    sim = simulate_season(after.played, after.remaining, after.teams, after.resume, league=league, n_sims=20, seed=0)
    assert dict(sim.schema) == SEASON_SIM_SCHEMA and sim["net_method"].unique().to_list() == ["formula"]
    # an explicit choice is honored on either side of the date
    early = season_inputs(sched, box, league=league, as_of_date=D(season - 1, 11, 30), net_method="formula")
    assert early.resume["net_method"].unique().to_list() == ["formula"]
    late = season_inputs(sched, box, league=league, as_of_date=D(season - 1, 12, 1), net_method="blend")
    assert late.resume["net_method"].unique().to_list() == ["blend"]
    # nothing is smoothed across the switch: auto on a side is exactly the explicit method of that side
    assert before.resume.equals(season_inputs(sched, box, league=league, as_of_date=D(season - 1, 11, 30), ineligible=(), net_method="blend").resume)  # fmt: skip


def test_a_finished_season_without_a_date_uses_the_formula_and_an_old_one_the_blend(seasons):
    sched, box = seasons("mbb", 2025)
    assert season_inputs(sched, box, league="mens").resume["net_method"][0] == "formula"
    played, teams = split_season(sched)[0], college_teams(sched)
    old = lambda f: f.with_columns(pl.lit(2023, dtype=f.schema["season"]).alias("season"))  # noqa: E731
    # the same real games filed under a season before the men's first checked one: auto stays on the blend,
    # and the formula asked for by name has no weight to use
    relabeled = net_estimate(old(played), old(box), old(teams), league="mens")
    assert relabeled["net_method"].unique().to_list() == ["blend"]
    with pytest.raises(ValueError, match="no NET formula weight for mens 2023"):
        net_estimate(old(played), old(box), old(teams), league="mens", net_method="formula")
    given = net_estimate(old(played), old(box), old(teams), league="mens", net_method="formula", net_weight=2.0)
    assert given["net_weight_source"].unique().to_list() == ["explicit"] and given["net_weight"][0] == 2.0


# --- choices that cannot run say so --------------------------------------------------------------


def test_bad_options_fail_before_any_work(seasons, monkeypatch):
    def no_loading(league):  # the loaders download a season: a bad option must fail before that
        raise AssertionError("a loader was called")

    # the module, not the function of the same name that the package exports
    monkeypatch.setattr(sys.modules["sportsdataverse.mbb.mbb_team_ratings"], "_league_loaders", no_loading)
    with pytest.raises(ValueError, match="net_method"):
        load_season_inputs(2027, net_method="formulla")
    with pytest.raises(ValueError, match="net_weight"):
        load_season_inputs(2027, net_method="blend", net_weight=2.0)  # the blend has no weight to set
    for bad in (0.0, -1.0, float("nan"), float("inf"), True, "2"):
        for method in ("formula", "auto"):
            with pytest.raises(ValueError, match="net_weight"):
                load_season_inputs(2027, net_method=method, net_weight=bad)
    cs._check_net_options("formula", np.float32(2.0))  # any real number type is a weight
    cs._check_net_options("auto", 2)
    # the formula asked for a season with no weight to use: refused before the season is downloaded
    with pytest.raises(ValueError, match="no NET formula weight for mens 2023"):
        load_season_inputs(2023, net_method="formula")
    with pytest.raises(ValueError, match="no NET formula weight for womens 2020"):
        load_season_inputs(2020, league="womens", net_method="formula")
    for wrapper in (mbb_strength_of_schedule, wbb_strength_of_schedule):
        with pytest.raises(ValueError, match="one season"):
            wrapper([2026, 2027], net_method="formula", net_weight=2.0)
        with pytest.raises(ValueError, match="net_method"):
            wrapper([2027], net_method="formulla")
    sched, box = seasons("mbb", 2024)
    with pytest.raises(ValueError, match="net_method"):
        season_inputs(sched, box, league="mens", net_method="NET")


def test_the_formula_refuses_what_it_cannot_rank(seasons):
    sched, box = seasons("mbb", 2024)
    teams = college_teams(sched)
    with pytest.raises(InsufficientInputError, match="at least one decided"):  # before the first game
        season_inputs(sched, box, league="mens", as_of_date=sched["date"].min(), net_method="formula")
    played = split_season(sched, D(2024, 1, 15))[0]
    with pytest.raises(InsufficientInputError, match="offensive_rebounds") as missing:
        net_estimate(played, box.drop("offensive_rebounds"), teams, league="mens", net_method="formula")
    assert "blend" not in str(missing.value)  # the blend needs that column too: it is no way out
    half = box.filter(pl.col("game_id").hash(1) % 2 == 0)
    with pytest.raises(InsufficientInputError, match="box scores") as asked:  # half the box scores are not enough
        net_estimate(played, half, teams, league="mens", net_method="formula")
    assert "auto" not in str(asked.value)
    # auto never slides back to the blend for a season it has switched: it raises, and says it was auto's choice
    with pytest.raises(InsufficientInputError, match="net_method='auto' uses the NET formula") as picked:
        net_estimate(played, half, teams, league="mens", as_of_date=D(2024, 1, 15))
    assert "box scores" in str(picked.value) and "does not fall back" in str(picked.value)
    with pytest.raises(InsufficientInputError, match="net_method='auto' uses the NET formula"):
        season_inputs(sched, half, league="mens", as_of_date=D(2024, 1, 15))
    # two seasons share no weight, and a formula asked of no teams has nothing to read
    two = lambda f: pl.concat([f, f.with_columns(pl.lit(2025, dtype=f.schema["season"]).alias("season"))])  # noqa: E731
    with pytest.raises(ValueError, match="one season"):
        net_estimate(two(played), box, two(teams), league="mens", net_method="formula", net_weight=2.0)
    with pytest.raises(InsufficientInputError, match="at least one decided"):
        net_estimate(played.clear(), box, teams.clear(), league="mens", net_method="formula")
    # ... and before December 1 the blend runs on those inputs as it always did
    early = net_estimate(split_season(sched, D(2023, 11, 20))[0], box, teams, league="mens", as_of_date=D(2023, 11, 20))
    assert early["net_method"].unique().to_list() == ["blend"]


def test_weights_bundled_carried_forward_and_refused():
    assert net_formula_weight(2027) == (2.14, "bundled")
    assert net_formula_weight(2027, league="womens") == (0.96, "bundled")
    with pytest.warns(NetWeightWarning, match="mean of 2026, 2027"):
        w, source = net_formula_weight(2028)
    assert source == "carried_forward" and w == pytest.approx((2.47 + 2.14) / 2)
    with pytest.warns(NetWeightWarning, match="womens 2029"):
        assert net_formula_weight(2029, league="womens")[0] == pytest.approx((1.27 + 0.96) / 2)
    with pytest.raises(ValueError, match="first bundled season is 2024"):
        net_formula_weight(2023)
    with pytest.raises(ValueError, match="mens"):
        net_formula_weight(2027, league="men")


# --- properties ---------------------------------------------------------------------------------


def test_formula_output_is_standardized_ordered_and_null_without_a_result(seasons):
    sched, box = seasons("mbb", 2027)
    day = D(2026, 11, 6)  # three days in: some Division I teams have no Division I result yet
    inp = season_inputs(sched, box, league="mens", as_of_date=day, ineligible=(), net_method="formula")
    r = inp.resume
    assert r.height == inp.teams.height == 365
    waiting = r.filter(pl.col("net_estimate").is_null())
    d1 = _d1_games(inp.played, inp.teams)
    seen = set(d1["home_team_id"].to_list()) | set(d1["away_team_id"].to_list())
    assert 0 < waiting.height < r.height and set(waiting["team_id"].to_list()) == set(r["team_id"].to_list()) - seen
    z = r["net_estimate"].drop_nulls()
    assert abs(z.mean()) < 1e-12 and z.std() == pytest.approx(1.0, abs=1e-12)
    net = net_estimate(inp.played, box, inp.teams, league="mens", net_method="formula")
    assert net.columns == list(cs._NET_SCHEMA)
    assert net["net_estimate"].drop_nulls().is_sorted(descending=True)
    ranked = net.drop_nulls("net_estimate")
    assert (ranked["net_box_games"] <= ranked["net_games"]).all() and ranked["net_games"].min() >= 1


def test_formula_does_not_depend_on_row_order(seasons):
    sched, box = seasons("wbb", 2024)
    teams, played = college_teams(sched), split_season(sched, SELECTION_2024)[0]
    one = net_formula_components(played, box, teams)
    two = net_formula_components(
        played.sample(fraction=1.0, shuffle=True, seed=7),
        box.sample(fraction=1.0, shuffle=True, seed=11),
        teams.reverse(),
    )
    assert one.equals(two)
    # game and team ids may arrive as integers
    ints = net_formula_components(
        played.with_columns(pl.col("game_id", "home_team_id", "away_team_id").cast(pl.Int64)),
        box.with_columns(pl.col("game_id", "team_id").cast(pl.Int64)),
        teams,
    )
    assert one.equals(ints)
