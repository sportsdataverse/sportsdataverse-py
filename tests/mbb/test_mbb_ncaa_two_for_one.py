"""``ncaa_two_for_one_flags`` / ``_summary`` on real contests (``tests/fixtures/bb_ncaa_pbp_canonical``, its README)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_two_for_one import (
    NCAA_TWO_FOR_ONE_RULES,
    ncaa_two_for_one_flags,
    ncaa_two_for_one_summary,
)
from sportsdataverse.nba.nba_possession_flags import TWO_FOR_ONE_SCHEMA, TWO_FOR_ONE_SUMMARY_SCHEMA

ROOT = Path(__file__).resolve().parents[2]
FIX = ROOT / "tests" / "fixtures" / "bb_ncaa_pbp_canonical"
MODELS = ROOT / "tools" / "models"


def _mens() -> tuple[pl.DataFrame, pl.DataFrame]:
    return pl.read_parquet(FIX / "possessions_mbb.parquet"), pl.read_parquet(FIX / "possessions_mbb_pbp.parquet")


def _womens() -> tuple[pl.DataFrame, pl.DataFrame]:
    """One women's contest; its possessions are the play-by-play's own (the fixture has no possessions file)."""
    pbp = pl.read_parquet(FIX / "ncaa_wbb_pbp_2027.parquet")
    keys = ["contest_id", "poss_num"]
    first = ["season", "period", "poss_team", "home", "away", "is_garbage_time"]
    poss = pbp.drop_nulls(["poss_num", "poss_team"]).group_by(keys, maintain_order=True).agg(pl.col(first).first())
    return poss, pbp


CASES = {"mens": _mens, "womens": _womens}


def _era(league: str, season: int) -> tuple[float, float]:
    """Shot clock and go floor, written out here so that the table under test cannot vouch for itself."""
    if league == "womens":
        return 30.0, 34.0 if season < 2020 else 35.0
    return (35.0, 41.0) if season < 2016 else (30.0, 36.0)


def _walk(pbp: pl.DataFrame, league: str) -> dict[tuple[str, int], dict]:
    """Every possession's columns, read play by play."""
    games: dict[str, list[dict]] = {}
    for r in pbp.to_dicts():
        games.setdefault(r["contest_id"], []).append(r)
    out = {}
    for contest, plays in games.items():
        poss: list[dict] = []
        lead = 0
        for r in plays:
            sec = int(r["clock"].split(":")[0]) * 60 + int(r["clock"].split(":")[1])
            if r["poss_num"] is not None and r["poss_team"] is not None:
                if not poss or poss[-1]["num"] != r["poss_num"]:
                    prev_end = poss[-1]["end"] if poss and poss[-1]["period"] == r["period"] else sec
                    poss.append(
                        {"num": r["poss_num"], "period": r["period"], "team": r["poss_team"], "change": prev_end,
                         "shot": None, "pts": 0, "margin": lead if r["poss_team"] == r["home"] else -lead,
                         "season": r["season"]}
                    )  # fmt: skip
                p = poss[-1]
                p["end"] = sec
                if r["event_result"] in ("made", "missed"):
                    ft = r["event_type"] == "Free Throw"
                    if not ft and p["shot"] is None:
                        p["shot"] = sec
                    if r["event_result"] == "made" and r["event_team"] == p["team"]:
                        p["pts"] += 1 if ft else r["shot_value"]
            lead = r["home_score"] - r["away_score"]
        for i, p in enumerate(poss):
            clock, floor = _era(league, p["season"])
            later = [q for q in poss[i + 1 :] if q["period"] == p["period"]]
            theirs = [j for j, q in enumerate(later) if q["team"] != p["team"]]
            kind = None
            if floor + 6 < p["change"] <= floor + 19:
                went = p["shot"] is not None and p["shot"] >= floor
                kind = "went" if went else "held" if p["end"] <= clock else "other"
            mine = p["pts"] + sum(q["pts"] for q in later if q["team"] == p["team"])
            allowed = sum(q["pts"] for q in later if q["team"] != p["team"])
            again = bool(theirs) and any(q["team"] == p["team"] and q["change"] > 0 for q in later[theirs[0] :])
            out[(contest, p["num"])] = {
                "change_clock": p["change"], "first_shot_clock": p["shot"], "two_for_one": kind,
                "extra_possession": again if kind else None, "sequence_points": mine if kind else None,
                "sequence_points_allowed": allowed if kind else None,
                "sequence_net": mine - allowed if kind else None, "margin_at_change": p["margin"],
            }  # fmt: skip
    return out


@pytest.mark.parametrize("league", list(CASES))
def test_flags_match_a_walk_over_the_plays(league: str) -> None:
    poss, pbp = CASES[league]()
    got = ncaa_two_for_one_flags(poss, pbp, league=league)
    walk = _walk(pbp, league)
    assert len(walk) == poss.height
    for r in got.to_dicts():
        assert {c: r[c] for c in TWO_FOR_ONE_SCHEMA} == walk[(r["contest_id"], r["poss_num"])], (
            r["contest_id"],
            r["poss_num"],
        )
    window = got.filter(pl.col("two_for_one").is_not_null())
    # the walk is no proof on contests without a window possession: the two fixtures hold all three kinds
    assert window.height == {"mens": 10, "womens": 3}[league]
    assert set(window["two_for_one"]) == {"mens": {"held", "other"}, "womens": {"went", "other"}}[league]


def test_two_real_sequences_as_read_from_the_plays() -> None:
    """Both last minutes of a first period, read by hand from the play-by-play."""
    poss, pbp = _mens()
    row = ncaa_two_for_one_flags(poss, pbp, league="mens").row(
        by_predicate=(pl.col("contest_id") == "6398358") & (pl.col("poss_num") == 70), named=True
    )
    # Farmingdale St., down 22-29, rebounds at 0:48, first shoots at 0:34 (under the floor of 36) and misses again at
    # 0:22. Stony Brook makes one free throw at 0:15; Farmingdale St. gets the ball back at 0:14 and misses at 0:03.
    assert {c: row[c] for c in TWO_FOR_ONE_SCHEMA} == {
        "change_clock": 48.0, "first_shot_clock": 34.0, "two_for_one": "held", "extra_possession": True,
        "sequence_points": 0, "sequence_points_allowed": 1, "sequence_net": -1, "margin_at_change": -7,
    }  # fmt: skip
    poss, pbp = _womens()
    row = ncaa_two_for_one_flags(poss, pbp, league="womens").row(
        by_predicate=(pl.col("contest_id") == "6651118") & (pl.col("poss_num") == 33), named=True
    )
    # Duquesne's three at 0:53 leaves Robert Morris up 21-20. Layup at 0:41 (floor 35), Duquesne layup at 0:21,
    # Robert Morris three at 0:01.
    assert {c: row[c] for c in TWO_FOR_ONE_SCHEMA} == {
        "change_clock": 53.0, "first_shot_clock": 41.0, "two_for_one": "went", "extra_possession": True,
        "sequence_points": 5, "sequence_points_allowed": 2, "sequence_net": 3, "margin_at_change": 1,
    }  # fmt: skip


def test_the_possessions_come_back_unchanged_and_any_subset_gets_the_same_flags() -> None:
    poss, pbp = _mens()
    got = ncaa_two_for_one_flags(poss, pbp, league="mens")
    assert got.columns == [*poss.columns, *TWO_FOR_ONE_SCHEMA]
    assert got.select(poss.columns).equals(poss)
    some = poss.sample(fraction=0.3, shuffle=True, seed=1)
    again = ncaa_two_for_one_flags(some, pbp, league="mens")
    assert again.select(some.columns).equals(some)
    keys = ["contest_id", "poss_num"]
    assert again.sort(keys).equals(got.join(some.select(keys), on=keys, how="semi").sort(keys))


def test_the_rules_are_the_calibrations() -> None:
    """The library's floors are the tracked fit's, and each window is the NBA's 6 to 19 seconds above its floor."""
    fit = pl.read_csv(MODELS / "ncaa_two_for_one_summary.csv").filter(pl.col("season").is_null())
    for league, eras in NCAA_TWO_FOR_ONE_RULES.items():
        assert [e.go_floor for e in eras] == fit.filter(pl.col("league") == league)["floor"].to_list()
        assert [e.first_season for e in eras] == [2011, 2016, 2020]
        assert all(e.window == (e.go_floor + 6, e.go_floor + 19) for e in eras)
        assert [(e.shot_clock, e.last_period) for e in eras] == {
            "mens": [(35.0, 2), (30.0, 2), (30.0, 2)],
            "womens": [(30.0, 2), (30.0, 4), (30.0, 4)],
        }[league]


def test_seasons_before_the_calibration_get_no_flag() -> None:
    poss, pbp = _womens()
    old = ncaa_two_for_one_flags(poss, pbp.with_columns(pl.lit(2010).alias("season")), league="womens")
    assert old["change_clock"].null_count() == 0
    outcome = ["two_for_one", "extra_possession", "sequence_points", "sequence_net"]
    assert old.select(outcome).null_count().row(0) == (poss.height,) * 4


def test_the_summary_leaves_out_late_periods_unless_asked() -> None:
    poss, pbp = _womens()
    flagged = ncaa_two_for_one_flags(poss, pbp, league="womens").with_columns(pl.lit(False).alias("is_garbage_time"))
    window = flagged.filter(pl.col("two_for_one").is_not_null())
    count = pl.sum_horizontal("n_went", "n_held", "n_other")
    line = ncaa_two_for_one_summary(flagged, league="womens", by=(), n_boot=20)
    assert line.columns == list(TWO_FOR_ONE_SUMMARY_SCHEMA)
    assert line.select(count).item() == window.filter(pl.col("period") < 4).height < window.height
    late = ncaa_two_for_one_summary(flagged, league="womens", by=("season",), late_margin_max=99, n_boot=20)
    assert late.columns == ["season", *TWO_FOR_ONE_SUMMARY_SCHEMA]
    assert late.select(count).item() == window.height
    # halves through 2014-15: only period 1 is before the last one
    halves = flagged.with_columns(pl.lit(2015).alias("season"))
    first = ncaa_two_for_one_summary(halves, league="womens", by=(), n_boot=20)
    assert first.select(count).item() == window.filter(pl.col("period") == 1).height
    none = ncaa_two_for_one_summary(flagged.head(3), league="womens")
    assert none.is_empty() and none.columns == ["poss_team", *TWO_FOR_ONE_SUMMARY_SCHEMA]


def test_the_summary_is_the_flags_means_per_team() -> None:
    poss, pbp = _mens()
    flagged = ncaa_two_for_one_flags(poss, pbp, league="mens")
    got = ncaa_two_for_one_summary(flagged, league="mens", exclude_garbage=False, late_margin_max=99, n_boot=20)
    want = (
        flagged.filter(pl.col("two_for_one").is_not_null())
        .group_by("poss_team")
        .agg(
            (pl.col("two_for_one") == "held").sum().alias("n_held"),
            pl.col("extra_possession").filter(pl.col("two_for_one") == "held").mean().alias("extra_rate_held"),
            pl.col("sequence_net").filter(pl.col("two_for_one") == "held").mean().alias("net_held"),
        )
        .sort("poss_team")
    )
    assert got.select(want.columns).equals(want)
    # the college clock has whole seconds only, so the 1.0 s sensitivity counts the same possessions
    assert got["extra_rate_1s_held"].equals(got["extra_rate_held"], check_names=False)


def test_bad_input_raises() -> None:
    poss, pbp = _mens()
    with pytest.raises(ValueError, match="league must be one of"):
        ncaa_two_for_one_flags(poss, pbp, league="nba")
    with pytest.raises(ValueError, match=r"pbp is missing columns \['shot_value'\]"):
        ncaa_two_for_one_flags(poss, pbp.drop("shot_value"), league="mens")
    with pytest.raises(ValueError, match="possessions is missing"):
        ncaa_two_for_one_flags(poss.drop("poss_team"), pbp, league="mens")
    with pytest.raises(ValueError, match="contest_id dtype differs"):
        ncaa_two_for_one_flags(poss.with_columns(pl.col("contest_id").cast(pl.Int64)), pbp, league="mens")
    with pytest.raises(ValueError, match="pbp has no events for 122 of"):
        ncaa_two_for_one_flags(poss, pbp.filter(pl.col("contest_id") != "6388907"), league="mens")
    flagged = ncaa_two_for_one_flags(poss, pbp, league="mens")
    with pytest.raises(ValueError, match="already has"):
        ncaa_two_for_one_flags(flagged, pbp, league="mens")
    with pytest.raises(ValueError, match="ci must be"):
        ncaa_two_for_one_summary(flagged, league="mens", ci=1.0)
    with pytest.raises(ValueError, match="flagged is missing"):
        ncaa_two_for_one_summary(poss, league="mens")
    empty = ncaa_two_for_one_flags(poss.head(0), pbp.head(0), league="mens")
    assert empty.is_empty() and empty.columns == flagged.columns


def test_the_committed_seasons_say_what_their_docstring_says() -> None:
    """``ncaa_two_for_one_points.csv``: whole published seasons, college against the pros."""
    seasons = pl.read_csv(MODELS / "ncaa_two_for_one_points.csv")
    assert dict(seasons.group_by("league").len().rows()) == {"mens": 5, "womens": 5, "nba": 5, "wnba": 5}
    assert seasons.select((pl.sum_horizontal("n_went", "n_held", "n_other") == pl.col("chances")).all()).item()
    college = seasons.filter(pl.col("league").is_in(["mens", "womens"]))
    # going early brings the ball back far more often, and more points, in every season
    assert college.select((pl.col("extra_rate_went") - pl.col("extra_rate_held") > 0.35).all()).item()
    assert college["net_diff_lo"].min() > 0.35  # type: ignore[operator]
    assert college["go_rate"].is_between(0.35, 0.46).all()
    assert seasons.filter(pl.col("league") == "nba")["go_rate"].min() > 0.6  # type: ignore[operator]
    assert college["extra_rate_went"].equals(college["extra_rate_1s_went"], check_names=False)
