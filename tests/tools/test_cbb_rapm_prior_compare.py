"""The gate 5(b) reading and its decision rule in ``tools/models/cbb_rapm_prior_se/compare.py``, on hand-counted stints."""

import json

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_rapm_league import STINT_SCHEMA, stack_seasons, stint_exposure
from tools.models.cbb_rapm_prior_se.compare import (
    COVERAGE_SEASONS,
    HERE,
    accuracy_checks,
    decide_gate,
    fit_exposure,
    gate_5b,
    in_band,
    verdict,
)


def _stints(*rows):
    """Rows of (offense ids, defense ids, possessions)."""
    return pl.DataFrame(
        [{"off_ids": list(o), "def_ids": list(d), "is_home_offense": True, "n_poss": n, "pts": n} for o, d, n in rows],
        schema=STINT_SCHEMA,
    )


def _by_player(frame, col):
    return dict(zip(frame["player_id"].to_list(), frame[col].to_list(), strict=True))


def test_a_one_season_fit_reads_the_seasons_own_possessions():
    st = _stints(("abcde", "vwxyz", 10), ("vwxyz", "abcde", 7), ("abcdf", "vwxyz", 4))
    season = stint_exposure(st).with_columns((pl.col("off_poss") + pl.col("def_poss")).alias("poss"))
    assert _by_player(fit_exposure(st), "fit_poss") == _by_player(season, "poss")
    assert _by_player(fit_exposure(st), "fit_poss")["a"] == 21


def test_an_earlier_season_counts_at_its_weight():
    one = _stints(("abcde", "vwxyz", 10))
    design = stack_seasons({2011: one, 2012: _stints(("abcdf", "vwxyz", 8)), 2013: one}, 2013, 0.5)
    got = _by_player(fit_exposure(design), "fit_poss")
    assert got["a"] == pytest.approx(10 * 0.25 + 8 * 0.5 + 10)
    assert got["f"] == pytest.approx(4.0)
    assert got["e"] == pytest.approx(12.5)


def test_the_gate_reads_both_possession_counts():
    # The error follows the fit's possessions exactly and the season's not at all.
    players = pl.DataFrame(
        {"player_id": ["a", "b", "c"], "off_poss": [1, 3, 2], "def_poss": [1, 3, 2], "rapm_net_se": [1.0, 2.0, 3.0]}
    )
    exposure = pl.DataFrame({"player_id": ["a", "b", "c", "gone"], "fit_poss": [30.0, 20.0, 10.0, 99.0]})
    got = gate_5b(players, exposure)
    assert got["fit"] == pytest.approx(-1.0)
    assert got["season"] == pytest.approx(0.5)
    with pytest.raises(RuntimeError, match="no possessions"):
        gate_5b(players, exposure.filter(pl.col("player_id") != "b"))


def _case(correct_fit, **faults):
    return {
        "season_year": 2013,
        "correct": {"season": -0.9, "fit": correct_fit},
        "faults": {k: {"season": s, "fit": f} for k, (s, f) in faults.items()},
    }


@pytest.mark.parametrize(
    ("case", "read"),
    [
        (_case(-0.95, one_season=(-0.9, -0.7), shuffled=(-0.6, -0.6)), "fit"),  # catches one more, misses none
        (_case(-0.95, one_season=(-0.9, -0.85), shuffled=(-0.6, -0.6)), "season"),  # catches the same
        (_case(-0.95, one_season=(-0.9, -0.7), short=(-0.9, -0.7), shuffled=(-0.6, -0.85)), "season"),  # misses one
        (_case(-0.79, one_season=(-0.9, -0.7)), "season"),  # rejects a correct fit
        (_case(-0.95, one_season=(-0.9, float("nan"))), "fit"),  # a missing number is flagged, not passed
    ],
)
def test_the_reading_changes_only_when_it_catches_more_and_misses_nothing(case, read):
    assert decide_gate([case], -0.80)["read"] == read


def _cov(season, ok=True, posterior=0.99, by_season=-0.9, by_fit=-0.9):
    gate = {"season": by_season, "fit": by_fit}
    return {"season": season, "coverage_pass": ok, "posterior_coverage_net": posterior, "gate_5b": gate}


def test_the_verdict_needs_every_part_and_reads_the_decided_possessions():
    gate = {"decision": {"read": "fit"}}
    good = [_cov(2013), _cov(2014, by_season=-0.79)]
    assert verdict(gate, {"pass": True}, good, -0.80, 0.95)["ready_to_propose"]
    assert not verdict({"decision": {"read": "season"}}, {"pass": True}, good, -0.80, 0.95)["ready_to_propose"]
    assert not verdict(gate, {"pass": False}, good, -0.80, 0.95)["ready_to_propose"]
    for bad in (_cov(2015, ok=False), _cov(2015, posterior=0.94), _cov(2015, by_fit=float("nan"))):
        got = verdict(gate, {"pass": True}, [*good, bad], -0.80, 0.95)
        assert not got["ready_to_propose"]
        assert 2015 in got["coverage_misses"] + got["gate_5b_misses"]


@pytest.mark.parametrize(
    ("ci", "spearman", "torvik", "failed"),
    [
        ([-0.09, -0.03], 0.41, 0.98, set()),
        ([-0.09, 0.001], 0.41, 0.98, {"error_lower"}),
        ([0.03, 0.09], 0.41, 0.98, {"error_lower"}),
        ([-0.09, -0.03], 0.37, 0.98, {"next_season_not_lower"}),
        ([-0.09, -0.03], 0.41, 0.92, {"torvik"}),
        ([-0.09, -0.03], 0.41, None, {"torvik"}),
    ],
)
def test_each_accuracy_check_can_fail(ci, spearman, torvik, failed):
    new = {"next_season_spearman": spearman, "torvik_spearman": torvik}
    got = accuracy_checks(ci, new, {"next_season_spearman": 0.38}, 0.93)
    assert {k for k, ok in got.items() if not ok} == failed
    assert "torvik" not in accuracy_checks(ci, new, {"next_season_spearman": 0.38}, None)


def test_one_rating_outside_the_band_fails_the_season():
    good = {"orapm": 0.93, "drapm": 0.96, "rapm_net": 0.94}
    assert in_band(good, (0.92, 0.98))
    for bad in (0.919, 0.981, float("nan")):
        assert not in_band({**good, "orapm": bad}, (0.92, 0.98))


@pytest.mark.parametrize("league", ["mbb", "wbb"])
def test_the_saved_verdict_follows_from_the_saved_parts(league):
    def read(name):
        return json.loads((HERE / f"compare_{name}.json").read_text(encoding="utf-8"))

    gate, acc, cov = read("mbb_gate"), read(f"{league}_accuracy"), read(f"{league}_coverage")
    assert decide_gate(gate["cases"], -0.80) == gate["decision"]
    v = acc["versions"]
    assert v["pooled_spm"]["mae"] - v["pooled"]["mae"] == pytest.approx(acc["pooled_spm_vs_pooled"]["mean"])
    floor = 0.93 if league == "mbb" else None
    assert accuracy_checks(acc["pooled_spm_vs_pooled"]["ci"], v["pooled_spm"], v["pooled"], floor) == acc["checks"]
    assert tuple(r["season"] for r in cov) == COVERAGE_SEASONS[league]
    assert all(in_band(r["coverage"], (0.92, 0.98)) == r["coverage_pass"] for r in cov)
    assert verdict(gate, acc, cov, -0.80, 0.95) == read(f"{league}_verdict")


def test_person_keys_require_the_season_and_an_unambiguous_mapping():
    from pathlib import Path

    from tools.models.cbb_blended_rating.data import person_bridge
    from tools.models.cbb_rapm_prior_se.compare import _checked_bridge

    fixtures = Path(__file__).resolve().parents[1] / "fixtures/cbb_blended_rating"
    bridge = person_bridge([pl.read_parquet(fixtures / f"team_rosters_{year}.parquet") for year in (2019, 2020)], None)
    assert _checked_bridge(bridge).equals(bridge)
    assert bridge["person_id"].n_unique() < bridge.height
    with pytest.raises(ValueError, match="unique"):
        _checked_bridge(pl.concat([bridge, bridge.head(1)]))
    with pytest.raises(ValueError, match="complete"):
        _checked_bridge(bridge.with_columns(pl.lit(None, dtype=pl.String).alias("person_id")))
