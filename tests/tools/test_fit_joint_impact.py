"""``tools/models/joint_impact/fit.py``: its scoring against the published scorer, and its bookkeeping by hand."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from scipy.sparse import csr_matrix

from sportsdataverse.nba.nba_joint_impact import JOINT_IMPACT_PARAMS, _Equations, _Moments
from tools.models.joint_impact import every_step
from tools.models.joint_impact import fit as ft
from tools.models.player_impact_next_season import score as sc

COLS = [*sc.RATINGS, *sc.LATE_RATINGS]


def _ratings(season: int, values: dict[int, float]) -> pl.DataFrame:
    n = len(values)
    base = {"player_id": list(values), "season": [season] * n, "off_poss": [500] * n, "def_poss": [500] * n}
    return pl.DataFrame(base | {c: list(values.values()) for c in COLS})


def _equations(pids: list[int], off: list[float]) -> _Equations:
    n = len(pids)
    return _Equations(
        pids=np.array(pids),
        counts=np.array([*off, *off], dtype=float),
        every=_Moments(1.0, np.zeros((2 * n, 2 * n)), *(np.zeros(2 * n) for _ in range(4))),
        added={},
        columns=frozenset(),
    )


def _games(season: int, gid: str, home: dict[int, tuple[float, float]], away: dict[int, tuple[float, float]]) -> list:
    return [
        {"season": season, "game_id": gid, "team_id": team, "player_id": p, "home": team == 1, "min": m, "pts": pts}
        for team, side in ((1, home), (2, away))
        for p, (m, pts) in side.items()
    ]


def test_margins_are_the_published_scorers() -> None:
    """Newcomers, a mover and a game without a home team, scored by both tools."""
    ratings = pl.concat([_ratings(2007, {10: 9.0, 20: 9.0}), _ratings(2008, {10: 2.0, 20: 1.0, 30: -1.0})])
    rows = _games(2008, "a", {10: (120, 60), 30: (120, 50)}, {20: (240, 100)})
    rows += _games(2009, "b", {10: (60, 50), 20: (180, 40)}, {99: (240, 95)})
    rows += [r | {"home": False} for r in _games(2009, "c", {10: (240, 80)}, {20: (200, 90), 98: (40, 6)})]
    logs = pl.DataFrame(rows, schema_overrides={"min": pl.Float64, "pts": pl.Float64})
    games = sc.team_games(logs)
    theirs, _ = sc.predict_season(2009, ratings, logs, games)

    data = ft.Data.__new__(ft.Data)
    data.equations = {2007: _equations([10, 20], [750, 750]), 2008: _equations([10, 20, 30], [500, 500, 500])}
    data.next_games = {2008: data._next(2008, logs, games)}
    mine = data.errors(2008, ratings.filter(pl.col("season") == 2008), "rapm")
    assert mine == pytest.approx((theirs["margin"] - theirs["rapm"]).to_numpy())


def test_a_player_the_rating_leaves_out_counts_as_zero() -> None:
    data = ft.Data.__new__(ft.Data)
    matrix = csr_matrix(np.array([[1.0, -2.0]]))
    data.next_games = {2008: ([10, 20], matrix, np.array([0.5]), np.array([0.0, 1.0]), np.array([7.0]))}
    one = pl.DataFrame({"player_id": [10], "r": [3.0]})
    assert data.errors(2008, one, "r").tolist() == [4.0]
    both = pl.DataFrame({"player_id": [20, 10], "r": [1.0, 3.0]})
    assert data.errors(2008, both, "r").tolist() == [7.0 - 3.0 + 2.0 - 0.5]


def test_the_search_vector_covers_every_setting() -> None:
    x = np.array([0.0, np.log(2), np.log(3), np.log(4), np.log(500), np.log(6), 0.0, -2.0, -1.0, 1.5, -0.1, 0.05, 0.02])
    p = ft.to_params(x)
    assert (p.season_var, p.noise_scale, p.box_poss_var, p.miss_carry) == pytest.approx((1.0, 2.0, 500.0, 0.5))
    assert (p.miss_var, p.box_var, p.entry_var) == pytest.approx((3.0, 4.0, 6.0))
    assert (p.entry_level, p.entry_low, p.box_low) == (-2.0, -1.0, 1.5)
    assert (p.drift, p.growth, p.decline) == (-0.1, 0.05, 0.02)
    assert p.luck_share == 0
    assert all(len(v) == len(ft.NAMES) == len(ft.SPREAD) for v in ft.START.values())


def test_a_fourteenth_number_is_the_luck_share() -> None:
    """It stays a share, and it is written down only where it was fitted."""
    x = np.array(ft.START["nba"])
    assert [ft.to_params(np.append(x, v)).luck_share for v in (-0.2, 0.7, 1.3)] == [0.0, 0.7, 1.0]
    p = ft.to_params(np.append(x, 0.7))
    assert list(ft._named(p, False)) == list(ft.NAMES)
    assert ft._named(p, True) == ft._named(p, False) | {"luck_share": 0.7}


def test_the_optional_inputs_are_nba_only() -> None:
    with pytest.raises(ValueError, match="NBA only"):
        ft.Data("wnba", Path("unused"), Path("unused"), optional=True)


def test_compare_weighs_games_and_counts_seasons() -> None:
    new = {2008: np.array([1.0, 1.0, 1.0]), 2009: np.array([4.0])}
    old = {2008: np.array([2.0, 2.0, 2.0]), 2009: np.array([3.0])}
    got = ft.compare(new, old)
    assert got["delta_mse"] == pytest.approx((-3 + 1) / 4)
    assert got["interval"] == pytest.approx([-1.0, 1.0])
    assert (got["seasons_better"], got["seasons"]) == (1, 2)


def test_the_saved_optional_result_matches_the_written_one() -> None:
    here = Path(ft.__file__).parent
    saved = json.loads((here / "result_nba_optional.json").read_text(encoding="utf-8"))
    plain = json.loads((here / "result_nba.json").read_text(encoding="utf-8"))
    assert [int(a) for a in saved["walk_forward_settings"]] == list(ft.ANCHORS)
    assert set(saved["settings"]) == {*ft.NAMES, "luck_share"}
    assert ft.__doc__ is not None
    for era in ("2008-2013", "2014-2026"):
        assert f"{saved['rmse'][era]['joint_impact']:.3f}" in ft.__doc__
        # The rating without them, rerun from its saved settings, is the one already written down.
        assert saved["rmse"][era]["without_them"] == pytest.approx(plain["rmse"][era]["joint_impact"], abs=0.002)
    m = saved["minus"]["without_them"]
    low, high = m["interval"]
    assert f"{m['delta_mse']:.2f} ({low:.2f} to {high:.2f}), {m['seasons_better']} of {m['seasons']}" in ft.__doc__


def _said(part: dict) -> str:
    low, high = part["interval"]
    return f"{part['delta_mse']:.2f} ({low:.2f} to {high:.2f}), {part['seasons_better']}"


def test_the_saved_result_of_the_further_steps_matches_the_written_one() -> None:
    saved = json.loads((Path(ft.__file__).parent / "result_nba_more_steps.json").read_text(encoding="utf-8"))
    assert [int(a) for a in saved["walk_forward_settings"]] == list(ft.ANCHORS)
    unused = {*every_step.LEFT_OUT, *every_step.NO_USE["nba"]}
    assert set(saved["worth"]) == set(every_step.WORTH) - unused
    assert not any((saved["box_amounts"] | saved["settings"]).get(n) for n in unused)
    assert every_step.__doc__ is not None
    text = " ".join(every_step.__doc__.split("With the further steps")[1].split())
    for m in (saved["minus"]["before"], saved["minus"]["plain"], saved["worth"]["preseason_share"]):
        for part in (m["as_played"], m["without_luck"]):
            assert part["interval"][1] < 0
            assert _said(part) in text
    others = [n for n in every_step.MORE if n != "preseason_share" and n not in unused]
    assert len(others) == 4
    small = [[saved["worth"][n][k] for k in ("as_played", "without_luck")] for n in others]
    assert all(any(p["interval"][0] < 0 < p["interval"][1] for p in pair) for pair in small)
    assert f"each within {max(abs(p['delta_mse']) for pair in small for p in pair):.2f} of zero" in text


def test_the_saved_result_of_the_wnba_matches_the_written_one() -> None:
    saved = json.loads((Path(ft.__file__).parent / "result_wnba_more_steps.json").read_text(encoding="utf-8"))
    assert [int(a) for a in saved["walk_forward_settings"]] == list(ft.ANCHORS)
    assert set(saved["worth"]) == {"luck_share", "free_throw_share", "entry"}
    on = {n for n, v in (saved["box_amounts"] | saved["settings"]).items() if v and n in every_step.AT}
    assert on - set(every_step.NAMES) == set(every_step.WNBA_USES)
    assert every_step.__doc__ is not None
    text = " ".join(every_step.__doc__.split("For the WNBA only")[1].split())
    plain = saved["minus"]["plain"]
    assert f"{_said(plain['as_played'])} of 19; {_said(plain['without_luck'])}. So" in text
    assert plain["as_played"]["interval"][1] > 0 and "**not shown**" in text


@pytest.mark.parametrize("league", ["nba", "wnba"])
def test_height_is_used_only_by_its_rule(league: str) -> None:
    saved = json.loads((Path(ft.__file__).parent / f"result_{league}_height.json").read_text(encoding="utf-8"))
    scores = saved["with_minus_without"]
    rule = scores["side"]["interval"][1] < 0 and max(scores[k]["delta_mse"] for k in ("margin", "luck_free")) <= 0.05
    last = list(saved["walk_forward"].values())[-1]
    assert saved["used"] is rule is (league == "nba")
    assert saved["per_inch"] == {"o": 0.0, "d": last["defense"] if rule else 0.0}
    if rule:
        assert every_step.__doc__ is not None
        text = " ".join(every_step.__doc__.split())
        assert f"{saved['per_inch']['d']:.2f} points per inch" in text
        assert _said(scores["side"]) in text


def test_the_margin_and_lineup_settings_are_used_only_by_their_rule() -> None:
    """What the NBA is rated with is the saved fit, and the fit is in by the rule written in its script."""
    saved = json.loads((Path(ft.__file__).parent / "result_nba_margin_lineup.json").read_text(encoding="utf-8"))
    scores = saved["minus_every_step_with_height"]
    level = max(scores[k]["delta_mse"] for k in ("margin", "luck_free", "side")) <= 0.05
    better = all(scores[k]["interval"][1] < 0 for k in ("lineups", "lineups_undecided"))
    assert saved["used"] is (level and better and scores["lineups"]["seasons_better"] >= 13) is True
    assert [int(a) for a in saved["walk_forward_settings"]] == list(ft.ANCHORS)
    unused = {*every_step.LEFT_OUT, *every_step.NO_USE["nba"]}
    assert not any((saved["box_amounts"] | saved["settings"]).get(n) for n in unused)
    p, amounts, blend, per_inch = every_step._settled("nba")
    assert dataclasses.asdict(p) == saved["settings"]
    assert amounts == {n: v for n, v in saved["box_amounts"].items() if v}
    assert (blend, per_inch) == (saved["blend"], saved["per_inch"])
    assert per_inch["o"] == 0.0 < per_inch["d"]
    assert every_step.__doc__ is not None
    text = " ".join(every_step.__doc__.split("Fitted to next season's lineups as well")[1].split())
    for kind in ("margin", "luck_free", "side", "lineups"):
        assert _said(scores[kind]) in text


def test_the_wnba_is_rated_with_the_further_steps() -> None:
    saved = json.loads((Path(ft.__file__).parent / "result_wnba_more_steps.json").read_text(encoding="utf-8"))
    p, _, blend, per_inch = every_step._settled("wnba")
    assert dataclasses.asdict(p) == saved["settings"]
    assert blend == saved["blend"] and per_inch == {"o": 0.0, "d": 0.0}


def test_the_saved_result_of_every_step_matches_the_written_one() -> None:
    saved = json.loads((Path(ft.__file__).parent / "result_nba_every_step.json").read_text(encoding="utf-8"))
    assert [int(a) for a in saved["walk_forward_settings"]] == list(ft.ANCHORS)
    assert set(saved["worth"]) == set(every_step.WORTH) - {*every_step.MORE, *every_step.LEFT_OUT}
    assert every_step.__doc__ is not None
    text = " ".join(every_step.__doc__.split())
    for m in (saved["minus"]["plain"], saved["minus"]["optional"], saved["blend_minus_every_step"]):
        for part in (m["as_played"], m["without_luck"]):
            low, high = part["interval"]
            assert f"{part['delta_mse']:.2f} ({low:.2f} to {high:.2f}), {part['seasons_better']}" in text
    for name in ("luck_share", "tracking", "target_luck", "entry"):
        pair = [saved["worth"][name][k]["delta_mse"] for k in ("as_played", "without_luck")]
        assert f"{pair[0]:.2f} and {pair[1]:{'+' if pair[1] > 0 else ''}.2f}" in text
    # Two more are named with their ranges: one moves the error by more than the limit below without being clear, the
    # other is small but clear once the shooters' luck is out.
    for name, clear in (("line", (False, False)), ("projection_share", (False, True))):
        said = []
        for key, sure in zip(("as_played", "without_luck"), clear, strict=True):
            part = saved["worth"][name][key]
            low, high = part["interval"]
            assert (high < 0) is sure and low < 0
            said.append(f"{part['delta_mse']:.2f} ({low:.2f} to {high:.2f})")
        assert " and ".join(said) in text
    named = {"luck_share", "tracking", "target_luck", "entry", "line", "projection_share"}
    for name in set(saved["worth"]) - named:
        for part in saved["worth"][name].values():
            assert abs(part["delta_mse"]) < 0.18
            assert part["interval"][0] < 0 < part["interval"][1]


@pytest.mark.parametrize("league", ["nba", "wnba"])
def test_the_saved_result_matches_the_written_one(league: str) -> None:
    saved = json.loads((Path(ft.__file__).parent / f"result_{league}.json").read_text(encoding="utf-8"))
    assert [int(a) for a in saved["walk_forward_settings"]] == list(ft.ANCHORS)
    assert set(saved["settings"]) == set(ft.NAMES)
    assert ft.__doc__ is not None
    table = ft.__doc__
    for era in ("2008-2013", "2014-2026"):
        assert f"{saved['rmse'][era]['joint_impact']:.3f}" in table
    for name in ft.RIVALS:
        m = saved["minus"][name]
        low, high = m["interval"]
        assert f"{m['delta_mse']:.1f} ({low:.1f} to {high:.1f}), {m['seasons_better']}" in table


def test_the_faster_fall_on_offense_is_tested_and_not_used() -> None:
    """The saved verdict is the rule written in ``aging.py`` read on the saved scores, and no rating uses it."""
    saved = json.loads((Path(ft.__file__).parent / "result_nba_offense_decline.json").read_text(encoding="utf-8"))
    scores = saved["minus_margin_lineup"]

    def better(kind: str) -> bool:
        return bool(scores[kind]["interval_99_5"][1] < 0 and scores[kind]["seasons_better"] >= 13)

    pairs = (("margin", "lineups"), ("lineups", "margin"))
    rule = any(better(one) and scores[other]["interval"][0] <= 0 for one, other in pairs)
    assert saved["clears_the_bar"] is rule
    assert saved["used"] is False
    assert [int(a) for a in saved["walk_forward"]] == list(ft.ANCHORS)
    assert all(0 < v < saved["prior_sd"] for v in saved["walk_forward"].values())
    for kind in ("margin", "luck_free", "lineups", "lineups_undecided"):
        low, high = scores[kind]["interval"]
        wide_low, wide_high = scores[kind]["interval_99_5"]
        assert wide_low <= low <= scores[kind]["delta_mse"] <= high <= wide_high
    settled = [every_step._settled(league)[0] for league in ("nba", "wnba")]
    assert all(getattr(p, saved["setting"]) == 0.0 for p in (*JOINT_IMPACT_PARAMS.values(), *settled))


def _height_free(name: str) -> dict:
    return json.loads((Path(ft.__file__).parent / f"result_{name}.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize("name", ["nba_more_steps", "nba_margin_lineup", "wnba_more_steps"])
def test_a_height_free_result_reads_no_height(name: str) -> None:
    saved = _height_free(f"{name}_height_free")
    assert not any(saved["settings"][n] for n in every_step.HEIGHT_SETTINGS)
    assert not any(saved.get("per_inch", {}).values())
    assert [int(a) for a in saved["walk_forward_settings"]] == list(ft.ANCHORS)
    # The optional rating's tracking correction belongs to the box priors that read height: it is not scored here.
    assert "optional" not in json.dumps(saved)
    league = name.split("_")[0]
    unused = {*every_step.LEFT_OUT, *every_step.NO_USE[league]}
    assert not any((saved["box_amounts"] | saved["settings"]).get(n) for n in unused)


def test_the_height_free_results_match_the_written_ones() -> None:
    """The height-free lineup fit is in by the rule of the one with height, and the docstring says the files."""
    assert every_step.__doc__ is not None
    text = " ".join(every_step.__doc__.split("Height-free (")[1].split("This is development")[0].split())
    nba, wnba = (_height_free(f"{league}_more_steps_height_free")["minus"]["plain"] for league in ("nba", "wnba"))
    for plain in (nba, wnba):
        assert f"{_said(plain['as_played'])} of 19; {_said(plain['without_luck'])}." in text
    assert nba["as_played"]["interval"][1] < 0 < wnba["as_played"]["interval"][1] and "**not shown**" in text
    saved = _height_free("nba_margin_lineup_height_free")
    scores = saved["minus_every_step_with_height"]  # the key of the stage; here neither side reads height
    level = max(scores[k]["delta_mse"] for k in ("margin", "luck_free", "side")) <= 0.05
    better = all(scores[k]["interval"][1] < 0 for k in ("lineups", "lineups_undecided"))
    assert saved["used"] is (level and better and scores["lineups"]["seasons_better"] >= 13) is True
    for kind in scores:
        assert _said(scores[kind]) in text


def test_the_cost_of_leaving_height_out_is_the_written_one() -> None:
    """``height_free.py`` says what its result file holds, and no published setting is the height-free one."""
    saved = _height_free("nba_height_free")
    scores = saved["height_free_minus_height"]
    assert saved["used"] is False and saved["seasons"] == list(range(2008, 2027))
    text = " ".join((Path(ft.__file__).parent / "height_free.py").read_text(encoding="utf-8").split('"""')[1].split())
    for kind, place in (("margin", "on margins, better in"), ("lineups", "on lineups, in")):
        low, high = scores[kind]["interval"]
        assert (
            f"{scores[kind]['delta_mse']:.2f} ({low:.2f} to {high:.2f}) {place} {scores[kind]['seasons_better']}"
            in text
        )
        assert low > 0  # clearly worse at 95%
    for kind in scores:
        wide_low, wide_high = scores[kind]["interval_99_5"]
        low, high = scores[kind]["interval"]
        assert wide_low <= low <= scores[kind]["delta_mse"] <= high <= wide_high
        assert wide_low < 0 < wide_high  # "None of it is clear at 99.5%"
    assert scores["luck_free"]["interval"][0] < 0 < scores["luck_free"]["interval"][1]
    for league in ("nba", "wnba"):
        p, _, _, per_inch = every_step._settled(league)
        assert every_step.HEIGHT_FREE is False and (league == "wnba" or per_inch["d"] > 0)
        assert every_step.OWN_PRIOR is False and every_step.RESULT == ""  # neither switch is set in a test run
        assert dataclasses.asdict(p) != _height_free(f"{league}_more_steps_height_free")["settings"]
