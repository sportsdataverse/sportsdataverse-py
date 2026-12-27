"""Offline tests for the spring-football EP/WP port (T7.3 Phase 1).

League constants (Task 1.1), ``build_spring_football_pbp`` (Task 1.2), and
``enrich_spring_football_pbp`` (Task 1.3). Uses the real captured
``tests/fixtures/league_ports/{xfl,ufl}_summary*.json`` fixtures -- see
``tests/fixtures/league_ports/FEASIBILITY.md`` for the capture-verification
findings these tests encode (notably: UFL carries no ESPN play-by-play as of
this port; XFL does).
"""

from __future__ import annotations

import json
import warnings
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.football.spring_football_constants import SPRING_FOOTBALL_CONSTANTS, get_sf_constants
from sportsdataverse.football.spring_football_ep_wp import build_spring_football_pbp, enrich_spring_football_pbp
from sportsdataverse.nfl.model_vars import NFLVERSE_FRAME_CONTRACT

# XFL / UFL frames lack the xYAC and 4th-down inputs, and enrich_spring_football_pbp keeps that warning
# on purpose; tests/football/test_spring_football_shims.py asserts it.
pytestmark = pytest.mark.filterwarnings(r"ignore:enrich_nfl_pbp\x3a skipping:RuntimeWarning")

FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "league_ports"


def _load_fixture(name: str) -> dict:
    with open(FIXTURE_DIR / name, encoding="utf-8") as f:
        return json.load(f)


def _xfl_summary() -> dict:
    return _load_fixture("xfl_summary.json")


def _ufl_summary() -> dict:
    return _load_fixture("ufl_summary.json")


# ---------------------------------------------------------------------------
# Task 1.1 -- league constants
# ---------------------------------------------------------------------------


def test_sf_constants_resolve_all_leagues():
    for league in ("ufl", "xfl", "cfl"):
        c = get_sf_constants(league)
        assert c.league == league


def test_sf_constants_downs():
    assert get_sf_constants("ufl").downs == 4
    assert get_sf_constants("xfl").downs == 4
    assert get_sf_constants("cfl").downs == 3


def test_sf_constants_no_pat_kick_ufl_xfl():
    # XFL never kicked a PAT; the UFL did not either until the 33-yard kick returned in 2026
    # (rules/ufl.yaml#ufl-2026-kick-pat-four-point-fg).
    assert get_sf_constants("xfl").pat_kick is False
    assert get_sf_constants("ufl", season=2024).pat_kick is False
    assert get_sf_constants("ufl", season=2025).pat_kick is False
    assert get_sf_constants("ufl", season=2026).pat_kick is True
    assert get_sf_constants("ufl").pat_kick is True


def test_sf_constants_season_overrides_resolve_eras():
    # rules/ufl.yaml ufl-2024-inaugural-ruleset / ufl-2025-kickoff-from-30-two-touchback-spots / ufl-2026-*
    ufl24, ufl25, ufl26 = (get_sf_constants("ufl", season=s) for s in (2024, 2025, 2026))
    assert (ufl24.kickoff_spot, ufl24.touchback_yardline, ufl24.touchback_yardline_landing_zone) == (20, 75, None)
    assert (ufl25.kickoff_spot, ufl25.touchback_yardline, ufl25.touchback_yardline_landing_zone) == (30, 65, 80)
    assert (ufl26.kickoff_spot, ufl26.touchback_yardline, ufl26.conversion_spots) == (30, 60, {1: 15, 2: 2, 3: 8})
    key = lambda c: (c.kickoff_spot, c.touchback_yardline, c.pat_kick, c.conversion_spots)  # noqa: E731
    assert key(get_sf_constants("ufl", season=2030)) == key(ufl26)
    assert key(get_sf_constants("ufl", season=2020)) == key(ufl24)  # before the first override -> first era
    # rules/cfl.yaml cfl-2015-convert-distances / cfl-2027-field-shortened-to-100-yards
    assert get_sf_constants("cfl", season=2014).conversion_spots == {1: 5, 2: 5}
    assert get_sf_constants("cfl", season=2015).conversion_spots == {1: 25, 2: 3}
    assert get_sf_constants("cfl", season=2026).field_length == 110
    assert get_sf_constants("cfl", season=2027).field_length == 100
    # untouched fields survive dataclasses.replace
    assert get_sf_constants("xfl", season=2020).ep_point_values.shape == (7,)
    assert key(get_sf_constants("nfl_parity", season=2019)) == key(get_sf_constants("nfl_parity"))


def test_sf_constants_ep_point_values_shape():
    for league in SPRING_FOOTBALL_CONSTANTS:
        assert get_sf_constants(league).ep_point_values.shape == (7,)


def test_sf_constants_unknown_league_raises():
    with pytest.raises(ValueError):
        get_sf_constants("nfl")
    with pytest.raises(ValueError):
        get_sf_constants("usfl")


# ---------------------------------------------------------------------------
# Task 1.2 -- build_spring_football_pbp
# ---------------------------------------------------------------------------


def test_build_xfl_pbp_contract():
    # XFL 2023 summaries DO carry `drives.previous[].plays[]` -- the real-data
    # contract fixture (see FEASIBILITY.md).
    out = build_spring_football_pbp(_xfl_summary(), league="xfl")
    assert out.height > 0
    assert set(NFLVERSE_FRAME_CONTRACT).issubset(set(out.columns))
    assert out.schema["game_id"] == pl.Utf8
    assert out.schema["play_id"] == pl.Utf8
    assert set(out["down"].drop_nulls().unique().to_list()).issubset({1, 2, 3, 4})


def test_build_xfl_pbp_scores_and_teams_are_consistent():
    out = build_spring_football_pbp(_xfl_summary(), league="xfl")
    real = out.filter(pl.col("posteam").is_not_null())
    # posteam/defteam are always the two distinct competitors.
    assert real.filter(pl.col("posteam") == pl.col("defteam")).height == 0
    # score_differential == posteam_score - defteam_score by construction.
    assert real.filter(pl.col("score_differential") != (pl.col("posteam_score") - pl.col("defteam_score"))).height == 0
    # scores are non-negative and monotonically non-decreasing within a game.
    assert real["posteam_score"].min() >= 0
    assert real["defteam_score"].min() >= 0


def test_build_ufl_pbp_returns_empty_contract_frame():
    # Capture finding (Task 0.1 / 1.2): ESPN carries no drives for UFL as of
    # this port (verified across every completed 2024 + 2025 game). A
    # zero-row, contract-shaped frame is the correct, honest output on
    # today's real data -- not a stub.
    out = build_spring_football_pbp(_ufl_summary(), league="ufl")
    assert out.height == 0
    assert set(NFLVERSE_FRAME_CONTRACT).issubset(set(out.columns))


def test_build_empty_payload_returns_schema():
    out = build_spring_football_pbp({}, league="xfl")
    assert out.height == 0
    assert set(NFLVERSE_FRAME_CONTRACT).issubset(set(out.columns))


def test_build_unknown_league_raises():
    with pytest.raises(ValueError):
        build_spring_football_pbp({}, league="usfl")


# ---------------------------------------------------------------------------
# Task 1.3 -- enrich_spring_football_pbp
# ---------------------------------------------------------------------------


def test_enrich_xfl_pbp_produces_model_columns():
    pbp = build_spring_football_pbp(_xfl_summary(), league="xfl")
    out = enrich_spring_football_pbp(pbp, league="xfl")
    for col in ("ep", "epa", "wp", "wpa", "vegas_wp"):
        assert col in out.columns
        assert out[col].drop_nulls().len() > 0
    assert out.select(pl.col("epa").drop_nulls().is_finite().all()).item()
    assert out.select(pl.col("wp").drop_nulls().is_between(0.0, 1.0).all()).item()


def test_enrich_return_as_pandas():
    import pandas as pd

    pbp = build_spring_football_pbp(_xfl_summary(), league="xfl")
    out = enrich_spring_football_pbp(pbp, league="xfl", return_as_pandas=True)
    assert isinstance(out, pd.DataFrame)


def test_enrich_empty_frame_passthrough():
    pbp = build_spring_football_pbp({}, league="xfl")
    out = enrich_spring_football_pbp(pbp, league="xfl")
    assert out.height == 0


def test_enrich_unknown_league_raises():
    pbp = build_spring_football_pbp(_xfl_summary(), league="xfl")
    with pytest.raises(ValueError):
        enrich_spring_football_pbp(pbp, league="usfl")


def test_spring_enrichment_output_contract():
    """Pin which enrich outputs spring football actually populates.

    The docstring used to promise ``cp``/``cpoe``/xYAC; all three come back
    100% null, and cp/cpoe do so with no warning at all. The cause is upstream:
    the builder emits ``air_yards`` and ``spread_line`` as all-null (no
    air-yards charting, no betting market), so the CP and xYAC air-yards models
    and the fourth-down surface have nothing to score.

    This asserts the real contract in both directions. If the builder ever
    gains genuine air yards, the "always null" half starts failing -- which is
    the point: the docs claim these are structurally empty, and that claim
    should not outlive the reason for it.
    """
    pbp = build_spring_football_pbp(_load_fixture("xfl_summary.json"), league="xfl")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        out = enrich_spring_football_pbp(pbp, league="xfl")

    assert out.height > 0

    # The inputs whose absence causes everything below.
    for col in ("air_yards", "spread_line"):
        assert out[col].drop_nulls().len() == 0, f"{col} gained values — update the Returns note"

    # Scored: EP/WP derive from down/distance/yardline/clock/score, all of which
    # the builder does produce. Guard on a share, not an exact count, so a
    # re-captured fixture does not turn a working pipeline red.
    for col in ("ep", "epa", "wp", "wpa", "vegas_wp"):
        filled = out[col].drop_nulls().len()
        assert filled >= 0.9 * out.height, f"{col} only {filled}/{out.height} populated"

    # Structurally empty for these leagues — see the function's Returns note.
    for col in ("cp", "cpoe", "xyac_epa", "first_down_prob", "go_boost"):
        assert out[col].drop_nulls().len() == 0, (
            f"{col} is now populated for spring football — the Returns note in "
            "enrich_spring_football_pbp says it cannot be, so one of them is wrong"
        )


def test_enrich_xfl_scores_kickoffs_at_the_xfl_touchback_spot():
    """The league-season touchback spot is threaded into the EP feature substitution.

    rules/xfl.yaml xfl-2020-inaugural-ruleset: XFL touchbacks come out to the
    35 (``yardline_100`` 65), the NFL's 2023 spot is the 25 (75).  On the real
    2023 XFL fixture the seven kickoff rows must therefore score a different
    ``ep`` through the port than through the plain NFL path, and the same
    ``ep`` as the NFL path told to use 65 -- proving the override is the only
    thing that moved.  Non-kickoff rows are identical.
    """
    from sportsdataverse.nfl.ep_wp import enrich_nfl_pbp

    pbp = build_spring_football_pbp(_load_fixture("xfl_summary.json"), league="xfl")
    assert get_sf_constants("xfl", season=int(pbp["season"][0])).touchback_yardline == 65
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        via_port = enrich_spring_football_pbp(pbp, league="xfl")
        nfl_path = enrich_nfl_pbp(pbp)
        nfl_at_65 = enrich_nfl_pbp(pbp, touchback_yardline=65)

    ko = pl.col("kickoff_attempt") == 1
    port_ko, nfl_ko, at65_ko = (d.filter(ko)["ep"] for d in (via_port, nfl_path, nfl_at_65))
    assert port_ko.len() >= 5
    assert bool(((port_ko - nfl_ko).abs() > 1e-6).all()), "the XFL spot did not move kickoff ep"
    assert bool(((port_ko - at65_ko).abs() < 1e-9).all())
    scrimmage = pl.col("down").is_not_null()
    a, b = via_port.filter(scrimmage)["ep"], nfl_at_65.filter(scrimmage)["ep"]
    assert bool(((a.fill_null(-99.0) - b.fill_null(-99.0)).abs() < 1e-9).all())


# ---------------------------------------------------------------------------
# W-M8 / supp-004 -- CFL is refused, not scored with the NFL boosters
# ---------------------------------------------------------------------------


def test_build_cfl_refused():
    """No CFL pipeline ships: the builder raises instead of emitting a frame the NFL boosters would score."""
    with pytest.raises(ValueError, match=r"league='cfl' is not supported: no CFL EP/WP pipeline ships"):
        build_spring_football_pbp(_xfl_summary(), league="cfl")


def test_enrich_cfl_refused():
    """A frame relabelled CFL is refused: CFL yardline_100 reaches 110, outside the boosters' 1-99 support."""
    pbp = build_spring_football_pbp(_xfl_summary(), league="xfl")
    assert pbp.height > 0
    with pytest.raises(ValueError, match=r"league='cfl' is not supported: no CFL EP/WP pipeline ships"):
        enrich_spring_football_pbp(pbp, league="cfl")


# ---------------------------------------------------------------------------
# Overtime is a shootout (rule ids xfl-2020-overtime-five-round-shootout, xfl-2023-relaunch-ruleset)
# ---------------------------------------------------------------------------

_STL, _VGS, _HOU, _SA, _DC, _ARL = "112651", "126747", "112648", "126746", "112646", "112647"

#: Each 2023 overtime game's attempts as ESPN's play texts and scores tell them: (team, points, play type).
#: ESPN has one of the attempts of 401517784 (Houston 17, San Antonio 15) and all of the other two games'.
_OVERTIME_ATTEMPTS = {
    "401517782": [(_VGS, 0, "pass"), (_STL, 2, "pass"), (_VGS, 0, "pass"), (_STL, 2, "run")],
    "401517784": [(_HOU, 2, "pass")],
    "401517788": [(_ARL, 0, "pass"), (_DC, 0, "pass"), (_ARL, 0, "pass"), (_DC, 2, "pass"), (_ARL, 0, "pass")],
}


@pytest.fixture(params=sorted(_OVERTIME_ATTEMPTS))
def overtime_game(request) -> tuple[str, dict, pl.DataFrame]:
    summary = _load_fixture(f"xfl_overtime_{request.param}.json")
    return request.param, summary, build_spring_football_pbp(summary, league="xfl")


def test_overtime_comes_after_regulation(overtime_game):
    """ESPN files attempts of two of the games under drive 1, ahead of the opening kickoff.

    Sorted by drive, those games opened with the final score on the board (21-17 and 15-17) and ended
    with the score ESPN's end-of-game row carries.
    """
    _, summary, out = overtime_game
    assert out["qtr"].is_sorted()
    assert out["qtr"].max() == 5
    assert out.select("posteam_score", "defteam_score").row(0) == (0, 0)
    final = {c["id"]: int(c["score"]) for c in summary["header"]["competitions"][0]["competitors"]}
    last = out.row(-1, named=True)
    assert {last["posteam"]: last["posteam_score"], last["defteam"]: last["defteam_score"]} == final


def _attempts(out: pl.DataFrame) -> list[tuple[str, int, str]]:
    """``(team, points, play type)`` of each overtime attempt, the points from the next row's score."""
    home = pl.when(pl.col("home") == 1).then(pl.col("posteam_score")).otherwise(pl.col("defteam_score"))
    away = pl.when(pl.col("home") == 1).then(pl.col("defteam_score")).otherwise(pl.col("posteam_score"))
    after = pl.when(pl.col("home") == 1).then(home.shift(-1)).otherwise(away.shift(-1))
    rows = out.with_columns(points=after - pl.col("posteam_score")).filter(pl.col("overtime_attempt") == 1)
    return rows.select("posteam", "points", "play_type").rows()


def test_overtime_attempts_carry_their_team_and_points(overtime_game):
    event_id, _, out = overtime_game
    assert _attempts(out) == _OVERTIME_ATTEMPTS[event_id]
    attempts = out.filter(pl.col("overtime_attempt") == 1)
    assert attempts.filter(pl.col("posteam") == pl.col("defteam")).height == 0
    assert attempts["defteam"].null_count() == 0


def test_overtime_attempts_are_untimed_snaps_from_the_five(overtime_game):
    _, _, out = overtime_game
    attempts = out.filter(pl.col("overtime_attempt") == 1)
    assert out.filter((pl.col("overtime_attempt") == 1) & (pl.col("qtr") <= 4)).height == 0
    assert attempts["yardline_100"].unique().to_list() == [get_sf_constants("xfl", season=2023).overtime_spot] == [5]
    assert attempts["down"].null_count() == attempts.height
    assert set(attempts["game_half"]) == {"OT"}
    assert set(attempts["game_seconds_remaining"]) | set(attempts["half_seconds_remaining"]) == {0.0}


@pytest.mark.parametrize("event_id", ["401517782", "401517788"])
def test_overtime_games_end_under_the_three_round_rule(event_id):
    """Both games ESPN has every attempt of ended once three rounds decided them; five would have gone on."""

    def decided(rounds: int, attempts: list[tuple[str, int, str]]) -> bool:
        teams = {team for team, _, _ in attempts}
        points = {t: sum(p for team, p, _ in attempts if team == t) for t in teams}
        could = {t: points[t] + 2 * (rounds - sum(team == t for team, _, _ in attempts)) for t in teams}
        return any(points[a] > could[b] for a in teams for b in teams - {a})

    attempts = _attempts(build_spring_football_pbp(_load_fixture(f"xfl_overtime_{event_id}.json"), league="xfl"))
    assert get_sf_constants("xfl", season=2020).overtime_rounds == 5
    rounds = get_sf_constants("xfl", season=2023).overtime_rounds
    assert rounds == 3
    assert decided(rounds, attempts)
    assert not decided(rounds, attempts[:-1])
    assert not decided(5, attempts)


def test_overtime_is_not_scored_with_nfl_models(overtime_game):
    _, _, pbp = overtime_game
    out = enrich_spring_football_pbp(pbp, league="xfl")
    overtime = out.filter(pl.col("qtr") > 4)
    for col in ("ep", "epa", "wp", "wpa", "vegas_wp"):
        assert overtime[col].null_count() == overtime.height, col
    # a tied fourth quarter ends with the points it made, as an NFL half does
    last = out.filter(pl.col("qtr") == 4).row(-1, named=True)
    assert last["epa"] == pytest.approx(-last["ep"])


# ---------------------------------------------------------------------------
# Scores reach EPA
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name",
    [
        "xfl_summary.json",
        "xfl_summary_2.json",
        "xfl_summary_3.json",
        *(f"xfl_overtime_{e}.json" for e in _OVERTIME_ATTEMPTS),
    ],
)
def test_scoring_plays_earn_their_points(name):
    """A touchdown is worth 7, a field goal 3, and the results add up to the final score.

    Without the result columns every score was valued as the opponent's next possession: the 13 touchdown
    passes of 401517780, 401517746, 401517747 and 401517788 averaged -5.5 EPA.
    """
    summary = _load_fixture(name)
    out = enrich_spring_football_pbp(build_spring_football_pbp(summary, league="xfl"), league="xfl")

    touchdowns = out.filter(pl.col("td_team").is_not_null())
    worth = pl.when(pl.col("td_team") == pl.col("posteam")).then(7.0).otherwise(-7.0)
    assert touchdowns.select((pl.col("epa") - (worth - pl.col("ep"))).abs().max()).item() < 1e-9
    kicks = out.filter(pl.col("field_goal_result") == "made")
    assert kicks.height == 0 or kicks.select((pl.col("epa") - (3.0 - pl.col("ep"))).abs().max()).item() < 1e-9

    for team in summary["header"]["competitions"][0]["competitors"]:
        tds = touchdowns.filter(pl.col("td_team") == team["id"]).height
        fgs = kicks.filter(pl.col("posteam") == team["id"]).height
        tries = out.filter((pl.col("overtime_attempt") == 1) & (pl.col("posteam") == team["id"])).height
        conversions = int(team["score"]) - 6 * tds - 3 * fgs
        assert 0 <= conversions <= 3 * tds + 2 * tries, team["id"]


def test_the_first_half_ends_with_the_points_it_made():
    """The last play before halftime earns ``0 - ep``, also where ESPN puts an "End of Half" row after it.

    That row hid the half's end in seven of the 31 games ESPN has plays for: the last rush of
    401517751 got +1.88 EPA for a possession the other team started in the third quarter.
    """
    summary = _load_fixture("xfl_end_of_half_401517751.json")
    assert any(p["type"]["text"] == "End of Half" for d in summary["drives"]["previous"] for p in d["plays"])
    out = enrich_spring_football_pbp(build_spring_football_pbp(summary, league="xfl"), league="xfl")
    last = out.filter(pl.col("qtr") == 2).row(-1, named=True)
    assert last["play_type"] == "run"
    assert last["epa"] == pytest.approx(-last["ep"])


def test_a_late_try_does_not_make_its_kickoff_a_score():
    """ESPN posts some conversions on the kickoff after them, one each in 401517780 and 401517747."""
    for name in ("xfl_summary.json", "xfl_summary_2.json"):
        out = build_spring_football_pbp(_load_fixture(name), league="xfl")
        assert (
            out.filter((pl.col("play_type") == "kickoff") & (pl.col("sp") == 1) & pl.col("td_team").is_null()).height
            == 0
        )


def test_build_without_periods_does_not_raise():
    summary = _load_fixture("xfl_overtime_401517788.json")
    for drive in summary["drives"]["previous"]:
        for play in drive["plays"]:
            play.pop("period")
    assert build_spring_football_pbp(summary, league="xfl").height == 165
