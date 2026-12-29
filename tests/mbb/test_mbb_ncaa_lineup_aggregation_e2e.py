"""End-to-end payoff proof (Task 10): a real committed NCAA game HTML page
driven through the full pipeline -- parse -> lineup stints -> enrich ->
:func:`~sportsdataverse.mbb.mbb_ncaa_lineup_aggregation.lineup_stats_buckets`
-> :func:`~sportsdataverse.mbb.mbb_lineup_stats.calculate_aggregated_lineup_stats`
-> :func:`~sportsdataverse.mbb.mbb_rapm.build_player_context`.

Game: contest 5722355 (South Carolina 92-60 Coppin St., 2024-11-14),
``tests/fixtures/ncaa/bigballr/html/pbp_5722355.html`` +
``individual_stats_5722355.html``. Chosen over ``pbp_1613299`` /
``pbp_6479639`` per the task brief (those carry a technical/flagrant); this
is a "clean" blowout game. Although captured for the WBB surface, the
underlying parser is a shared core -- ``sportsdataverse.wbb.wbb_ncaa_pbp_parser``
is a verified identity re-export of ``sportsdataverse.mbb.mbb_ncaa_pbp_parser``
(see ``tests/wbb/test_wbb_ncaa_pbp_parser.py``), so this fixture exercises
the exact same MBB code under test.

The parse/enrich call sequence (``get_box_lineup`` then ``create_lineup_data``)
is copied verbatim from
``tests/mbb/test_mbb_ncaa_v1_live.py::test_create_lineup_data_v1_end_to_end``
-- ``create_lineup_data`` internally chains ``enrich_lineup`` as step 4 of its
5a-5d pipeline (see its docstring), so the returned lineup events are already
enriched.
"""

from __future__ import annotations

from dataclasses import replace
from itertools import product
from pathlib import Path

import pytest

from sportsdataverse.mbb import mbb_ncaa_lineup_aggregation as agg
from sportsdataverse.mbb import mbb_ncaa_lineup_enrich as enrich
from sportsdataverse.mbb.mbb_lineup_stats import (
    calculate_aggregated_lineup_stats,
    complete_weighted_avg,
    lineup_to_team_report,
    weighted_avg,
)
from sportsdataverse.mbb.mbb_luck import calc_off_team_luck_adj
from sportsdataverse.mbb.mbb_ncaa_boxscore_parser import get_box_lineup
from sportsdataverse.mbb.mbb_ncaa_data_quality import ParseError
from sportsdataverse.mbb.mbb_ncaa_lineup_enrich import create_player_events
from sportsdataverse.mbb.mbb_ncaa_models import Direction, LineupEvent, PossessionEvent, TeamId
from sportsdataverse.mbb.mbb_ncaa_pbp_parser import create_lineup_data
from sportsdataverse.mbb.mbb_ratings import build_o_rtg
from sportsdataverse.mbb.mbb_rapm import (
    DEFAULT_RAPM_CONFIG,
    build_player_context,
    calc_player_weights,
    pick_ridge_regression,
)

_FIX = Path(__file__).resolve().parents[1] / "fixtures" / "ncaa" / "bigballr" / "html"
_PBP_HTML = (_FIX / "pbp_5722355.html").read_text(encoding="utf-8")
_BOX_HTML = (_FIX / "individual_stats_5722355.html").read_text(encoding="utf-8")

_TEAM = "South Carolina"


def _load_and_enrich_one_game() -> list[LineupEvent]:
    """Parse -> lineup-stint -> enrich, via the exact call sequence copied
    from ``test_create_lineup_data_v1_end_to_end`` (``format_version=1``, the
    2018+ layout -- this is a 2024-11-14 capture)."""
    box_lineup = get_box_lineup("individual_stats_5722355.html", _BOX_HTML, TeamId(_TEAM), format_version=1)
    assert not isinstance(box_lineup, list), box_lineup  # not list[ParseError]

    result = create_lineup_data("pbp_5722355.html", _PBP_HTML, box_lineup, format_version=1)
    assert not isinstance(result, list) or not any(isinstance(e, ParseError) for e in result), result
    lineup_events, _bad_lineup_events = result
    return lineup_events


def test_shot_clocks_stay_paired_with_the_original_shooters() -> None:
    """Use the same game's SVG shot map, including the final sub-second precision."""
    from sportsdataverse.mbb.mbb_ncaa_shot_parser import create_shot_event_data
    from sportsdataverse.mbb.mbb_shots_adapter import shot_events_to_frame

    box = get_box_lineup("individual_stats_5722355.html", _BOX_HTML, TeamId(_TEAM), format_version=1)
    assert not isinstance(box, list)
    name = "box_5722355.html"
    shots = create_shot_event_data(name, (_FIX / name).read_text(encoding="utf-8"), box)
    assert len(shots) == 129
    frame = shot_events_to_frame(shots, season=2025, league="womens")
    assert frame.group_by("period").len().sort("period").rows() == [(1, 31), (2, 35), (3, 30), (4, 33)]
    clocks = frame.select("period", "sec_left", "shooter_id")
    assert clocks.row(0) == (1, 590.0, "ChKitts")
    assert clocks.row(-1) == (4, 8.4, "AnJones")
    assert shot_events_to_frame(shots[-1:], season=2025, league="womens").equals(frame.tail(1))


def test_same_clock_free_throws_stay_with_the_fouled_lineup() -> None:
    """Game 5722355, Q1 03:48. Hall leaves for McDaniel at the foul's score."""
    stints = _load_and_enrich_one_game()
    before, after = stints[2:4]
    assert before.lineup_id.value == "BrHall_JoEdwards_MaDauda_MiFulwiley_TePaopao"
    assert after.lineup_id.value == "JoEdwards_MaDauda_MaMcdaniel_MiFulwiley_TePaopao"
    assert before.end_min == after.start_min == 6.2
    assert before.team_stats.num_possessions == before.opponent_stats.num_possessions == 3
    assert [ev.team for ev in before.raw_game_events if ev.min == before.end_min and ev.team] == [
        "03:48:00,8-10,MiLaysia Fulwiley, foulon",
        "03:48:00,8-10,Team, rebound offensivedeadball",
        "03:48:00,8-10,MiLaysia Fulwiley, freethrow 1of2 missed",
        "03:48:00,8-11,MiLaysia Fulwiley, freethrow 2of2 made",
    ]


def test_real_game_buckets_feed_aggregation_and_rapm() -> None:
    events = _load_and_enrich_one_game()
    assert len(events) > 0

    buckets = agg.lineup_stats_buckets(events)
    assert len(buckets) > 0

    # CORE: stage-2 (aggregation-module) buckets feed stage-3
    # (mbb_lineup_stats) without error, on real data.
    agg_team = calculate_aggregated_lineup_stats(buckets)
    assert agg_team["off_poss"]["value"] > 0

    # RAPM smoke: build_player_context must RUN on the real buckets. No real
    # D1 per-player baselines exist for this fixture's roster (same
    # external-data gap class as adj_ppp), so players_baseline/stats_averages
    # are passed empty -- build_priors' fallback-to-default-prior path
    # (get_val(...) or 0.0) makes this a legitimate run, not a fabrication.
    on_off_report = lineup_to_team_report({"lineups": buckets, "error_code": None})
    ctx = build_player_context(
        on_off_report.get("players") or [],
        buckets,
        {},
        {},
        100.0,
        "value",
        DEFAULT_RAPM_CONFIG,
    )
    assert ctx is not None
    assert ctx["team_info"]["off_poss"]["value"] > 0


def test_rapm_uses_each_sides_captured_possessions() -> None:
    """The zero-unbias solve must recover court time from both unequal lineup matrices."""
    buckets = agg.lineup_stats_buckets(_load_and_enrich_one_game())
    players = lineup_to_team_report({"lineups": buckets, "error_code": None})["players"]
    config = {**DEFAULT_RAPM_CONFIG, "removal_pct": 0.30}
    ctx = build_player_context(players, buckets, {}, {}, 100.0, "value", config)
    assert ctx["unbias_weight"] == 0 and ctx["num_players"] == 8
    by_player = {player["playerId"]: player["on"] for player in players}
    assert ctx["player_to_col"] == {pid: i for i, pid in enumerate(ctx["col_to_player"])}
    assert set(ctx["removed_players"]) == by_player.keys() - ctx["player_to_col"].keys()
    for pid, (fraction, _, baseline) in ctx["removed_players"].items():
        totals = by_player[pid]
        assert baseline["off_poss"] == totals["off_poss"]
        assert baseline["def_poss"] == totals["def_poss"]
        assert fraction == pytest.approx((totals["off_poss"]["value"] + totals["def_poss"]["value"]) / 135)
    off, defense = calc_player_weights(ctx)
    assert (off.shape, defense.shape) == ((18, 8), (19, 8))
    offense_result, defense_result = pick_ridge_regression(off, defense, ctx, None, False)
    # The diagnostic search also visits three lower penalties on each side.
    # They must not replace the selected fit on this captured game.
    diag_off, diag_def = pick_ridge_regression(off, defense, ctx, None, True)
    for short, full, attempts in ((offense_result, diag_off, 16), (defense_result, diag_def, 15)):
        assert len(full["prev_attempts"]) == attempts
        assert short["prev_attempts"] == full["prev_attempts"][3:]
        assert short["ridge_lambda"] == full["ridge_lambda"]
        assert short["rapm_adj_ppp"] == full["rapm_adj_ppp"]
    for key, total, result in (("off_poss", 67, offense_result), ("def_poss", 68, defense_result)):
        expected = [by_player[pid][key]["value"] / total for pid in ctx["col_to_player"]]
        assert result["player_poss_pcts"] == pytest.approx(expected)


def test_rapm_excludes_whole_lineups_without_a_retained_player() -> None:
    """At a 69% cutoff only Fulwiley remains. Aggregate exactly her on-court possessions."""
    buckets = agg.lineup_stats_buckets(_load_and_enrich_one_game())
    players = lineup_to_team_report({"lineups": buckets, "error_code": None})["players"]
    config = {**DEFAULT_RAPM_CONFIG, "removal_pct": 0.69}
    ctx = build_player_context(players, buckets, {}, {}, 100.0, "value", config)
    assert ctx["col_to_player"] == ["Fulwiley, MiLaysia"]
    assert sum(bool(row.get("rapmRemove")) for row in buckets) == 6
    for key in ("off_poss", "def_poss"):
        assert ctx["team_info"][key]["value"] == 49


def _rating_buckets(event: LineupEvent, box: LineupEvent) -> tuple[dict, dict]:
    team = agg.lineup_stats_bucket(event)
    # The player bucket carries the on-court team totals under team_*.
    shared = {f"team_{k}": v for k, v in team.items() if k.startswith("total_off_")}
    shared["oppo_total_def_drb"] = team["total_def_drb"]
    roster = {
        row.player.code: {
            **agg.lineup_stats_bucket(replace(event, team_stats=row.player_stats)),
            **shared,
        }
        for row in create_player_events(event, box)
    }
    return team, roster


def test_offensive_credit_on_the_short_stints() -> None:
    """A zero-shot stint can still earn free-throw credit. A player with no usage has no rating."""
    box = get_box_lineup("individual_stats_5722355.html", _BOX_HTML, TeamId(_TEAM), format_version=1)
    assert not isinstance(box, list)
    events = _load_and_enrich_one_game()
    for index, seconds, cases in (
        (8, 39, {"ChKitts": (0, 0, None), "MaDauda": (1, 1, {"value": 50})}),
        (20, 56, {"BrHall": (0, 2, {"value": 200}), "MiFulwiley": (1, 0, {"value": 0})}),
    ):
        event = events[index]
        assert event.duration_mins * 60 == pytest.approx(seconds)
        team, roster = _rating_buckets(event, box)
        for code, (attempts, ftm, expected) in cases.items():
            rating, _, _, _, diag = build_o_rtg(roster[code], roster, team, 100.0, True, False)
            assert rating == expected
            assert (diag["rawFga"], diag["rawFtm"], diag["ptsProd"]) == (attempts, ftm, ftm)
            assert (diag["fgPart"], diag["astPart"], diag["ppFg"], diag["ppAssist"]) == (0, 0, 0, 0)


def test_ordered_event_trace(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin all event kinds, fields and order from the pre-extraction NCAA game replay."""
    from dataclasses import asdict
    import hashlib
    import json

    from sportsdataverse.mbb import mbb_ncaa_stints as stints

    original = stints.reorder_and_reverse
    traces = []

    def capture(events):
        ordered = original(events)
        traces.append([[type(event).__name__, asdict(event)] for event in ordered])
        return ordered

    monkeypatch.setattr(stints, "reorder_and_reverse", capture)
    events = _load_and_enrich_one_game()
    assert len(events) == 23
    assert len(agg.lineup_stats_buckets(events)) == 19
    assert sum(map(len, traces)) == 498
    payload = json.dumps(traces, sort_keys=True, default=str).encode()
    assert hashlib.sha256(payload).hexdigest() == "753961438bd5e27ca196ec1a841a0f20ec8e1755f1a52a1b174278ac0149c309"


def test_captured_first_play_and_transition_rules() -> None:
    """Game 5722355 has substitutions between free throws and a turnover listed before a second chance."""
    stints = _load_and_enrich_one_game()
    parser = PossessionEvent(Direction.TEAM)

    def clumps_at(index: int, clock: str):
        raw = [enrich.ensure_ev_uniqueness(c) for c in enrich.lineup_as_raw_clumps(stints[index])]
        clumps = list(enrich.concurrent_event_handler(raw))
        pos = next(i for i, c in enumerate(clumps) if c.evs[0].info.startswith(clock))
        return clumps[pos], clumps[:pos][::-1]

    foul, previous = clumps_at(2, "03:48:00,8-10,")
    transition, tag = enrich.is_transition(foul, previous, parser, player_version=False)
    assert tag == "1a.a"
    offense = [ev for ev in foul.evs if enrich._is_off_ev(ev, parser)]
    pair, descriptions, context = enrich._get_first_off_ev_set(
        foul, parser, offense, allow_tos=False, skip_2nd_chance=True
    )
    assert context == "(free throws)"
    assert descriptions == [
        "03:48:00,8-10,MiLaysia Fulwiley, freethrow 1of2 missed",
        "03:48:00,8-11,MiLaysia Fulwiley, freethrow 2of2 made",
    ]
    assert all(transition(ev, is_scramble=False) for ev in pair)
    assert not any(transition(ev, is_scramble=True) for ev in pair)

    rebound, _ = clumps_at(10, "05:39:00,20-31,")
    offense = [ev for ev in rebound.evs if enrich._is_off_ev(ev, parser)]
    # Relax the second-chance filter before allowing a turnover as the first play.
    _, first, _ = enrich._get_first_off_ev_set(rebound, parser, offense, allow_tos=False, skip_2nd_chance=True)
    assert first == ["05:39:00,20-31,Bree Hall, 2pt jumpshot 2ndchance;pointsinthepaint; missed"]
    _, first, _ = enrich._get_first_off_ev_set(rebound, parser, offense, allow_tos=True, skip_2nd_chance=True)
    assert first == ["05:39:00,20-31,Sania Feagin, turnover lostball"]


@pytest.mark.parametrize("regression", [0.0, 25.0])
def test_lineup_weights_preserve_attempt_and_possession_denominators(regression: float) -> None:
    """Game 5722355 has 67 offensive possessions, 65 field goals attempted and 41 two-point attempts."""
    totals = {}
    for bucket in agg.lineup_stats_buckets(_load_and_enrich_one_game()):
        weighted_avg(totals, bucket)

    assert totals["off_2p"]["value"] == pytest.approx(23)
    assert totals["off_ftr"]["value"] == pytest.approx(18)
    complete_weighted_avg(totals, regress_diffs=regression)
    extra_attempts = 0.8 * regression
    assert totals["off_2p"]["value"] == pytest.approx(23 / (41 + extra_attempts * 2 / 3))
    assert totals["off_ppp"]["value"] == pytest.approx(9000 / (67 + regression))
    assert totals["off_ftr"]["value"] == pytest.approx(18 / (65 + extra_attempts))
    assert totals["def_ftr"]["value"] == pytest.approx(7 / (60 + extra_attempts))


def test_captured_zero_attempts_against_rating_utils() -> None:
    """Replay RatingUtils.buildORtg @ 0252725, including the pre-tip, zero-minute box."""
    import hashlib
    import json
    import math

    box = get_box_lineup("individual_stats_5722355.html", _BOX_HTML, TeamId(_TEAM), format_version=1)
    assert not isinstance(box, list)
    assert box.duration_mins == 0
    results = []
    undefined_rates = 0
    for event in [*_load_and_enrich_one_game(), box]:
        team, roster = _rating_buckets(event, box)
        for player in roster.values():
            for override, diags in product((False, True), (True, False)):
                result = build_o_rtg(player, roster, team, 100.0, diags, override)
                if diags and player["team_total_off_fta"]["value"] == 0:
                    assert math.isnan(result[4]["teamProbFtHitOnePlus"])
                    undefined_rates += 1
                results.append(result)

    # Node JSON replacer maps undefined to null and NaN to "NaN". Canonicalize
    # integral JS numbers and signed zeros before hashing the complete tuples.
    def canonical(value):
        if isinstance(value, (list, tuple)):
            return [canonical(v) for v in value]
        if isinstance(value, dict):
            return {key: canonical(v) for key, v in value.items()}
        if isinstance(value, (float, int)):
            if math.isnan(value):
                return "NaN"
            return float(value) if value else 0.0
        return value

    assert (len(results), undefined_rates) == (508, 174)
    payload = json.dumps(canonical(results), sort_keys=True, allow_nan=False).encode()
    assert hashlib.sha256(payload).hexdigest() == "7d77c1dca9bf4a441a05c4104f089021ee74fb523f9d4afd2cd430d03aea40b7"


def test_shooting_and_usage_follow_the_captured_stint_denominators() -> None:
    """Cover lineups with no threes and players with no offensive possessions."""
    box = get_box_lineup("individual_stats_5722355.html", _BOX_HTML, TeamId(_TEAM), format_version=1)
    assert not isinstance(box, list)
    events = _load_and_enrich_one_game()
    baseline = calculate_aggregated_lineup_stats(agg.lineup_stats_buckets(events))
    attempts = no_usage = 0
    for event in events:
        team, roster = _rating_buckets(event, box)
        players = [{**stats, "key": code} for code, stats in roster.items()]
        luck = calc_off_team_luck_adj(team, players, baseline, {}, 100.0)
        attempts += luck["sample3PA"]
        shooters = {
            p["key"]: p["total_off_3p_attempts"]["value"] for p in players if p["total_off_3p_attempts"]["value"]
        }
        assert {code: stats["shot_info_total_3p"] for code, stats in luck["player3PInfo"].items()} == shooters
        assert luck["sample3PA"] == sum(shooters.values())
        assert luck["base3PA"] == 24
        for stats in roster.values():
            rating, adjusted, _, _, diag = build_o_rtg(stats, roster, team, 100.0, True, False)
            poss = diag["adjPoss"]
            if poss <= 0:
                assert rating is None and adjusted is None
                no_usage += 1
            else:
                assert rating["value"] == pytest.approx(100 * diag["ptsProd"] / poss)
                assert diag["Usage"] == pytest.approx(100 * poss / (diag["teamPoss"] or 1.0))
    assert attempts == 24
    assert no_usage > 0
