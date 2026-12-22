"""Check rule completeness in the PR quality job as well as the offline suite.

A snapshot pins the ESPN rule IDs so a rule cannot silently disappear on both
paths. The NCAA capture must exercise each rule or document its exclusion.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from sportsdataverse.validation import NOT_APPLICABLE, validate_game
from sportsdataverse.validation import pbp_invariants as inv
from sportsdataverse.validation.report import _as_source
from tests.validation.football_captures import ncaa_frame, process_game

pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")


def test_every_ncaa_rule_is_evaluated_or_explicitly_not_applicable():
    """Account for every rule on the NCAA mapper path."""
    from sportsdataverse.cfb import add_ep_wp

    proc, game = process_game("cfb", 401856682, "cfb/fixtures/summary_401856682.json")
    # Recorded from the committed ESPN summary at 79e2acaba4de. Review rule
    # additions and removals against the capture before changing the snapshot.
    snapshot = Path(__file__).parent / "fixtures" / "espn_401856682_rules.txt"
    expected = snapshot.read_text(encoding="utf-8").splitlines()
    espn = inv.evaluate(proc.plays_frame, summary=game, box=game.get("advBoxScore"), league="cfb")
    observed = sorted(r.rule for r in espn)
    assert observed == expected, {
        "removed": sorted(set(expected) - set(observed)),
        "added": sorted(set(observed) - set(expected)),
    }
    catalog = set(expected) | {
        # NFL-only box comparisons: ESPN charges sacks to passing, NCAA to rushing,
        # so _box never emits these three for a cfb game
        "box.plays_rush_yards_vs_espn",
        "box.plays_sacks_vs_espn",
        "box.adv_rush_yards_vs_espn",
    }
    unsupported = set(NOT_APPLICABLE["ncaa"])
    unexplained = {rule for rule, reason in NOT_APPLICABLE["ncaa"].items() if not reason.strip()}
    assert not unexplained, sorted(unexplained)
    assert unsupported <= catalog, sorted(unsupported - catalog)  # no typo'd rule id
    # scored, as ncaa-mfb-football-data's QA gate validates it
    results = inv.evaluate(_as_source(add_ep_wp(ncaa_frame()), "ncaa"), league="cfb")
    evaluated = {r.rule for r in results} - unsupported
    assert evaluated | unsupported == catalog, {
        "missing": sorted(catalog - evaluated - unsupported),
        "unexpected": sorted(evaluated - catalog),
    }
    # Only the return-TD check may have no eligible rows in this capture.
    empty = {r.rule for r in results if r.rule in evaluated and not r.n_checked}
    empty.discard("flags.offense_td_flag_on_return_td")
    assert not empty, sorted(empty)


#: The EP / WP rules that judge ``add_ep_wp``'s columns on the NCAA path; the rest of the
#: ``ep.*`` / ``wp.*`` / ``epa.*`` family is in ``NOT_APPLICABLE["ncaa"]`` with its reason.
NCAA_EP_WP_RULES = {
    "ep.start_range",
    "ep.end_range_non_scoring",
    "ep.offense_td_end_not_realized",
    "wp.wp_before_range",
    "wp.wp_after_range",
    "wp.home_wp_continuity",
    "wp.play_coverage",
    "wp.play_accounting",
}


def test_ncaa_ep_wp_rules_evaluate_on_the_scored_frame():
    """Check each applicable rule on scored NCAA plays and require model inputs for evaluation."""
    from sportsdataverse.cfb import add_ep_wp

    family = {r for r in NOT_APPLICABLE["ncaa"] if r.split(".")[0] in ("ep", "wp", "epa")}
    assert family == {
        "ep.epa_identity",
        "ep.mirrored_next_snap",
        "ep.offense_td_pat_in_text_unresolved",
        "ep.offense_td_failed_try_scored_as_made",
        "wp.home_wp_after_complemented",
        "wp.final_home_wp_matches_result",
        "wp.terminal_row",
        "wp.wpa_sums_to_result",
        "epa.team_sum_matches_box",
    }
    scored = add_ep_wp(ncaa_frame())
    assert scored.height == 203  # All plays in the committed NCAA contest 6386512.
    report = validate_game(scored, "cfb", source="ncaa")
    assert not NCAA_EP_WP_RULES & (set(report.not_applicable) | set(report.counts_by_rule))  # in scope, passing
    view = _as_source(scored, "ncaa")
    assert view["EP_start"].to_list() == scored["ep_before"].to_list()
    assert view["EP_end"].to_list() == scored["ep_after"].to_list()
    checked = {r.rule: r for r in inv.evaluate(view, league="cfb")}
    assert checked["wp.play_coverage"].n_checked == checked["wp.play_accounting"].n_checked == scored.height
    for rule in NCAA_EP_WP_RULES:
        assert checked[rule].n_checked > 0 and checked[rule].n_violations == 0, (rule, checked[rule])
    unscored = {r.rule for r in inv.evaluate(_as_source(ncaa_frame(), "ncaa"), league="cfb")}
    assert not NCAA_EP_WP_RULES & unscored
