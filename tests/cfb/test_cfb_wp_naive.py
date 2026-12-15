"""Tests for the spread-free (naive) win-probability surface.

Three layers:

* ``test_wp_naive_model_bundled`` -- the ``wp_naive.ubj`` artifact ships, loads,
  and exposes exactly the 12 naive features (offline).
* ``test_apply_wp_derivation_*`` -- the shared ``_apply_wp_derivation`` helper
  emits the right suffixed columns with the documented identities, for both the
  spread (``suffix=""``) and naive (``suffix="_naive"``) routes (offline, synthetic).
* ``test_live_pipeline_emits_naive_wp`` -- a real game grows ``wp_*_naive`` columns
  that are valid probabilities (live-gated).
"""

import numpy as np
import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import (
    CFBPlayProcess,
    _apply_wp_derivation,
    wp_naive_model,
)
from sportsdataverse.cfb.model_vars import kickoff_vec, wp_naive_final_names
from tests.conftest import fetch_pbp_or_skip


def test_wp_naive_model_bundled():
    """The naive booster is packaged and is the 12-feat spread-free model."""
    assert wp_naive_model.num_features() == 12
    assert list(wp_naive_model.feature_names) == wp_naive_final_names
    assert "spread_time" not in wp_naive_final_names


def _synthetic_play_df():
    """Three rows exercising the plain path + the kickoff touchback substitution,
    with every other branch of the derivation deliberately *not* firing (so the
    expected values are closed-form)."""
    return pl.DataFrame(
        {
            "type.text": ["Rush", kickoff_vec[0], "Pass"],
            "start.pos_team.id": [1, 1, 1],
            "homeTeamId": [1, 1, 1],
            "status_type_completed": [False, False, False],
            "lead_play_type": ["Rush", "Pass", "Rush"],
            "game_play_number": [1, 2, 3],
            "pos_score_diff_end": [3, 0, -3],
            "end_of_half": [False, False, False],
            "lead_pos_team": [1, 1, 1],
            "end.pos_team.id": [1, 1, 1],
            "change_of_pos_team": [False, False, False],
            "kickoff_onside": [False, False, False],
            "scoringPlay": [False, False, False],
            "start.pos_team_receives_2H_kickoff": [False, False, False],
        }
    )


def test_apply_wp_derivation_spread_identities():
    """suffix='' emits the canonical columns with wp_before/after/wpa identities,
    including the kickoff -> touchback substitution on row 1."""
    df = _synthetic_play_df()
    before = np.array([0.60, 0.50, 0.40])
    touchback = np.array([0.55, 0.55, 0.55])
    after = np.array([0.70, 0.50, 0.30])

    out = _apply_wp_derivation(df, before, touchback, after, suffix="")

    # kickoff row picks up the touchback WP; others keep their start WP.
    assert out["wp_before"].to_list() == pytest.approx([0.60, 0.55, 0.40])
    # ACC-0222: wp_after is the next row's wp_before (same team here, so not restated); the
    # last row has no next row and keeps the raw end prediction.
    assert out["wp_after"].to_list() == pytest.approx([0.55, 0.40, 0.30])
    # wpa = wp_after - wp_before (post-substitution).
    assert out["wpa"].to_list() == pytest.approx([-0.05, -0.15, -0.10])
    # def = 1 - offense; home (id==homeTeamId) tracks the offense WP.
    assert out["def_wp_before"].to_list() == pytest.approx([0.40, 0.45, 0.60])
    assert out["home_wp_before"].to_list() == pytest.approx([0.60, 0.55, 0.40])


def test_apply_wp_derivation_naive_suffix_independent():
    """suffix='_naive' emits the same column family under the _naive suffix,
    driven by its own raw arrays and leaving the spread columns absent."""
    df = _synthetic_play_df()
    before_n = np.array([0.58, 0.52, 0.42])
    touchback_n = np.array([0.50, 0.50, 0.50])
    after_n = np.array([0.66, 0.52, 0.34])

    out = _apply_wp_derivation(df, before_n, touchback_n, after_n, suffix="_naive")

    for col in ("wp_before_naive", "wp_after_naive", "wpa_naive", "def_wp_before_naive", "home_wp_after_naive"):
        assert col in out.columns
    # the un-suffixed spread columns are NOT produced by the naive route.
    assert "wp_before" not in out.columns
    assert out["wp_before_naive"].to_list() == pytest.approx([0.58, 0.50, 0.42])
    assert out["wp_after_naive"].to_list() == pytest.approx([0.50, 0.42, 0.34])
    assert out["wpa_naive"].to_list() == pytest.approx([-0.08, -0.08, -0.08])


def _chain_frame(types, teams, periods, texts, scoring=None, yards=None):
    """A one-game frame with the period, half, text and spot the wp_after chain's guards read (ACC-0222)."""
    n = len(types)
    return pl.DataFrame(
        {
            "type.text": types,
            "text": texts,
            "start.yardsToEndzone": yards or [25] * n,
            "start.pos_team.id": teams,
            "end.pos_team.id": teams,
            "period.number": periods,
            "half": [1 if p <= 2 else 2 for p in periods],
            "season": [2024] * n,
            "homeTeamId": [1] * n,
            "status_type_completed": [False] * n,
            "lead_play_type": [*types[1:], None],
            "game_play_number": list(range(1, n + 1)),
            "pos_score_diff_end": [0] * n,
            "end_of_half": [False] * n,
            "lead_pos_team": [*teams[1:], None],
            "change_of_pos_team": [False] * n,
            "kickoff_onside": [False] * n,
            "scoringPlay": scoring or [False] * n,
            "start.pos_team_receives_2H_kickoff": [False] * n,
        }
    )


def test_wp_after_chain_stops_at_an_overtime_period_and_a_row_without_a_board():
    """ACC-0222: wp_after chains to the next row's wp_before only within a period (or a half of
    regulation), and only when that row has a board of its own; otherwise the row keeps its end state.
    Row 2's next row has none (a shootout attempt left unknown, 401628439): the board two rows on is
    another row's and must not be borrowed."""
    df = _chain_frame(["Rush"] * 5, [1] * 5, [4, 5, 5, 5, 5], ["run"] * 5)
    before = np.array([0.60, 0.50, 0.40, np.nan, 0.20])
    after = np.array([0.65, 0.45, 0.35, 0.30, 0.25])
    out = _apply_wp_derivation(df, before, before, after)
    # Q4 -> OT keeps its own 0.65; row 1 chains to row 2; row 2 keeps its own 0.35, not row 4's 0.20
    assert out["wp_after"].to_list()[:3] == pytest.approx([0.65, 0.40, 0.35])


def test_a_try_espn_typed_as_a_snap_starts_where_the_touchdown_ended():
    """ACC-0222: a try typed as a snap (400548445's two-point "pass incomplete") is pinned like a typed
    try: its wp_before is the touchdown's end state, not the model's placeholder (0.90 here), which the
    chain would otherwise hand the touchdown (about 0.6 of WPA moved between the two). The try then hands
    over to the kickoff, the receiver's touchback board restated for the scoring team."""
    df = _chain_frame(
        ["Rush", "Passing Touchdown", "Pass Incompletion", kickoff_vec[0]],
        [1, 1, 1, 2],
        [2] * 4,
        ["run for 3 yds", "pass for 9 yds for a TOUCHDOWN", "pass incomplete", "kickoff for 65 yds"],
        scoring=[False, True, False, False],
        yards=[12, 9, 3, 35],
    )
    before = np.array([0.60, 0.62, 0.90, 0.75])
    after = np.array([0.61, 0.70, 0.66, 0.76])
    out = _apply_wp_derivation(df, before, np.full(4, 0.25), after)
    assert out["wp_before"].to_list()[:3] == pytest.approx([0.60, 0.62, 0.70])
    assert out["wp_after"].to_list()[:3] == pytest.approx([0.62, 0.70, 0.75])


def test_the_snap_after_an_overtime_touchdown_is_not_taken_for_a_try():
    """ACC-0222: ESPN can file the next possession under the touchdown's overtime period (401643724:
    Hankerson's run from the 25 right after a touchdown). That snap is not a try: away from the try spot
    and not named as an attempt, it keeps its own board instead of the touchdown's end state (0.70)."""
    df = _chain_frame(
        ["Rush", "Rushing Touchdown", "Rush"],
        [1, 1, 1],
        [5] * 3,
        ["run for 4 yds", "run for 21 yds for a TOUCHDOWN", "run for 6 yds"],
        scoring=[False, True, False],
        yards=[25, 21, 25],
    )
    before = np.array([0.60, 0.62, 0.40])
    after = np.array([0.61, 0.70, 0.45])
    out = _apply_wp_derivation(df, before, before, after)
    assert out["wp_before"].to_list() == pytest.approx([0.60, 0.62, 0.40])
    # nor is a snap from the try spot after a touchdown ESPN did not score (a reversed one)
    df = _chain_frame(
        ["Rush", "Passing Touchdown", "Pass Incompletion"],
        [1, 1, 1],
        [2] * 3,
        ["run for 3 yds", "pass for 9 yds for a TOUCHDOWN", "pass incomplete"],
        yards=[12, 9, 3],
    )
    out = _apply_wp_derivation(df, before, before, after)
    assert out["wp_before"].to_list() == pytest.approx([0.60, 0.62, 0.40])


def test_live_pipeline_emits_naive_wp():
    """A real game grows wp_*_naive columns that are valid probabilities."""
    proc = CFBPlayProcess(gameId=401628334)
    fetch_pbp_or_skip(proc)
    proc.run_processing_pipeline()
    df = pl.DataFrame(proc.plays_json, infer_schema_length=None)

    for col in ("wp_before_naive", "wp_after_naive", "wpa_naive"):
        assert col in df.columns, f"{col} missing from processed plays"
        assert df[col].null_count() == 0, f"{col} has nulls"

    for col in ("wp_before_naive", "wp_after_naive"):
        assert df[col].min() >= 0.0 and df[col].max() <= 1.0, f"{col} out of [0,1]"

    # naive is a distinct surface from spread, not a copy.
    assert not df["wp_before"].equals(df["wp_before_naive"])
