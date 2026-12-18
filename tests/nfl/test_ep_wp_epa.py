"""Offline tests for ``sportsdataverse.nfl.ep_wp.calculate_epa``.

``calculate_epa`` lifts the EPA-*derivation* half of
``NFLPlayProcess.__process_epa`` into a shared, model-free function.  It
consumes a frame that **already** carries the scored EP point estimates under
the ESPN-internal names (``EP_start`` / ``EP_end`` / ``EP_start_touchback``)
plus the play-classification / flag columns, and derives ``EPA`` (nflfastR
lead-difference + scoring overlays).  Because the EP point estimates are
hand-supplied in these fixtures, every expected ``epa`` value is computable by
hand — no XGBoost model files are required.

Tests
-----
* A single-game frame exercising a normal gain, a TD (``7 - ep``), a FG
  (``3 - ep``), a turnover (sign flip), a kickoff (touchback EP), an
  end-of-half play (``-EP_start``), a penalty (``EP_between``) and a timeout
  (``EPA = 0``).

The cross-game leak guard (``.over("game_id")``) is tested on two real captures
concatenated, in ``test_nfl_whole_game_oracle.py::test_real_concat_equals_per_game_runs``
(C-L12: the synthetic two-row games it replaced passed with most guards removed).
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.ep_wp import calculate_epa


# ---------------------------------------------------------------------------
# Fixture builder
# ---------------------------------------------------------------------------

# Column superset the derivation references.  Every flag defaults to a benign
# value; individual rows override only what they need.
_DEFAULT_ROW = {
    "type.text": "Pass Reception",
    "text": "",
    "EP_start": 0.0,
    "EP_end": 0.0,
    "EP_start_touchback": 0.0,
    "change_of_pos_team": False,
    "downs_turnover": False,
    "kickoff_onside": False,
    "scoring_play": False,
    "end_of_half": False,
    "penalty_in_text": False,
}


def _frame(game_id: str, rows: list[dict]) -> pl.DataFrame:
    """Build a single-game frame from partial row dicts (defaults filled in)."""
    full = []
    for r in rows:
        merged = dict(_DEFAULT_ROW)
        merged.update(r)
        merged["game_id"] = game_id
        full.append(merged)
    return pl.DataFrame(full)


# ---------------------------------------------------------------------------
# Single-game derivation
# ---------------------------------------------------------------------------


def test_normal_gain_is_lead_difference() -> None:
    """A non-scoring scrimmage play: EPA = EP_end - EP_start."""
    df = _frame(
        "G1",
        [
            # play 0: nothing before it -> lag_EP_end is null -> EP_between
            #         uses EP_start - null; the normal-play branch only cares
            #         about EP_end - EP_start = 3.0 - 1.0 = 2.0
            {"type.text": "Pass Reception", "EP_start": 1.0, "EP_end": 3.0},
        ],
    )
    out = calculate_epa(df)
    assert out["epa"].to_list() == pytest.approx([2.0])
    assert out["ep"].to_list() == pytest.approx([3.0])  # ep == ep_end


_FAILS = "TWO-POINT CONVERSION ATTEMPT. P.Rivers pass to A.Gates is incomplete. ATTEMPT FAILS."


@pytest.mark.parametrize(
    ("kind", "text", "result", "ep_end"),
    [
        ("Two Point Pass", _FAILS, "failure", 0),
        ("Two Point Pass", _FAILS, None, 0),
        ("Two Point Rush", "Two-point conversion attempt, Mike Tolbert rush GOOD.", None, 2),
        ("Two Point Pass", "2 point pass from Brad Johnson to Keyshawn Johnson is no good.", None, 0),
        # 4009517153397: no result column value, and the text says "Fails"
        ("Passing Touchdown", "Travis Benjamin Pass From Philip Rivers for 24 Yrds. " + _FAILS, None, 6),
        # 4009517653744: "TWO-POINT ATTEMPT", without the word conversion
        ("Passing Touchdown", "Luke Willson Pass for 10 Yrds TWO-POINT ATTEMPT. ATTEMPT FAILS.", None, 6),
        # a replay gave the try back, so the text says both
        ("Passing Touchdown", _FAILS + " REVERSED. ATTEMPT SUCCEEDS.", "success", 8),
        ("Punt Return Touchdown", _FAILS, "failure", -6),
        ("Punt Return Touchdown", "TWO-POINT CONVERSION ATTEMPT. ATTEMPT SUCCEEDS.", "success", -8),
    ],
)
def test_a_failed_two_point_try_scores_nothing(kind, text, result, ep_end) -> None:
    row = {"type.text": kind, "text": text, "scoring_play": True}
    df = _frame("G1", [row]).with_columns(two_point_conv_result=pl.lit(result, dtype=pl.Utf8))
    assert calculate_epa(df)["EP_end"].to_list() == [ep_end]


def test_holder_note_after_made_kick_is_not_a_two_point_try() -> None:
    # Flacco to Daniels. The note about Koch's consecutive games mentions a conversion.
    play = pl.read_parquet(Path(__file__).parent / "fixtures/score_boards/holder.parquet")
    assert play["id"].item() == 400554196713
    assert calculate_epa(play)["EP_end"].item() == 7


def test_touchdown_overlay() -> None:
    """Offense TD (kick PAT good) -> EP_end overlaid to 7; EPA = 7 - EP_start."""
    df = _frame(
        "G1",
        [
            {
                "type.text": "Passing Touchdown",
                "text": "Pass complete for a touchdown (Kicker 30 yard field goal kick)",
                "EP_start": 4.0,
                "EP_end": 5.0,  # ignored — overlay forces EP_end = 7
                "scoring_play": True,
            },
        ],
    )
    out = calculate_epa(df)
    # 7 (overlay) - 4 (EP_start) = 3
    assert out["epa"].to_list() == pytest.approx([3.0])


def test_field_goal_overlay() -> None:
    """Made FG -> EP_end overlaid to 3; EPA = 3 - EP_start."""
    df = _frame(
        "G1",
        [
            {
                "type.text": "Field Goal Good",
                "text": "30 yard field goal is good",
                "EP_start": 2.5,
                "EP_end": 1.0,  # ignored — overlay forces EP_end = 3
                "scoring_play": True,
            },
        ],
    )
    out = calculate_epa(df)
    assert out["epa"].to_list() == pytest.approx([0.5])  # 3 - 2.5


def test_turnover_sign_flip() -> None:
    """A turnover (end_change_vec) flips EP_end sign; EPA = -EP_end - EP_start."""
    df = _frame(
        "G1",
        [
            {
                "type.text": "Punt",  # in end_change_vec, not a kickoff
                "EP_start": 1.5,
                "EP_end": 2.0,  # flipped to -2.0
            },
        ],
    )
    out = calculate_epa(df)
    # EP_end becomes -2.0; EPA = -2.0 - 1.5 = -3.5
    assert out["epa"].to_list() == pytest.approx([-3.5])


def test_kickoff_uses_touchback_ep_start() -> None:
    """Kickoff -> EP_start replaced by EP_start_touchback."""
    df = _frame(
        "G1",
        [
            {
                "type.text": "Kickoff",
                "EP_start": 99.0,  # ignored — replaced by touchback
                "EP_start_touchback": 1.2,
                "EP_end": 0.7,
            },
        ],
    )
    out = calculate_epa(df)
    # EPA = EP_end - EP_start_touchback = 0.7 - 1.2 = -0.5
    assert out["epa"].to_list() == pytest.approx([-0.5])


def test_end_of_half_play() -> None:
    """Non-scoring end-of-half play: EPA = -EP_start."""
    df = _frame(
        "G1",
        [
            {"type.text": "Pass Incompletion", "EP_start": 1.0, "EP_end": 2.0},
            {
                "type.text": "Pass Incompletion",
                "EP_start": 1.3,
                "EP_end": 2.0,
                "end_of_half": True,
                "scoring_play": False,
            },
        ],
    )
    out = calculate_epa(df)
    assert out["epa"].to_list()[1] == pytest.approx(-1.3)


def test_timeout_is_zero() -> None:
    """A Timeout play always has EPA = 0."""
    df = _frame(
        "G1",
        [
            {"type.text": "Pass Reception", "EP_start": 1.0, "EP_end": 2.0},
            {"type.text": "Timeout", "EP_start": 5.0, "EP_end": 9.0},
        ],
    )
    out = calculate_epa(df)
    assert out["epa"].to_list()[1] == pytest.approx(0.0)


def test_penalty_uses_ep_between() -> None:
    """Penalty-in-text (non-kickoff, not type Penalty): EPA includes EP_between.

    With no possession change on the prior play, ``EP_between = EP_start -
    lag_EP_end`` and ``EPA = EP_end - EP_start + EP_between``.
    """
    df = _frame(
        "G1",
        [
            # prior play ends with EP_end = 2.0 (no possession change)
            {"type.text": "Rush", "EP_start": 1.0, "EP_end": 2.0},
            # penalty play: EP_start 2.2, EP_end 2.8, lag_EP_end = 2.0
            {
                "type.text": "Rush",
                "text": "holding penalty enforced",
                "EP_start": 2.2,
                "EP_end": 2.8,
                "penalty_in_text": True,
            },
        ],
    )
    out = calculate_epa(df)
    # EP_between = 2.2 - 2.0 = 0.2 ; EPA = 2.8 - 2.2 + 0.2 = 0.8
    assert out["epa"].to_list()[1] == pytest.approx(0.8)


def test_output_columns_present() -> None:
    """calculate_epa adds lowercase ep / epa / ep_start / ep_end."""
    df = _frame("G1", [{"EP_start": 1.0, "EP_end": 2.0}])
    out = calculate_epa(df)
    for col in ("ep", "epa", "ep_start", "ep_end"):
        assert col in out.columns


# ---------------------------------------------------------------------------
# Scoring-attempt EP_start = 0.92 override
# ---------------------------------------------------------------------------

_SCORING_ATTEMPT_TYPES = [
    ("Extra Point Good", 1),
    ("Extra Point Missed", 0),
    ("Two-Point Conversion Good", 2),
    ("Two-Point Conversion Missed", 0),
    ("Two Point Pass", 2),
    ("Two Point Rush", 2),
    ("Blocked PAT", 0),
]


@pytest.mark.parametrize("play_type,points_value", _SCORING_ATTEMPT_TYPES)
def test_scoring_attempt_ep_start_forced_to_0_92(play_type: str, points_value: int) -> None:
    """Scoring-attempt plays must use EP_start = 0.92 regardless of the supplied value.

    The model EP_start for PAT / 2pt / Blocked-PAT plays is meaningless; EPA
    must equal ``points_value - 0.92``.  This test supplies EP_start = 1.5
    (deliberately != 0.92) and EP_end = <points_value> so that without the
    override the branch would compute ``points_value - 1.5`` instead.

    RED before the Critical fix; GREEN after.
    """
    # EP_end is set to points_value so the scoring overlay fires and returns
    # exactly points_value (the overlay branches for Extra Point / 2pt land
    # on 1 or 2 respectively; Blocked PAT / missed land on 0).
    # We supply a non-0.92 EP_start to prove the override rewrites it.
    df = _frame(
        "G1",
        [
            {
                "type.text": play_type,
                "text": "",
                "EP_start": 1.5,  # deliberately != 0.92 — must be overridden
                "EP_end": float(points_value),
                "scoring_play": True,
            },
        ],
    )
    out = calculate_epa(df)
    expected_epa = pytest.approx(points_value - 0.92, abs=1e-9)
    assert out["epa"].to_list()[0] == expected_epa, (
        f"{play_type}: expected epa={points_value - 0.92:.4f} "
        f"(points_value={points_value} - 0.92), got {out['epa'].to_list()[0]}"
    )
