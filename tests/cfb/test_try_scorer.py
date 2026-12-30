"""Bundled and standalone ESPN try rows projected from real 2004-26 captures.

The input parquet keeps the scoreboard, ordering, try and model columns of
the recorded plays. Troy-Memphis on 2025-09-13 and Louisiana-New Mexico State
on 2016-10-01 were checked against the schools' scoring summaries.
"""

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _try_scorer
from sportsdataverse.cfb.cfb_two_point import TWO_PT_MODEL_AVAILABLE, get_2pt_probs

pytestmark = pytest.mark.skipif(not TWO_PT_MODEL_AVAILABLE, reason="two_pt_model not bundled")
CAPTURE = Path(__file__).parent / "fixtures" / "try_scorer.parquet"
DECISIONS = ["two_pt_wp", "xp_wp", "prob_2pt", "two_pt_wp_diff"]


def test_try_probabilities_preserve_input_order() -> None:
    from sportsdataverse.cfb.cfb_two_point import _prob_2pt, _to_pandas, _wp_after_pts

    state = _to_pandas(pl.read_parquet(CAPTURE))
    assert (state["period"] > 4).any() and (state["period"] <= 4).any()
    flipped = state.iloc[::-1].reset_index(drop=True)
    for score, args in ((_prob_2pt, ()), (_wp_after_pts, (0,)), (_wp_after_pts, (1,)), (_wp_after_pts, (2,))):
        values = score(state, *args)
        assert values.shape == (len(state),) and values.dtype == np.float64
        np.testing.assert_array_equal(values, score(flipped, *args)[::-1])


@pytest.fixture(scope="module")
def plays():
    out = []
    for game in pl.read_parquet(CAPTURE).partition_by("game_id"):
        proc = CFBPlayProcess(gameId=game["game_id"][0])
        proc.ran_pipeline = True
        proc.json = {"plays": []}
        if proc.gameId == 401524046:
            proc.json["scoringPlays"] = [
                {"id": "401524046103964401", "text": "DJ Uiagalelei 1 Yd Run (Two-Point Run Conversion Failed)"}
            ]
        proc.plays_json = game.to_dicts()
        scored = proc.add_2pt_probs()
        assert scored.height == game.height
        out.extend(scored.to_dicts())
    return {int(row["id"]): row for row in out}


@pytest.mark.parametrize(
    ("play_id", "home", "margin"),
    [
        (400869820102987601, True, 10),  # NMSU pick-six
        (401761608102879701, True, -1),  # Troy's TD listed as Memphis's own recovery
        (401012295101914701, True, 6),  # Georgia
        (401858238533, True, 38),  # Miami
        (401864505415, True, 17),  # UTEP
        (401862836211, False, 13),  # UTSA kicking team recovered and scored
        (400869820105000285, False, -1),  # Louisiana's tying PAT in OT1
        (2424800840306, True, 6),  # Indiana standalone PAT, already post-TD
    ],
)
def test_scorer_from_box_score(plays, play_id, home, margin):
    """Build the oracle directly from home/away fields, independent of the possession flip."""
    play = plays[play_id]
    scorer = play["homeTeamId" if home else "awayTeamId"]
    expected = {
        **play,
        "pos_score_diff_start": margin,
        "start.is_home": home,
        "start.pos_team_spread": play["homeTeamSpread"] * (1 if home else -1),
        "start.posTeamTimeouts": play["start.homeTeamTimeouts" if home else "start.awayTeamTimeouts"],
        "start.defPosTeamTimeouts": play["start.awayTeamTimeouts" if home else "start.homeTeamTimeouts"],
        "start.pos_team_receives_2H_kickoff": play["period"] <= 2 and play["firstHalfKickoffTeamId"] == scorer,
    }
    if play_id == 400869820105000285:
        expected["ot_second_possession"] = True
    model = get_2pt_probs(pl.DataFrame([expected]).drop(*DECISIONS, "two_pt_recommendation")).iloc[0]
    for field in DECISIONS:
        assert play[field] == pytest.approx(model[field], abs=1e-7)
    assert play["two_pt_recommendation"] == model["two_pt_recommendation"]


def test_unavailable_requires_evidence_of_a_try(plays):
    for play_id in (401404065105211177, 401862800826, 401870796808, 401871076903):
        assert all(plays[play_id][k] is None for k in [*DECISIONS, "two_pt_recommendation"])
    # Failed rush, good kick and a failed conversion recorded only in scoringPlays.
    for play_id in (40186454073, 401856684694, 401524046103964401):
        assert plays[play_id]["two_pt_recommendation"] is not None


def test_out_of_order_score_does_not_reassign_an_explicit_rush():
    # Memphis's next six points appear on Keaton Mitchell's ECU rushing TD.
    rows = pl.read_parquet(CAPTURE).filter(pl.col("game_id") == 401301042)
    assert rows.select(_try_scorer(rows)).item() is True
