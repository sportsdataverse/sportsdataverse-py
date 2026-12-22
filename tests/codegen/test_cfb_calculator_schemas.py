"""Keep the input-dependent calculator schemas tied to a captured game."""

import json
from pathlib import Path

import polars as pl

from sportsdataverse.cfb import model_calculators
from sportsdataverse.cfb.cfb_fourth_down import _posteam_total, _to_pandas
from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
from tools.codegen.generate import _autodoc_return_columns, _merge_autodoc_columns


def test_cfb_calculator_return_tables_match_real_model_outputs():
    summary = Path(__file__).resolve().parents[1] / "cfb/fixtures/summary_401856682.json"
    processor = CFBPlayProcess(gameId=401856682, join_participants=False)
    processor.espn_cfb_pbp(summary=json.loads(summary.read_text(encoding="utf-8")))
    processor.run_processing_pipeline()
    plays = processor.plays_frame
    state = _to_pandas(plays)
    inputs = plays.with_columns(
        pl.Series("posteam_total", _posteam_total(state)),
        pl.Series("posteam_spread", state["pos_team_spread"]),
        pos_team_timeouts_rem_before=pl.col("start.posTeamTimeouts"),
        def_pos_team_timeouts_rem_before=pl.col("start.defPosTeamTimeouts"),
        ep=pl.col("EP_start"),
        ep_end=pl.col("EP_end"),
        wp=pl.col("wp_before"),
        wp_end=pl.col("wp_after"),
    )
    for suffix in (
        "completion_probability",
        "expected_points",
        "epa",
        "win_probability",
        "wpa",
        "xpass",
        "two_point_probability",
        "qbr",
        "fourth_down",
        "field_goal_probability",
    ):
        name = f"calculate_{suffix}"
        documented = _autodoc_return_columns("cfb", name)
        assert documented, name
        names = [column["name"] for column in documented]
        # Remove previously computed predictions so a pass-through cannot satisfy the contract.
        scored = getattr(model_calculators, name)(inputs.drop(names, strict=False)).select(names)
        assert scored.height == 185 and not any(scored.null_count().row(0)), name
        actual, *_ = _merge_autodoc_columns([], scored)
        assert [c["type"] for c in actual] == [c["type"] for c in documented], name
