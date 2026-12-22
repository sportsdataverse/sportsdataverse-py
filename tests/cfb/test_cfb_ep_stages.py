"""EP stage boundaries on a captured Utah–Kansas State game, with the real booster."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import numpy as np
import pytest
from xgboost import DMatrix

from sportsdataverse.cfb import cfb_pbp
from sportsdataverse.cfb.model_cards import card_features
from sportsdataverse.errors import DefaultOddsWarning


def test_ep_inputs_and_points_follow_the_same_play(monkeypatch: pytest.MonkeyPatch) -> None:
    path = Path(__file__).parent / "fixtures" / "summary_401756960_trimmed.json.gz"
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        summary = json.load(stream)

    states: list[tuple[np.ndarray, np.ndarray]] = []
    predict = cfb_pbp.ep_model.predict

    def observe(matrix: DMatrix) -> np.ndarray:
        probabilities = predict(matrix)
        assert matrix.feature_names == list(card_features("ep_model"))
        states.append((matrix.get_data().toarray(), probabilities))
        return probabilities

    monkeypatch.setattr(cfb_pbp.ep_model, "predict", observe)
    game = cfb_pbp.CFBPlayProcess(gameId=401756960, join_participants=False)
    game.espn_cfb_pbp(summary=summary)
    with pytest.warns(DefaultOddsWarning):
        game.run_processing_pipeline()
    plays = game.plays_frame

    # The QB credit adjustment may score a subset later. The four state projections
    # must align with the entire game, including stoppages and non-penalty rows.
    touchback, start, end, no_flag = states[:4]
    for inputs, probabilities in states[:4]:
        assert inputs.shape == (plays.height, 8)
        assert probabilities.shape == (plays.height, 7)

    # Opening kick from the 35 to the end zone. Credit the touchback at the 25.
    assert int(plays["id"][0]) == 4017569603
    assert touchback[0][0, 1] == 75
    assert start[0][0, 1] == 65
    assert plays["EP_penalty_cf"][0] is None

    # Ficklin runs three from the 23. The personal foul advances the ball to the
    # 10, but without the flag it is second and seven at the 20, still down seven.
    i = [int(value) for value in plays["id"]].index(401756960137)
    assert start[0][i].tolist() == [1208, 23, 10, 1, 0, 0, 0, -7]
    assert end[0][i, 1] == 10
    assert no_flag[0][i].tolist() == [1188, 20, 7, 0, 1, 0, 0, -7]
    points = np.array([7, -7, 3, -3, 2, -2, 0])
    for state, col in [(start, "EP_start"), (end, "EP_end"), (no_flag, "EP_penalty_cf")]:
        assert plays[col][i] == pytest.approx(state[1][i] @ points, abs=1e-6)
    assert plays["EPA_penalty_direct"][i] == pytest.approx(plays["EP_end"][i] - plays["EP_penalty_cf"][i])
