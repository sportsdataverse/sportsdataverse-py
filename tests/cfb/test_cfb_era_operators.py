"""Exercise the era comparisons themselves on three ESPN boundary games (#948)."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb import cfb_pbp

FIX = Path(__file__).parent / "fixtures"
pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]


@pytest.mark.parametrize(
    "game, expected",
    [(263150197, (1, 0, 0, 0)), (332852449, (0, 1, 0, 0)), (401234597, (0, 0, 1, 0))],
)
def test_qbr_era_and_try_score(monkeypatch, game, expected):
    folder = FIX / "nm0293" if game == 263150197 else FIX
    with gzip.open(folder / f"summary_{game}_trimmed.json.gz", "rt", encoding="utf8") as fh:
        summary = json.load(fh)
    observed = []
    matrix = cfb_pbp.DMatrix

    def record(data, *args, **kwargs):
        if isinstance(data, pl.DataFrame) and data.columns == list(cfb_pbp.qbr_vars):
            observed.extend(data.select("era0", "era1", "era2", "era3").rows())
        return matrix(data, *args, **kwargs)

    monkeypatch.setattr(cfb_pbp, "DMatrix", record)
    processor = cfb_pbp.CFBPlayProcess(gameId=game, join_participants=False)
    processor.espn_cfb_pbp(summary=summary)
    processor.run_processing_pipeline()
    assert set(observed) == {expected}
    if game == 332852449:
        # The standalone try is still pending. Score in the original offense's view.
        for play_id, adjustment in [(332852449071, 0.92), (332852449106, -0.92)]:
            row = processor.plays_frame.filter(pl.col("id") == play_id).row(0, named=True)
            assert row["end.ExpScoreDiff"] == pytest.approx(row["pos_score_diff_end"] + adjustment)
