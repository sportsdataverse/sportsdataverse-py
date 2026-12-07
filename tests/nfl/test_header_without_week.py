"""ESPN leaves ``week`` out of the header of some old playoff games (200109016, DAL @ MIN, the
1999 NFC wild card, ``season.type`` 3). Both pipelines read it with ``["week"]`` and raised
``KeyError('week')`` before returning anything (Game on Paper Sentry GAMEONPAPER-3); the
processed game now carries ``week: None``, as the header does."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

import sportsdataverse.nfl.nfl_fourth_down as nfl_fourth_down
from sportsdataverse.nfl import NFLPlayProcess

FIXTURES = Path(__file__).parent / "fixtures"


def _summary(name: str) -> dict:
    with gzip.open(FIXTURES / f"{name}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _processor(game_id: int, summary: dict) -> NFLPlayProcess:
    proc = NFLPlayProcess(gameId=game_id)
    proc.espn_nfl_pbp(summary=summary)
    return proc


@pytest.mark.parametrize("pipeline", ["run_processing_pipeline", "run_cleaning_pipeline"])
def test_an_uncharted_playoff_game_without_a_week_processes(pipeline):
    summary = _summary("no_week_200109016")
    assert "week" not in summary["header"]

    game = getattr(_processor(200109016, summary), pipeline)()

    assert game["week"] is None
    assert game["plays"] == []


@pytest.mark.parametrize("pipeline", ["run_processing_pipeline", "run_cleaning_pipeline"])
def test_a_charted_game_without_a_week_still_runs_the_models(pipeline, monkeypatch):
    # 241010028 (BAL @ WSH, 2004 week 5) with its week taken out: the full path, not the early return. No weekless
    # charted game is known; this reaches the code the real ones skip. No fourth-down models, as in _whole_game.py:
    # offline, a missing artifact warns, and pytest turns the warning into a failure.
    monkeypatch.setattr(nfl_fourth_down, "_try_load", lambda name: None)
    summary = _summary("summary_241010028")
    del summary["header"]["week"]

    proc = _processor(241010028, summary)
    game = getattr(proc, pipeline)()

    assert game["week"] is None
    assert len(game["plays"]) > 100
    if pipeline == "run_processing_pipeline":  # set on the modelled path alone
        assert proc.plays_frame.schema["week"] == pl.Int32
        assert proc.plays_frame["nflverse_game_id"].is_null().all()
