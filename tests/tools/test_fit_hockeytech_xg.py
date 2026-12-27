"""The fetch half of ``tools/fit_hockeytech_xg.py`` on one saved game: what is kept, and what is asked for again."""

from __future__ import annotations

import argparse
import gzip
import importlib.util
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

ROOT = Path(__file__).parents[2]
GAME = ROOT / "tests" / "fixtures" / "hockeytech" / "shot_games" / "ohl_28288.json.gz"


@pytest.fixture
def tool(monkeypatch: pytest.MonkeyPatch) -> Any:
    spec = importlib.util.spec_from_file_location("fit_hockeytech_xg", ROOT / "tools" / "fit_hockeytech_xg.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "SHOT_LEAGUES", ("ohl",))
    monkeypatch.setattr(module.time, "sleep", lambda _: None)
    games = pl.DataFrame({"game_id": [28288], "game_status": ["Final"]})
    monkeypatch.setattr(module, "build_family", lambda league: {"ohl_schedule": lambda season: games})
    return module


def test_a_game_that_cannot_be_read_or_has_no_plays_is_asked_for_again(tool, tmp_path, monkeypatch) -> None:
    plays = json.loads(gzip.decompress(GAME.read_bytes()))["pbp"]
    answers: list[Any] = [plays]
    asked: list[int] = []

    def ask(league: str, view: str, kind: str, query: dict[str, Any]) -> Any:
        asked.append(query["game_id"])
        return answers.pop(0)

    monkeypatch.setattr(tool, "hockeytech_api", ask)
    monkeypatch.setattr(
        tool, "game_plays", lambda answer, game, league: pl.DataFrame({"play": [str(p)[:20] for p in answer]})
    )
    args = argparse.Namespace(dir=str(tmp_path), seasons=[2026])
    saved = tmp_path / "ohl" / "2026" / "28288.json.gz"

    tool.fetch(args)
    tool.fetch(args)
    assert asked == [28288] and tool._saved(saved) == plays  # kept, not asked for twice

    saved.write_bytes(saved.read_bytes()[:128])  # cut short by an older version
    answers.append(plays)
    tool.fetch(args)
    assert len(asked) == 2 and tool._saved(saved) == plays

    saved.unlink()
    answers.append([])  # a final the feed has no plays for yet
    with pytest.raises(ValueError):
        tool.fetch(args)  # its only game, so the season has nothing to stack
    assert not saved.exists()
