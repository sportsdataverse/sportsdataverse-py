"""Run the NBA guide itself against season releases and the captured December 1 scoreboard."""

import re
from io import BytesIO
from pathlib import Path

import polars as pl
import requests

from sportsdataverse import _codegen_runtime


_ROOT = Path(__file__).resolve().parents[2]
_GUIDE = _ROOT / "docs/docs/guides/recipes.md"
_FIXTURES = _ROOT / "tests/fixtures"
_RELEASES = {
    "espn_nba_schedules/nba_schedule_2025.parquet": "bb_official_seasons/nba_schedule_2025.parquet",
    "nba_stats_rosters/rosters_2026.parquet": "basketball_release_ids/nba_stats_rosters_2026.parquet",
    "nba_crosswalk/nba_player_crosswalk_2026.parquet": "basketball_release_ids/nba_player_crosswalk_2026.parquet",
}


def _read_release(url: str) -> BytesIO:
    key = url.removeprefix("https://github.com/sportsdataverse/sportsdataverse-data/releases/download/")
    return BytesIO((_FIXTURES / _RELEASES[key]).read_bytes())


def _read_scoreboard(url: str, params: dict) -> requests.Response:
    assert url == "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard"
    assert params["dates"] == "20241201"
    response = requests.Response()
    response.url = url
    response.status_code = 200
    response._content = (_FIXTURES / "espn/scoreboard_nba.json").read_bytes()
    return response


def test_nba_recipes_run_in_order(monkeypatch, capsys):
    monkeypatch.setattr(_codegen_runtime, "_release_bytes", _read_release)
    monkeypatch.setattr(_codegen_runtime, "download", _read_scoreboard)
    section = _GUIDE.read_text(encoding="utf-8").split("## Check an NBA season across sources\n")[1].split("\n## ")[0]
    blocks = re.findall(r"```python\n(.*?)\n```", section, re.S)
    assert len(blocks) == 4
    namespace = {}
    for step, block in enumerate(blocks, start=1):
        exec(compile(block, f"{_GUIDE} step {step}", "exec"), namespace)

    games = namespace["games"]
    assert games.height == games["game_id"].n_unique() == 1329
    assert namespace["released"].height == namespace["live"].height == 10
    assert namespace["only_live"].is_empty() and namespace["only_released"].is_empty()

    players = namespace["players"]
    assert players.height == namespace["roster"].height == 36
    assert namespace["unmatched"].height == players["espn_athlete_id"].null_count() == 13
    assert players.filter(pl.col("player_id") == 1630596)["espn_athlete_id"].unique().to_list() == [4432158]
    assert namespace["on_date"].is_empty()
    assert "The season loaded" in capsys.readouterr().out
