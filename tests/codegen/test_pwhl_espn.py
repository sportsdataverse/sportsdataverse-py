"""Contract for the narrow ESPN surface alongside the original PWHL loaders.

The payloads are ESPN's own responses, captured 2026-12-22 (``tests/fixtures/espn/README.md``).
"""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import sportsdataverse
from sportsdataverse import pwhl
from sportsdataverse.pwhl import pwhl_analytics, pwhl_api, pwhl_espn_ext
from tools.codegen import generate, sources

FIXTURES = Path(__file__).parents[1] / "fixtures" / "espn"


def _capture(name):
    return json.loads((FIXTURES / f"{name}_pwhl.json").read_text(encoding="utf-8"))


def _parsed(name, capture, **kwargs):
    response = SimpleNamespace(json=lambda: _capture(capture))
    with patch("sportsdataverse._codegen_runtime.download", return_value=response):
        return getattr(pwhl, name)(**kwargs)


@pytest.mark.parametrize(
    ("short", "kwargs", "host_path", "endpoint", "params"),
    [
        ("scoreboard", {"dates": "20261217"}, "site/v2", "scoreboard", {"dates": "20261217", "limit": 500}),
        ("summary", {"event_id": "401935222"}, "site/v2", "summary", {"event": "401935222"}),
        ("teams_site", {}, "site/v2", "teams", {"limit": 1000}),
        ("standings", {"season": 2027}, "v2", "standings", {"season": 2027}),
    ],
)
def test_pwhl_espn_public_endpoint(short, kwargs, host_path, endpoint, params):
    payload = _capture(endpoint)
    name = f"espn_pwhl_{short}"
    function = getattr(pwhl, name)
    assert name in pwhl.__all__
    assert getattr(sportsdataverse, name) is function is getattr(pwhl_espn_ext, name)
    response = SimpleNamespace(json=lambda: payload)
    with patch("sportsdataverse._codegen_runtime.download", return_value=response) as download:
        assert function(return_parsed=False, **kwargs) == payload
    assert (
        download.call_args.kwargs["url"] == f"https://site.api.espn.com/apis/{host_path}/sports/hockey/pwhl/{endpoint}"
    )
    assert download.call_args.kwargs["params"] == params


def test_pwhl_espn_adds_only_the_verified_endpoints():
    assert set(pwhl_espn_ext.__all__) == {
        "espn_pwhl_scoreboard",
        "espn_pwhl_summary",
        "espn_pwhl_teams_site",
        "espn_pwhl_standings",
    }


def test_pwhl_espn_keeps_hockeytech_names_and_source():
    assert pwhl.pwhl_pbp is pwhl_api.pwhl_pbp
    assert pwhl.pwhl_game_shifts is pwhl_analytics.pwhl_game_shifts
    assert sources.resolve("pwhl_pbp", pwhl_api.__name__).key == "hockeytech"
    assert sources.resolve("espn_pwhl_summary", pwhl_espn_ext.__name__, api="espn_site_v2").key == "espn"


def test_pwhl_scoreboard_parses_the_real_games():
    df = _parsed("espn_pwhl_scoreboard", "scoreboard", dates="20261217")
    assert df.select("game_id", "away_abbreviation", "away_score", "home_abbreviation", "home_score").rows() == [
        (401935222, "VAN", "0", "MIN", "2"),
        (401935450, "SJ", "2", "HAM", "3"),
    ]
    assert df["status_type_short_detail"].to_list() == ["Final", "Final/SO"]
    assert df["season_year"].to_list() == [2027, 2027]


def test_pwhl_summary_parses_the_game_and_keeps_the_detail_frames_empty():
    """ESPN marks this game ``boxscoreAvailable: false``: the box and play frames are empty at the source."""
    competition = _capture("summary")["header"]["competitions"][0]
    assert competition["boxscoreAvailable"] is False
    frames = _parsed("espn_pwhl_summary", "summary", event_id="401935222")
    assert frames["header"].select("id", "season_year", "league_slug").rows() == [(401935222, 2027, "pwhl")]
    assert frames["standings"].height == 6
    for section in ("boxscore_player", "boxscore_team", "plays"):
        # No columns either: ESPN has shown none for this league, and the shared table's are basketball's.
        assert frames[section].shape == (0, 0), section


_TYPES = {"character": "String", "integer": "Int64", "double": "Float64", "logical": "Boolean"}


@pytest.mark.parametrize("name", ["scoreboard", "teams", "standings", "summary"])
def test_pwhl_documented_columns_are_the_parsed_ones(name):
    """The reference page lists what the parser returns for this league, not another sport's columns."""
    function = {"teams": "teams_site"}.get(name, name)
    parsed = _parsed(f"espn_pwhl_{function}", name)
    schema = generate.reference_schema(name, "pwhl")
    if name == "summary":
        documented = {frame["section"]: frame["columns"] for frame in schema["frames"]}
    else:
        documented = {name: schema["columns"]}
    frames = parsed if name == "summary" else {name: parsed}
    assert set(documented) == set(frames)
    for section, columns in documented.items():
        frame = frames[section]
        assert [c["name"] for c in columns] == frame.columns, section
        for column in columns:
            values = frame[column["name"]]
            # The shared scoreboard parser types a column ESPN never fills (all null) as String.
            if values.null_count() < frame.height:
                assert _TYPES[column["type"]] == str(values.dtype), (section, column["name"])


def test_pwhl_docs_name_no_missing_wrapper_and_the_end_year_season():
    assert "events" not in pwhl.espn_pwhl_scoreboard.__doc__
    assert "events" in sportsdataverse.nhl.espn_nhl_scoreboard.__doc__  # the shared text is untouched
    assert "2027 for the 2026-27 season" in generate._manual_col_desc("scoreboard", "season_year", "pwhl")
    assert "2027" not in generate._manual_col_desc("scoreboard", "season_year", "nhl")


def test_pwhl_teams_and_standings_agree_on_the_twelve_teams():
    teams = _parsed("espn_pwhl_teams_site", "teams")
    standings = _parsed("espn_pwhl_standings", "standings")
    assert teams.height == standings.height == teams["team_id"].n_unique() == 12
    assert dict(teams.select("team_id", "team_abbreviation").rows()) == dict(
        standings.select("team_id", "team_abbreviation").rows()
    )
    assert standings["group_abbreviation"].value_counts(sort=True)["count"].to_list() == [6, 6]


def test_pwhl_standings_columns_follow_the_leagues_points_system():
    """3 for a win, 2 for an overtime win, 1 for an overtime loss: a swapped stat column breaks a row."""
    standings = _parsed("espn_pwhl_standings", "standings")
    for row in standings.iter_rows(named=True):
        assert row["points"] == 3 * row["wins"] + 2 * row["ot_wins"] + row["ot_losses"], row
        assert row["games_played"] == row["wins"] + row["ot_wins"] + row["ot_losses"] + row["losses"], row
        assert row["point_differential"] == row["points_for"] - row["points_against"], row
