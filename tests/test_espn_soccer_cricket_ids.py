"""Every ESPN soccer and cricket id column is a whole number, on every capture in the repo (NM-0897)."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.cricket import cricket_espn_parsers as cricket
from sportsdataverse.soccer import soccer_espn_parsers as soccer

FIX = Path(__file__).parent / "fixtures" / "espn"
#: capture file name (its first part) -> parser
PARSERS = {
    "soccer": {
        "scoreboard": soccer.parse_soccer_scoreboard,
        "standings": soccer.parse_soccer_standings,
        "summary": soccer.parse_soccer_summary,
        "teams": soccer.parse_soccer_teams,
        "team_roster": soccer.parse_soccer_team_roster,
    },
    "cricket": {
        "scoreboard": cricket.parse_cricket_scoreboard,
        "standings": cricket.parse_cricket_standings,
        "summary": cricket.parse_cricket_summary,
    },
}
CASES = [
    pytest.param(parser, path, id=f"{sport}-{path.parts[-3]}-{path.stem}")
    for sport, parsers in PARSERS.items()
    for name, parser in parsers.items()
    for path in sorted((FIX / sport).glob(f"*/site-v2/{name}*.json"))
]


def _frames(result) -> dict:
    return result if isinstance(result, dict) else {"": result}


def _id_cols(columns) -> list[str]:
    return [c for c in columns if c == "id" or c.endswith("_id")]


@pytest.mark.filterwarnings("ignore:ESPN soccer summary:UserWarning")
@pytest.mark.parametrize(("parser", "path"), CASES)
def test_every_id_column_is_int64(parser, path: Path) -> None:
    payload = json.loads(path.read_text(encoding="utf-8"))
    frames, pandas = _frames(parser(payload)), _frames(parser(payload, return_as_pandas=True))
    for name, df in frames.items():
        ids = _id_cols(df.columns)
        assert {c: df.schema[c] for c in ids} == dict.fromkeys(ids, pl.Int64), name
        for c in ids:  # the pandas frame carries the same ids, never 359.0
            assert isinstance(pandas[name][c].dtype, pd.Int64Dtype), (name, c)
            assert [None if v is pd.NA else v for v in pandas[name][c]] == df[c].to_list(), (name, c)


def test_the_captures_cover_every_parser() -> None:
    assert {p.values[0] for p in CASES} == {f for parsers in PARSERS.values() for f in parsers.values()}


def test_ids_keep_their_value() -> None:
    raw = json.loads((FIX / "soccer/eng.1/site-v2/scoreboard.json").read_text(encoding="utf-8"))
    df = soccer.parse_soccer_scoreboard(raw)
    assert [str(i) for i in df["event_id"]] == [e["id"] for e in raw["events"]]
    raw = json.loads((FIX / "soccer/eng.1/site-v2/summary.json").read_text(encoding="utf-8"))
    df = soccer.parse_soccer_summary(raw, section="lineups")
    want = [p["athlete"]["id"] for team in raw["rosters"] for p in team["roster"]]
    assert [str(i) for i in df["athlete_id"]] == want


def test_scoreboard_ids_join_summary_ids() -> None:
    folder = FIX / "soccer/eng.1/site-v2"
    teams = soccer.parse_soccer_teams(json.loads((folder / "teams.json").read_text(encoding="utf-8")))
    stats = soccer.parse_soccer_summary(
        json.loads((folder / "summary.json").read_text(encoding="utf-8")), section="team_stats"
    )
    assert stats.join(teams, on="team_id").height == stats.height == 2


def test_an_id_that_is_not_a_number_is_kept_and_named() -> None:
    from sportsdataverse.errors import SchemaDriftWarning

    raw = json.loads((FIX / "soccer/eng.1/site-v2/teams.json").read_text(encoding="utf-8"))
    raw["sports"][0]["leagues"][0]["teams"][0]["team"]["id"] = "s:600~t:1"
    with pytest.warns(SchemaDriftWarning, match="team_id"):
        df = soccer.parse_soccer_teams(raw)
    assert df.schema["team_id"] == pl.Utf8 and df["team_id"][0] == "s:600~t:1"
