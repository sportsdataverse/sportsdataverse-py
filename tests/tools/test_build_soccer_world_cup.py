"""The ``soccer_world_cup`` build on real 1930, 2010 and 2022 files (``tests/fixtures/soccer_world_cup/``)."""

from __future__ import annotations

import datetime as dt
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from tools import build_soccer_world_cup as build

FIXTURES = Path(__file__).parents[1] / "fixtures" / "soccer_world_cup"
SEASONS = [1930, 2010, 2022]


def _read(source: str, path: str) -> str:
    return gzip.decompress((FIXTURES / source / f"{path}.gz").read_bytes()).decode("utf-8")


@pytest.fixture(scope="module")
def tables() -> dict[str, pl.DataFrame]:
    return build.build_tables(_read, SEASONS)


def _one(df: pl.DataFrame, **where: object) -> dict:
    return df.row(by_predicate=pl.all_horizontal(pl.col(c) == v for c, v in where.items()), named=True)


def _events(df: pl.DataFrame, *columns: str, **where: object) -> list[tuple]:
    return df.filter(pl.all_horizontal(pl.col(c) == v for c, v in where.items())).select(columns).rows()


def test_rows_per_table_and_tournament(tables):
    rows = {t: [df.filter(pl.col("season") == s).height for s in SEASONS] for t, df in tables.items()}
    assert rows == {
        "matches": [18, 64, 64],
        "goals": [70, 145, 172],
        "lineups": [396, 1763, 1995],
        "bookings": [1, 270, 225],
        "shootouts": [0, 18, 41],
        "referees": [54, 192, 192],
        "squads": [261, 768, 863],
        "stadiums": [3, 10, 8],
    }
    assert all(dict(df.schema) == build.SCHEMAS[t] for t, df in tables.items())


def test_the_1930_final(tables):
    final = _one(tables["matches"], season=1930, stage="final")
    assert (final["game_id"], final["team1_id"], final["team2_id"]) == (197182, 212, 202)
    assert (final["team1"], final["team1_score"], final["team2_score"], final["winner"]) == ("Uruguay", 4, 2, "Uruguay")
    assert (final["team1_score_halftime"], final["team2_score_halftime"]) == (1, 2)
    assert (final["kickoff_local"], final["utc_offset"]) == ("14:15", "UTC-3")
    assert final["kickoff_utc"] == dt.datetime(1930, 7, 30, 17, 15, tzinfo=dt.timezone.utc)


def test_the_2010_final_counts_official_minutes_and_both_of_heitingas_yellows(tables):
    final = _one(tables["matches"], season=2010, stage="final")
    assert (final["game_id"], final["team1_score_90"], final["team2_score_90"]) == (264123, 0, 0)
    assert final["is_extra_time"] and not final["is_shootout"] and final["winner_id"] == 164
    goal = _one(tables["goals"], game_id=264123)
    assert (goal["player"], goal["minute"], goal["period"]) == ("Andres INIESTA", 116, 4)  # the source has 115
    cards = _events(tables["bookings"], "minute", "card", game_id=264123, player="John HEITINGA")
    assert cards == [(57, "yellow"), (109, "second_yellow")]


def test_the_2022_final_and_its_shootout(tables):
    final = _one(tables["matches"], season=2022, stage="final")
    assert (final["game_id"], final["winner_id"]) == (633850, 202)
    assert [final[f"team{i}_{c}"] for c in ("score", "score_90", "shootout_score") for i in (1, 2)] == [
        3,
        3,
        2,
        2,
        4,
        2,
    ]
    goals = _events(tables["goals"], "team", "minute", "is_penalty", game_id=633850)
    assert goals == [
        ("Argentina", 23, True),
        ("Argentina", 36, False),
        ("France", 80, True),
        ("France", 81, False),
        ("Argentina", 108, False),
        ("France", 118, True),
    ]
    kicks = _events(tables["shootouts"], "team", "is_scored", game_id=633850)
    assert [t for t, _ in kicks] == ["France", "Argentina"] * 4
    assert [ok for _, ok in kicks] == [True, True, False, True, False, True, True, True]


def test_an_own_goal_counts_for_the_other_team(tables):
    own = tables["goals"].filter((pl.col("season") == 2010) & (pl.col("is_own_goal") == True))
    assert own.select("team", "player", "player_team", "minute", "period").rows() == [
        ("Argentina", "PARK Chuyoung", "South Korea", 17, 1),
        ("Netherlands", "Daniel AGGER", "Denmark", 46, 2),
    ]


def test_dismissals_are_told_apart(tables):
    counts = tables["bookings"].group_by("season", "card").len()
    assert dict(((s, c), n) for s, c, n in counts.rows()) == {
        (1930, "red"): 1,
        (2010, "yellow"): 253,
        (2010, "second_yellow"): 8,
        (2010, "red"): 9,
        (2022, "yellow"): 221,
        (2022, "second_yellow"): 3,
        (2022, "red"): 1,
    }


def test_two_namesakes_in_one_squad_get_no_link(tables):
    unlinked = tables["lineups"].filter(pl.col("squad_name").is_null())
    assert unlinked["player"].to_list() == ["PAK Nam Chol"] * 3


@pytest.mark.parametrize(
    ("text", "season", "kwargs", "expected"),
    [
        ("45+2", 2022, {}, (45, 2)),
        ("115", 2010, {}, (116, None)),
        ("45", 2010, {}, (45, 1)),
        ("45", 2010, {"is_sub": True}, (46, None)),
        ("90", 2014, {"is_sub": True, "extra_time": True}, (91, None)),
        ("90+2", 2014, {}, (90, 3)),
        ("45", 1998, {"is_sub": True}, (46, None)),
        ("45", 1998, {}, (45, None)),
        ("121", 1994, {}, (120, 1)),
    ],
)
def test_clock(text, season, kwargs, expected):
    assert build.clock(text, season, "Anyone", **kwargs) == expected


def _edited(source: str, path: str, edit) -> build.Reader:
    return lambda s, p: edit(_read(s, p)) if (s, p) == (source, path) else _read(s, p)


def _drop_a_goal(text: str) -> str:
    data = json.loads(text)
    data["matches"][0]["goals1"].pop()
    return json.dumps(data)


@pytest.mark.parametrize(
    ("source", "path", "edit", "message"),
    [
        ("json", "1930/worldcup-full.json", _drop_a_goal, "goals add up to|goal minutes give"),
        ("espn", "1930", lambda t: t.replace("Uruguay", "Paraguay", 1), "ESPN events"),
        ("text", "more/1930_full.txt", lambda t: t.replace("\nFrance:", "\nFrancia:", 1), "do not follow"),
        ("text", "more/1930_squads.txt", lambda t: t + "\nnot a player\n", "unreadable line"),
    ],
)
def test_the_build_stops_on_a_source_that_disagrees(source, path, edit, message):
    with pytest.raises(SystemExit, match=message):
        build.build_tables(_edited(source, path, edit), [1930])


def test_write_lists_every_file_with_its_hash(tables, tmp_path):
    files = build.write(tables, tmp_path)
    assert {f.name for f in files} == {f"{t}.parquet" for t in build.SCHEMAS} | {"SHA256SUMS", "README.md"}
    assert pl.read_parquet(tmp_path / "goals.parquet").equals(tables["goals"])
    assert len((tmp_path / "SHA256SUMS").read_text().splitlines()) == len(build.SCHEMAS)
    assert "CC0 1.0" in (tmp_path / "README.md").read_text()
