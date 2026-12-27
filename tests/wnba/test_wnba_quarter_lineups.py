"""WNBA games without a usable rotation start each period with the five its stored period box score lists.

Fixtures (``tests/fixtures/wnba_quarter_lineups``, README there; none synthetic): the raw payloads of six
games, unpacked into a raw store laid out like wehoop-wnba-stats-raw and read by the engine read-only, so
nothing here can reach stats.wnba.com.
"""

from __future__ import annotations

import copy
import gzip
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

import sportsdataverse.wnba.wnba_engine as W
from sportsdataverse.nba import nba_lineups
from sportsdataverse.nba.nba_lineups import (
    boxscore_home_away,
    parse_rotation_resultsets,
    players_on_court_from_quarter_boxscores,
    players_on_court_from_rotation,
)

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "wnba_quarter_lineups"
PERIODS = "boxscoretraditionalv3_period"
#: 2011, no rotation published: Seattle's third quarter starts with Sue Bird, who came back at half-time.
CHANGED = "1021100102"
#: 2007, no rotation published: the third period's box lists players its own plays contradict.
CONTRADICTED = "1020700066"
#: 2007, no rotation published: the plays alone put a reserve in one starter's place at tip-off.
STARTERS = "1020700067"
#: 2024 playoffs, rotation published: the oracle.
ORACLE = "1042400122"
#: game_id -> the id its plays give a player the box score lists under another: (play id, box score id).
TWO_IDS = {"1021300187": (1962936717, 203563), "1020800187": (1962936173, 201491)}
SIDES = {side: [f"{side}_player_{i}" for i in range(1, 6)] for side in ("home", "away")}


def _raw(game_id: str, endpoint: str) -> dict[str, Any]:
    return json.loads(gzip.decompress((FIX / game_id / f"{endpoint}.json.gz").read_bytes()))


@pytest.fixture
def store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The fixtures as a read-only raw store, ``{endpoint}/{season}/{game_id}.json``."""
    for f in FIX.glob("*/*.json.gz"):
        out = tmp_path / f.name.removesuffix(".json.gz") / f"20{f.parent.name[3:5]}" / f"{f.parent.name}.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(gzip.decompress(f.read_bytes()))
    monkeypatch.setenv("SDV_PY_WNBA_RAW_JSON_DIR", str(tmp_path))
    monkeypatch.setenv("SDV_PY_WNBA_RAW_JSON_READONLY", "1")
    return tmp_path


def _no_rotation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(W, "_fetch_rotation", lambda g: {})


def _drop_periods(store: Path) -> None:
    for f in (store / PERIODS).glob("*/*.json"):
        f.unlink()


def _fives(lineups: pl.DataFrame) -> list[dict[str, frozenset[int | None]]]:
    return [
        {side: frozenset(r[c] for c in cols) for side, cols in SIDES.items()}
        for r in lineups.sort("order_index").to_dicts()
    ]


def _off_the_floor(game_id: str, lineups: pl.DataFrame) -> list[int]:
    """The ids of the players who make a play in a row whose lineup lacks them."""
    raw_box = _raw(game_id, "boxscoretraditionalv3")
    home, _ = boxscore_home_away(raw_box)
    listed = {
        p["personId"] for side in ("homeTeam", "awayTeam") for p in raw_box["boxScoreTraditional"][side]["players"]
    }
    rows = W.wnba_enhanced_pbp(game_id).sort("order_index").to_dicts()
    return [
        r["person_id"]
        for r, five in zip(rows, _fives(lineups), strict=True)
        if r["person_id"] in listed
        and not r["is_substitution"]
        and r["person_id"] not in five["home" if r["team_id"] == home else "away"]
    ]


def test_a_period_starts_with_the_five_its_box_lists(store: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Without the box, three of the third quarter's plays belong to a player off the floor (observed); with it, none."""
    _no_rotation(monkeypatch)
    after = W.wnba_on_court(CHANGED)
    possessions = W.wnba_possessions(CHANGED)
    assert _off_the_floor(CHANGED, after) == []
    _drop_periods(store)
    before = W.wnba_on_court(CHANGED)
    assert len(_off_the_floor(CHANGED, before)) == 3
    period = before.sort("order_index")["period"].to_list()
    changed = {
        (p, s) for p, b, a in zip(period, _fives(before), _fives(after), strict=True) for s in SIDES if b[s] != a[s]
    }
    assert changed == {(3, "away")}
    old = W.wnba_possessions(CHANGED)
    assert old.height == possessions.height
    assert not old.equals(possessions)  # the possessions read the same periods


def test_the_period_boxes_bring_the_fallback_to_the_rotation(store: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Of 764 team rows, 683 match the rotation from the plays alone and 761 with the period boxes (observed)."""
    truth = _fives(W.wnba_on_court(ORACLE))
    _no_rotation(monkeypatch)
    with_boxes = _fives(W.wnba_on_court(ORACLE))
    _drop_periods(store)
    without = _fives(W.wnba_on_court(ORACLE))

    def agree(lineups: list[dict[str, frozenset[int | None]]]) -> int:
        return sum(a[s] == b[s] for a, b in zip(truth, lineups, strict=True) for s in SIDES)

    assert (2 * len(truth), agree(without), agree(with_boxes)) == (764, 683, 761)


def test_a_usable_rotation_never_reads_the_period_boxes(store: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def _unexpected(game_id: str) -> dict[int, dict]:
        raise AssertionError("the period boxes were read for a game with a rotation")

    monkeypatch.setattr(W, "_fetch_period_boxes", _unexpected)
    box = _raw(ORACLE, "boxscoretraditionalv3")
    home, away = boxscore_home_away(box)
    direct = players_on_court_from_rotation(
        W.wnba_enhanced_pbp(ORACLE),
        parse_rotation_resultsets(_raw(ORACLE, "gamerotation")),
        home_team_id=home,
        away_team_id=away,
        league_id="10",
    )
    assert W.wnba_on_court(ORACLE).equals(direct)


def test_a_box_its_own_plays_contradict_is_not_used(store: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The lineups are those of the plays alone. Taken at its word, the box leaves 48 plays (observed) to players off
    the floor."""
    _no_rotation(monkeypatch)
    guarded = W.wnba_on_court(CONTRADICTED)
    assert _off_the_floor(CONTRADICTED, guarded) == []
    with monkeypatch.context() as m:
        m.setattr(nba_lineups, "_plays_off_the_floor", lambda *a: 0)
        assert len(_off_the_floor(CONTRADICTED, W.wnba_on_court(CONTRADICTED))) == 48
    _drop_periods(store)
    assert _fives(guarded) == _fives(W.wnba_on_court(CONTRADICTED))


def test_the_first_period_starts_with_the_listed_starters(store: Path) -> None:
    """With no box for the first period, its five are the box score's starters, not an inference from its plays."""
    box = _raw(STARTERS, "boxscoretraditionalv3")
    home, away = boxscore_home_away(box)
    plays = W.wnba_enhanced_pbp(STARTERS)
    periods = {int(k): v for k, v in _raw(STARTERS, PERIODS).items() if int(k) > 1}
    starters = {
        side: frozenset(p["personId"] for p in box["boxScoreTraditional"][f"{side}Team"]["players"] if p["position"])
        for side in SIDES
    }
    assert [len(five) for five in starters.values()] == [5, 5]

    def first_five(raw_box: dict[str, Any] | None) -> dict[str, frozenset[int | None]]:
        lineups = players_on_court_from_quarter_boxscores(plays, periods, raw_box, home_team_id=home, away_team_id=away)
        return _fives(lineups)[0]

    assert first_five(box) == starters
    # Plays that begin with the second period don't open with the starters: they are inferred.
    later = plays.filter(pl.col("period") > 1)
    lineups = [
        players_on_court_from_quarter_boxscores(later, {}, raw_box, home_team_id=home, away_team_id=away)
        for raw_box in (box, None)
    ]
    assert _fives(lineups[0]) == _fives(lineups[1]) and _fives(lineups[0])[0] != starters
    assert first_five(None)["home"] - starters["home"] == {100722}  # the inference alone


@pytest.mark.parametrize("game_id", sorted(TWO_IDS))
def test_a_player_with_two_ids_holds_one_spot(store: Path, monkeypatch: pytest.MonkeyPatch, game_id: str) -> None:
    """The plays' own id for a player the box score lists under another is replaced, so nobody is on the floor twice."""
    play_id, box_id = TWO_IDS[game_id]
    box = _raw(game_id, "boxscoretraditionalv3")
    listed = {p["personId"] for side in ("homeTeam", "awayTeam") for p in box["boxScoreTraditional"][side]["players"]}
    raw_ids = {a["personId"] for a in _raw(game_id, "playbyplayv3")["game"]["actions"]}
    assert play_id in raw_ids and play_id not in listed and box_id in listed
    ids = set(W.wnba_enhanced_pbp(game_id)["person_id"].to_list())
    assert play_id not in ids and box_id in ids
    _no_rotation(monkeypatch)
    for five in _fives(W.wnba_on_court(game_id)):
        assert len(five["home"]) == len(five["away"]) == 5
        assert five["home"] | five["away"] <= listed


def test_the_period_boxes_come_from_the_store_only(
    store: Path, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A game without a file is ``{}``: read-only or not, with or without a store, and never a request."""

    def _no_request(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("a request was made")

    monkeypatch.setattr("socket.socket.connect", _no_request)
    assert sorted(W._fetch_period_boxes(CHANGED)) == [1, 2, 3, 4]
    assert W._fetch_period_boxes("1021100103") == {}  # read-only miss: no RawStoreMissError
    monkeypatch.setenv("SDV_PY_WNBA_RAW_JSON_READONLY", "0")
    assert W._fetch_period_boxes("1021100103") == {}
    assert not (store / PERIODS / "2011" / "1021100103.json").exists()  # and nothing is written
    monkeypatch.delenv("SDV_PY_WNBA_RAW_JSON_DIR")
    assert W._fetch_period_boxes(CHANGED) == {}


def test_a_damaged_period_file_leaves_only_its_usable_periods(store: Path) -> None:
    """A period that is not a number, or not a payload, is skipped: the play-by-play stands in for it."""
    path = store / PERIODS / "2011" / f"{CHANGED}.json"
    good = json.loads(path.read_text())
    path.write_text(json.dumps({**good, "2": [], "3": "x", "4": None, "error": {"a": 1}}))
    assert W._fetch_period_boxes(CHANGED) == {1: good["1"]}
    path.write_text(json.dumps([good]))
    assert W._fetch_period_boxes(CHANGED) == {}


@pytest.mark.parametrize(
    "damage",
    [
        {"boxScoreTraditional": "x"},
        {"homeTeam": "x"},
        {"players": "x"},
        {"players": [None]},
        {"players": [{"familyName": "Moore"}]},
        {"teamId": "x"},
    ],
    ids=["box", "team", "players", "player", "player-id", "team-id"],
)
def test_a_period_damaged_inside_is_skipped(
    store: Path, monkeypatch: pytest.MonkeyPatch, damage: dict[str, Any]
) -> None:
    """Damage below the payload's top level drops that period alone, and the lineups still build."""
    path = store / PERIODS / "2011" / f"{CHANGED}.json"
    good = json.loads(path.read_text())
    bad = copy.deepcopy(good["2"])
    box = bad["boxScoreTraditional"]
    if "boxScoreTraditional" in damage:
        bad.update(damage)
    elif "homeTeam" in damage:
        box.update(damage)
    else:
        box["homeTeam"].update(damage)
    path.write_text(json.dumps({**good, "2": bad}))
    assert W._fetch_period_boxes(CHANGED) == {int(k): v for k, v in good.items() if k != "2"}
    _no_rotation(monkeypatch)
    assert W.wnba_on_court(CHANGED).height > 0


def test_games_played_in_halves_have_no_period_boxes(store: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Before 2006 the store isn't even asked."""

    def _unexpected(*args: Any, **kwargs: Any) -> dict:
        raise AssertionError("the store was read")

    monkeypatch.setattr("sportsdataverse.nba.nba_possessions._through_raw_store", _unexpected)
    assert W._fetch_period_boxes("1020500101") == {}
