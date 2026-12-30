"""``nhl_game_pbp`` / ``nhl_web_pbp_to_full`` against the released play-by-play of the same games.

The payloads and shift charts are the captures of ``tests/fixtures/nhl_canon``; ``tests/fixtures/nhl_live_pbp`` has the
rows ``load_nhl_pbp_full`` gives for those games, and a game captured in its first period.
"""

from __future__ import annotations

import copy
import gzip
import importlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.errors import NoDataError
from sportsdataverse.nhl import nhl_game_pbp, nhl_shot_quality, nhl_web_pbp_to_full, nhl_xg
from tests.conftest import skip_if_no_live

FIX = Path(__file__).parent.parent / "fixtures"
MODELS = {"v1": FIX / "nhl_player_impact" / "xg_models", "v2": FIX / "nhl_player_impact" / "xg_v2_models"}
#: 2010-11 has no rink side in the feed; 2012020100 is a shootout, 2023020042 a penalty shot, 2026020001 an overtime.
GAMES = (2010020001, 2012020100, 2023020042, 2025020900, 2026020001)
NO_CHART = 2026020530
ADDED = ["xg", "home_win_prob", "away_win_prob"]
SHOTS = ["SHOT", "MISSED_SHOT", "GOAL"]


def _canon(game_id: int) -> dict[str, Any]:
    return json.loads(gzip.decompress((FIX / "nhl_canon" / f"{game_id}.json.gz").read_bytes()))


def _live(part: str = "pbp") -> Any:
    return json.loads(gzip.decompress((FIX / "nhl_live_pbp" / "live_2026020602.json.gz").read_bytes()))[part]


@pytest.fixture(scope="module")
def released() -> pl.DataFrame:
    return pl.read_parquet(FIX / "nhl_live_pbp" / "released.parquet")


@pytest.fixture(scope="module")
def players() -> pl.DataFrame:
    return pl.read_parquet(FIX / "nhl_live_pbp" / "players.parquet")


@pytest.fixture
def feed(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[Any]]:
    """The league's three sources answered from the captures; what was asked for is kept."""
    asked: dict[str, list[Any]] = {"pbp": [], "chart": [], "report": [], "sleep": []}

    def pbp(game_id: int, **_: object) -> dict[str, Any]:
        asked["pbp"].append(game_id)
        return _canon(game_id)["pbp"]

    def chart(cayenneExp: str, **_: object) -> dict[str, Any]:
        asked["chart"].append(cayenneExp)
        return {"data": _canon(int(cayenneExp.removeprefix("gameId=")))["shifts"]}

    def report(url: str, **_: object) -> SimpleNamespace:
        asked["report"].append(url)
        body = gzip.decompress((FIX / "nhl_live_pbp" / f"{url.rsplit('/', 1)[1]}.gz").read_bytes())
        return SimpleNamespace(status_code=200, text=body.decode("utf-8"))

    live = importlib.import_module("sportsdataverse.nhl.nhl_live_pbp")
    monkeypatch.setattr(importlib.import_module("sportsdataverse.nhl.nhl_api_web"), "nhl_web_pbp", pbp)
    monkeypatch.setattr(
        importlib.import_module("sportsdataverse.nhl.nhl_stats_rest"), "nhl_stats_rest_shiftcharts", chart
    )
    monkeypatch.setattr(live, "download", report)
    monkeypatch.setattr(live.time, "sleep", asked["sleep"].append)
    return asked


def _plays(pbp: pl.DataFrame) -> pl.DataFrame:
    return pbp.filter(pl.col("event_type") != "CHANGE")


def _changes(pbp: pl.DataFrame) -> list[tuple[Any, ...]]:
    """When and who, each player once: the released files name a player twice whose shift the chart lists twice."""
    changes = pbp.filter(pl.col("event_type") == "CHANGE").select("period", "game_seconds", "ids_on", "ids_off")
    return sorted((p, t, *(tuple(sorted(set(ids.split(", ")))) for ids in who)) for p, t, *who in changes.iter_rows())


@pytest.mark.parametrize("game_id", GAMES)
def test_every_column_is_the_released_one(released: pl.DataFrame, game_id: int) -> None:
    raw = _canon(game_id)
    got = nhl_web_pbp_to_full(raw["pbp"], raw["shifts"])
    want = released.filter(pl.col("game_id") == game_id).drop(ADDED)
    assert set(want.columns) < set(got.columns)
    # every play, in place, with the players on the ice
    assert_frame_equal(_plays(got).select(want.columns), _plays(want), check_exact=True)
    # and every line change, though two teams changing in one second can stand the other way round
    assert _changes(got) == _changes(want)


@pytest.mark.parametrize("model", ["v1", "v2"])
def test_expected_goals_are_those_of_the_released_plays(
    released: pl.DataFrame, players: pl.DataFrame, feed: dict[str, list[Any]], model: str
) -> None:
    got = nhl_game_pbp(GAMES, xg_model=model, players=players, model_dir=MODELS[model])
    want = released.filter(pl.col("game_id").is_in(GAMES))
    want = (
        nhl_xg(want, model_dir=MODELS["v1"]).sort("game_id", "event_idx")
        if model == "v1"
        else nhl_shot_quality(want, players, model_dir=MODELS["v2"])
    )
    keys = ["game_id", "period", "game_seconds", "event_type", "xg"]
    assert_frame_equal(got.select(keys), _plays(want).select(keys), check_exact=True)
    assert got["xg"].count() > 380
    # nothing but the plays was asked for, once a game and with a pause between two
    assert feed == {"pbp": list(GAMES), "chart": [], "report": [], "sleep": [0.25] * 4}


def test_the_players_on_the_ice_do_not_move_the_expected_goals(
    players: pl.DataFrame, feed: dict[str, list[Any]]
) -> None:
    bare = nhl_game_pbp(2026020001, players=players, model_dir=MODELS["v2"])
    full = nhl_game_pbp(2026020001, players=players, model_dir=MODELS["v2"], include_shifts=True)
    assert bare.columns == full.columns and bare.height < full.height
    assert _plays(full)["xg"].equals(bare["xg"])
    assert bare["home_on_1"].null_count() == bare.height
    assert feed["chart"] == ["gameId=2026020001"] and not feed["report"]


def test_the_time_on_ice_reports_stand_in_for_an_empty_chart(
    released: pl.DataFrame, players: pl.DataFrame, feed: dict[str, list[Any]]
) -> None:
    got = nhl_game_pbp(NO_CHART, include_shifts=True, players=players, model_dir=MODELS["v2"])
    want = released.filter(pl.col("game_id") == NO_CHART)
    assert [url.rsplit("/", 2)[1:] for url in feed["report"]] == [
        ["20262027", "TH020530.HTM"],
        ["20262027", "TV020530.HTM"],
    ]
    assert _changes(got) == _changes(want) and len(_changes(got)) == 489
    # the league has added one play since the release
    ice = [c for c in want.columns if "_on_" in c or c.endswith(("_goalie", "home_goalie_id", "away_goalie_id"))]
    key = ["period", "game_seconds", "description", "x", "y"]
    here, was = _plays(got).unique(key, keep="none", maintain_order=True), _plays(want)
    both = here.join(was, on=key, how="inner", nulls_equal=True, maintain_order="left", suffix="_was")
    assert both.height == 343 == was.height
    assert_frame_equal(both.select(ice), both.select(pl.col(f"{c}_was").alias(c) for c in ice))


def test_without_a_report_the_ice_is_unknown(
    players: pl.DataFrame, feed: dict[str, list[Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(url: str, **_: object) -> None:
        raise NoDataError(url)

    monkeypatch.setattr(importlib.import_module("sportsdataverse.nhl.nhl_live_pbp"), "download", refuse)
    with pytest.warns(UserWarning, match=f"no shifts for game {NO_CHART} yet"):
        got = nhl_game_pbp(NO_CHART, include_shifts=True, players=players, model_dir=MODELS["v2"])
    assert set(got["event_type"]).isdisjoint({"CHANGE"})
    assert got["home_goalie"].null_count() == got.height
    assert got["xg"].count() > 70


def test_a_shift_listed_twice_counts_once() -> None:
    # A real chart lists shifts twice now and then; the released files then lose the player for the rest of the game.
    raw = _canon(2026020001)
    twice = [*raw["shifts"], *(s for s in raw["shifts"] if s["period"] == 1 and s["startTime"] == "00:00")]
    assert len(twice) > len(raw["shifts"])
    assert nhl_web_pbp_to_full(raw["pbp"], twice).equals(nhl_web_pbp_to_full(raw["pbp"], raw["shifts"]))


def test_a_game_in_progress(players: pl.DataFrame) -> None:
    raw = _live()
    assert raw["gameState"] == "LIVE"
    pbp = nhl_web_pbp_to_full(raw)
    assert pbp.height == len(raw["plays"]) == 99
    assert set(pbp["period"]) == {1} and pbp["game_seconds"].max() == 17 * 60 + 11
    assert pbp.select("home_score", "away_score").row(-1) == (raw["homeTeam"]["score"], raw["awayTeam"]["score"])
    scored = nhl_shot_quality(pbp, players, model_dir=MODELS["v2"])
    shots = scored.filter(pl.col("event_type").is_in(SHOTS))
    assert shots.height > 20 and shots["xg"].null_count() == 0
    assert_frame_equal(nhl_web_pbp_to_full({**raw, "gameState": "OFF"}), pbp)

    # Later plays change nothing before them: the first half of the feed gives the first half of the frame.
    half = {**raw, "plays": sorted(raw["plays"], key=lambda p: p["sortOrder"])[:50]}
    early = nhl_shot_quality(nhl_web_pbp_to_full(half), players, model_dir=MODELS["v2"])
    columns = ["sort_order", "event_type", "home_score", "strength_state", "x_fixed", "xg"]
    assert_frame_equal(early.select(columns), scored.select(columns).join(early.select("sort_order"), on="sort_order"))


def test_the_ice_is_unknown_where_the_chart_of_a_game_in_progress_ends() -> None:
    # The chart lists a shift once it is over: with the plays at 17:11 its last shift ended at 06:51.
    raw, chart = _live(), _live("shifts")
    assert max(shift["endTime"] for shift in chart) == "06:51"
    pbp = nhl_web_pbp_to_full(raw, chart)
    assert _plays(pbp).height == 99
    known = pbp.filter(pl.col("home_on_1").is_not_null())
    assert known["event_idx"].to_list() == list(range(1, 83))  # the opening shifts are two rows, one a team
    assert known.select("period_time", "event_type").row(-1) == ("05:51", "HIT")
    for side in ("home", "away"):
        on = pl.sum_horizontal(pl.col(f"{side}_on_{i}_id").is_not_null() for i in range(1, 8))
        assert _plays(known).filter(on != pl.col(f"{side}_skaters")).height == 0
        assert known[f"{side}_goalie"].null_count() == 0
    rest = pbp.slice(83)
    assert "CHANGE" not in rest["event_type"]
    ice = [c for c in pbp.columns if "_on_" in c or c.startswith(("home_goalie", "away_goalie")) and "_in" not in c]
    assert rest.select(ice).null_count().row(0) == (rest.height,) * 32
    # the same chart in a finished game is read to its end
    assert nhl_web_pbp_to_full({**raw, "gameState": "OFF"}, chart).height > pbp.height


@pytest.mark.parametrize("model", ["v1", "v2"])
def test_a_shot_sent_before_its_location_waits_for_its_score(
    players: pl.DataFrame, monkeypatch: pytest.MonkeyPatch, model: str
) -> None:
    raw = _live()
    web = importlib.import_module("sportsdataverse.nhl.nhl_api_web")
    monkeypatch.setattr(web, "nhl_web_pbp", lambda *_, **__: raw)

    def unscored() -> list[int]:
        got = nhl_game_pbp(2026020602, xg_model=model, players=players, model_dir=MODELS[model])
        return got.filter(pl.col("event_type").is_in(SHOTS) & pl.col("xg").is_null())["sort_order"].to_list()

    before = unscored()
    shot = [p for p in raw["plays"] if p["typeDescKey"] == "shot-on-goal"][-1]
    del shot["details"]["xCoord"], shot["details"]["yCoord"]
    assert shot["sortOrder"] not in before
    assert unscored() == sorted([*before, shot["sortOrder"]])


def test_the_feed_names_a_shootout_in_a_game_of_the_playoffs() -> None:
    # The 2020 round robin: the game id says playoffs, whose fifth period would be an overtime.
    pbp = nhl_web_pbp_to_full(_canon(2019030016)["pbp"])
    assert pbp.filter(pl.col("period") == 5)["period_type"].unique().to_list() == ["SHOOTOUT"]


def test_the_rink_side_comes_from_the_shots_when_the_feed_has_none() -> None:
    raw = _canon(2025020900)["pbp"]
    bare = copy.deepcopy(raw)
    for play in bare["plays"]:
        play.pop("homeTeamDefendingSide", None)
    drop = "home_team_defending_side"
    assert nhl_web_pbp_to_full(bare).drop(drop).equals(nhl_web_pbp_to_full(raw).drop(drop))


def test_a_game_that_has_not_started_has_no_rows(players: pl.DataFrame, monkeypatch: pytest.MonkeyPatch) -> None:
    raw = {**_live(), "gameState": "FUT", "plays": []}
    monkeypatch.setattr(importlib.import_module("sportsdataverse.nhl.nhl_api_web"), "nhl_web_pbp", lambda *_, **__: raw)
    for model in ("v1", "v2"):
        got = nhl_game_pbp(2026020602, xg_model=model, include_shifts=True, players=players, model_dir=MODELS[model])
        assert got.height == 0 and got.schema["xg"] == pl.Float64
        assert got.drop("xg").schema == nhl_web_pbp_to_full([]).schema


def test_a_chart_without_one_of_the_teams_is_not_used(
    players: pl.DataFrame, feed: dict[str, list[Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = _canon(NO_CHART)["pbp"]
    home = raw["homeTeam"]["id"]
    skater = next(s["playerId"] for s in raw["rosterSpots"] if s["teamId"] == home)
    shift = {"gameId": NO_CHART, "playerId": skater, "teamId": home, "period": 1, "typeCode": 517}
    one = [{**shift, "startTime": "00:00", "endTime": "00:40", "duration": "00:40"}]
    rest = importlib.import_module("sportsdataverse.nhl.nhl_stats_rest")
    for rows in (one, [{**one[0], "typeCode": 505}]):  # one team, and a goal alone
        monkeypatch.setattr(rest, "nhl_stats_rest_shiftcharts", lambda rows=rows, **_: {"data": rows})
        feed["report"].clear()
        got = nhl_game_pbp(NO_CHART, include_shifts=True, players=players, model_dir=MODELS["v2"])
        assert len(feed["report"]) == 2 and len(_changes(got)) == 489


def test_a_game_asked_for_twice_is_there_once(feed: dict[str, list[Any]], players: pl.DataFrame) -> None:
    for model in ("v1", "v2"):
        ids = np.array([2023020042, 2023020042])
        got = nhl_game_pbp(ids, xg_model=model, players=players, model_dir=MODELS[model])
        assert got.height == 291
        assert got.equals(nhl_game_pbp(ids[0], xg_model=model, players=players, model_dir=MODELS[model]))
    raw = _canon(2023020042)["pbp"]
    assert nhl_web_pbp_to_full([{**raw, "plays": raw["plays"][:9]}, {}, raw]).height == 291


def test_a_player_the_game_does_not_list_is_named_by_id() -> None:
    raw = _canon(2025020900)["pbp"]
    bare = nhl_web_pbp_to_full({**raw, "rosterSpots": []})
    assert not bare["description"].str.contains("None").any()
    goal = bare.filter(pl.col("event_type") == "GOAL").row(0, named=True)
    assert goal["description"].startswith(f"{goal['event_player_1_id']} ")
    assert goal["event_player_1_name"] is None


def test_a_players_frame_without_the_shooting_side_is_refused(
    feed: dict[str, list[Any]], players: pl.DataFrame
) -> None:
    with pytest.raises(ValueError, match="needs the columns shoots_catches"):
        nhl_game_pbp(2025020900, players=players.drop("shoots_catches"), model_dir=MODELS["v2"])


def test_a_player_no_roster_lists_is_still_scored(feed: dict[str, list[Any]], players: pl.DataFrame) -> None:
    nobody = players.clear()
    got = nhl_game_pbp(2025020900, players=nobody, model_dir=MODELS["v2"])
    assert got["xg"].count() == nhl_game_pbp(2025020900, players=players, model_dir=MODELS["v2"])["xg"].count() > 80


def test_pandas_keeps_ids_whole(feed: dict[str, list[Any]], players: pl.DataFrame) -> None:
    got = nhl_game_pbp("2025020900", players=players, model_dir=MODELS["v2"], return_as_pandas=True)
    assert str(got["event_player_1_id"].dtype) == "Int64"
    assert len(nhl_web_pbp_to_full(_live(), return_as_pandas=True)) == 99


def test_an_unknown_model_is_refused_before_a_request(feed: dict[str, list[Any]]) -> None:
    with pytest.raises(ValueError, match="xg_model must be 'v1' or 'v2', not 'v3'"):
        nhl_game_pbp(2025020900, xg_model="v3")
    assert not feed["pbp"]


@skip_if_no_live
def test_live() -> None:
    got = nhl_game_pbp(2026020001, include_shifts=True)
    assert got["xg"].count() == 55
    assert got["home_goalie"].count() > 800


@pytest.mark.parametrize("game_id", GAMES)
def test_native_id_preserves_released_ordinals_and_shifts(game_id: int) -> None:
    capture = _canon(game_id)
    raw, shifts = capture["pbp"], capture["shifts"]
    expected = {p["sortOrder"]: p["eventId"] for p in raw["plays"]}
    plain = nhl_web_pbp_to_full(raw, shifts)
    enriched = nhl_web_pbp_to_full(raw, shifts, include_source_event_id=True)
    assert_frame_equal(plain, enriched.drop("source_event_id"), check_exact=True)
    assert enriched.schema["source_event_id"] == pl.Int64
    assert enriched["event_idx"].equals(enriched["event_id"])
    assert enriched["event_idx"].to_list() == list(range(enriched.height))
    assert enriched.height > len(expected) == len(raw["plays"]) == _plays(enriched).height
    for kind, order, native in enriched.select("event_type", "sort_order", "source_event_id").iter_rows():
        assert native == (None if kind == "CHANGE" else expected[order])


@pytest.mark.parametrize("model", ["v1", "v2"])
def test_native_id_with_expected_goals(feed: dict[str, list[Any]], players: pl.DataFrame, model: str) -> None:
    games = GAMES[:2]
    enriched = nhl_game_pbp(
        games,
        players=players,
        model_dir=MODELS[model],
        xg_model=model,
        include_shifts=True,
        include_source_event_id=True,
    )
    plain = nhl_game_pbp(games, players=players, model_dir=MODELS[model], xg_model=model, include_shifts=True)
    assert_frame_equal(plain, enriched.drop("source_event_id"), check_exact=True)
    assert not _plays(enriched).select("game_id", "source_event_id").is_duplicated().any()


@pytest.mark.parametrize("bad", [None, True, 1.0, "1", 0, -1, 2**63])
def test_native_id_rejects_malformed_before_coercion(bad: Any) -> None:
    raw = _canon(GAMES[0])["pbp"]
    raw["plays"][0]["eventId"] = bad
    with pytest.raises(ValueError, match="invalid eventId"):
        nhl_web_pbp_to_full(raw, include_source_event_id=True)


def test_native_id_duplicates_empty_snapshot_and_live_chart() -> None:
    raw = _live()
    live = nhl_web_pbp_to_full(raw, include_source_event_id=True, return_as_pandas=True)
    assert set(live["source_event_id"]) == {p["eventId"] for p in raw["plays"]}
    empty = nhl_web_pbp_to_full([raw, {**raw, "plays": []}], include_source_event_id=True)
    assert empty.is_empty() and empty.schema["source_event_id"] == pl.Int64
    with pytest.raises(ValueError, match="expected a plays list"):
        nhl_web_pbp_to_full({**raw, "plays": None}, include_source_event_id=True)
    raw["plays"][0]["eventId"] = raw["plays"][1]["eventId"]
    with pytest.raises(ValueError, match="duplicate eventId"):
        nhl_web_pbp_to_full(raw, include_source_event_id=True)


def test_native_game_lookup_cannot_accept_another_game(monkeypatch: pytest.MonkeyPatch) -> None:
    module = importlib.import_module("sportsdataverse.nhl.nhl_api_web")
    payload = _canon(GAMES[0])["pbp"]
    monkeypatch.setattr(module, "nhl_web_pbp", lambda *args, **kwargs: payload)
    with pytest.raises(ValueError, match="mismatched NHL game id"):
        nhl_game_pbp(GAMES[1], include_source_event_id=True)
    with pytest.raises(ValueError, match="invalid NHL game id"):
        nhl_web_pbp_to_full({**payload, "id": float(payload["id"])}, include_source_event_id=True)


def test_native_id_pandas_shift_nulls_and_payload_precedence() -> None:
    capture = _canon(GAMES[0])
    raw = capture["pbp"]
    got = nhl_web_pbp_to_full(
        [{**raw, "plays": raw["plays"][:8]}, raw],
        capture["shifts"],
        include_source_event_id=True,
        return_as_pandas=True,
    )
    assert str(got["source_event_id"].dtype) == "Int64"
    assert got["source_event_id"].isna().equals(got["event_type"] == "CHANGE")
    assert set(got["source_event_id"].dropna()) == {play["eventId"] for play in raw["plays"]}


@pytest.mark.parametrize("game_id", GAMES)
def test_player_slots_follow_the_event_and_roster(game_id):
    from sportsdataverse.nhl.nhl_live_pbp import _Game, _play_row

    fields = {
        "goal": [("scoringPlayerId", "Scorer"), ("assist1PlayerId", "Assist"), ("assist2PlayerId", "Assist")],
        "penalty": [
            ("committedByPlayerId", "PenaltyOn"),
            ("drawnByPlayerId", "DrewBy"),
            ("servedByPlayerId", "ServedBy"),
        ],
        "blocked-shot": [("shootingPlayerId", "Shooter"), ("blockingPlayerId", "Blocker")],
    }
    payload = _canon(game_id)["pbp"]
    game = _Game(payload)
    roster = {spot["playerId"] for spot in payload["rosterSpots"]}
    checked = 0
    for play in payload["plays"]:
        if play["typeDescKey"] not in fields:
            continue
        row = _play_row(game, play)
        for slot, (field, label) in enumerate(fields[play["typeDescKey"]], 1):
            player_id = play["details"].get(field)
            assert row[f"event_player_{slot}_id"] == player_id
            if player_id is not None:
                checked += 1
                assert player_id in roster
                assert row[f"event_player_{slot}_type"] == label
    assert checked > 0
