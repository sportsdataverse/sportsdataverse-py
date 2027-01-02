"""Offline tests for the Fox / Yahoo / CBS history harvester (real captured payloads)."""

from __future__ import annotations

import gzip
import json
from datetime import date
from pathlib import Path
from typing import Any, Dict, List

import pytest

from sportsdataverse import _crosswalk_history as xh
from sportsdataverse.errors import AssetFetchError

FIX = Path(__file__).parent / "fixtures" / "crosswalk_history"


def _load(name: str) -> Any:
    return json.loads((FIX / name).read_text())


@pytest.fixture(autouse=True)
def _fast(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("XWALK_RPS", "1000")
    monkeypatch.setattr(xh, "_today", lambda: date(2026, 10, 11))


def test_season_windows_follow_sdv_season_labels() -> None:
    assert xh.season_window("nba", 2025) == (date(2024, 10, 15), date(2025, 6, 30))
    assert xh.season_window("nba", 2021)[0] == date(2020, 12, 10)  # the late COVID start
    assert xh.season_window("mbb", 2025) == (date(2024, 11, 1), date(2025, 4, 12))
    assert xh.season_window("wnba", 2025) == (date(2025, 5, 1), date(2025, 10, 31))
    assert xh.season_window("nfl", 2024)[1] == date(2025, 2, 20)


def test_et_date_converts_utc_to_eastern() -> None:
    assert xh._et_date("2024-11-15T00:30:00Z") == date(2024, 11, 14)  # 7:30 pm ET the day before
    assert xh._et_date("2024-10-22T18:30:00-05:00") == date(2024, 10, 22)
    assert xh._et_date("20250617") == date(2025, 6, 17)
    assert xh._et_date(None) is None


def test_store_is_atomic_refuses_empty_and_remembers_misses(tmp_path: Path) -> None:
    store = xh.Store(tmp_path, "fox", "nba")
    with pytest.raises(ValueError):
        store.put("event_data", 2025, "1", {}, gz=True)
    assert not store.has("event_data", 2025, "1")
    p = store.put("event_data", 2025, "1", {"header": {"id": 1}}, gz=True)
    assert p.name == "1.json.gz" and json.loads(gzip.decompress(p.read_bytes())) == {"header": {"id": 1}}
    assert store.has("event_data", 2025, "1") and store.load("event_data", 2025, "1") == {"header": {"id": 1}}
    assert not list(p.parent.glob(".*tmp*"))
    store.miss("event_data", 2025, "2", "404")
    assert xh.Store(tmp_path, "fox", "nba").has("event_data", 2025, "2")  # read back from _missing.tsv


def test_fox_events_keep_only_in_window_games() -> None:
    raw = _load("fox_nba_scores_segment_20241114.json")
    games, dropped = xh._fox_events(raw, xh.season_window("nba", 2025))
    assert games and dropped == 0
    assert all(g["date"] == "2024-11-14" and g["final"] for g in games)
    # the same answer offered for another season is the current-season trap: all dropped
    games, dropped = xh._fox_events(raw, xh.season_window("nba", 2019))
    assert games == [] and dropped > 0


def test_fox_events_fetch_a_box_only_for_a_played_game() -> None:
    # A canceled or postponed game is settled (eventStatus 3) but not final: its box would be empty and,
    # once stored, never fetched again. It still counts as settled, so the page is not listed again.
    page = Path(__file__).parent / "fixtures/crosswalk_alt/raw/fox/wbb/scores_segment/2021/20201207.json"
    games, _ = xh._fox_events(json.loads(page.read_text()), xh.season_window("wbb", 2021))
    assert {g["id"]: (g["final"], g["settled"]) for g in games} == {
        "304183": (False, True),  # CANCELLED
        "304184": (False, True),  # POSTPONED
        "304185": (True, True),  # FINAL
    }


def test_fox_listing_resumes_without_requests(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import sportsdataverse.providers.fox.fox_api as fox_api

    raw = _load("fox_nba_scores_segment_20241114.json")
    calls: List[str] = []

    def fake(sport: str, segment_id: str, **kwargs: Any) -> Dict[str, Any]:
        calls.append(segment_id)
        return raw if segment_id == "20241114" else {}

    monkeypatch.setattr(fox_api, "fox_api_league_scores_segment", fake)
    monkeypatch.setattr(xh, "_sweep_dates", lambda window: [date(2024, 11, 13), date(2024, 11, 14)])
    store = xh.Store(tmp_path, "fox", "nba")
    games = xh.fox_listing(store, xh.Pacer("fox"), "nba", 2025, refresh=False)
    assert calls == ["20241113", "20241114"] and games
    assert store.missing("scores_segment", 2025) == {"20241113": "no-events"}
    pacer = xh.Pacer("fox")
    assert xh.fox_listing(xh.Store(tmp_path, "fox", "nba"), pacer, "nba", 2025, refresh=False) == games
    assert pacer.n == 0 and calls == ["20241113", "20241114"]


def test_yahoo_listing_games_and_box_checks() -> None:
    listed = xh._yahoo_games(_load("yahoo_nba_game_ids_by_date_20250617_20250623.json"))
    assert listed and all(g["gameId"].startswith("nba.g.2025") for g in listed)
    box = _load("yahoo_nba_playbook_boxscore_2024102202_trimmed.json")
    window = xh.season_window("nba", 2025)
    assert xh._payload_problem("yahoo", "nba", "playbook_boxscore", box, "nba.g.2024102202", 2025, window) is None
    # Yahoo keys NBA 2024-25 as season 2024; the same payload filed under 2026 is a mismatch
    problem = xh._payload_problem("yahoo", "nba", "playbook_boxscore", box, "nba.g.2024102202", 2026, window)
    assert problem == "season-mismatch:2024"
    assert xh.box_players("yahoo", box) == 5


def test_yahoo_cfb_lists_one_date_at_a_time(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import sportsdataverse.providers.yahoo.yahoo_shangrila as shangrila

    calls: List[Dict[str, Any]] = []

    def fake(**kwargs: Any) -> Dict[str, Any]:
        calls.append(kwargs)
        day = kwargs["dates"]
        game = {"gameId": f"ncaaf.g.{day.replace('-', '')}01", "startTime": f"{day}T12:00:00-05:00", "status": "FINAL"}
        return {"data": {"leagues": [{"games": [game]}]}}

    monkeypatch.setattr(shangrila, "yahoo_league_game_ids_by_date", fake)
    monkeypatch.setattr(xh, "_sweep_dates", lambda window: [date(2024, 11, 29), date(2024, 11, 30)])
    store = xh.Store(tmp_path, "yahoo", "cfb")
    games = xh.yahoo_listing(store, xh.Pacer("yahoo"), "cfb", 2024, refresh=False)
    # ncaaf ignores startRange/endRange: one dates= request per day, no range parameters
    assert [c["dates"] for c in calls] == ["2024-11-29", "2024-11-30"]
    assert not any("start_range" in c or "end_range" in c for c in calls)
    assert sorted(g["date"] for g in games) == ["2024-11-29", "2024-11-30"]
    assert store.has("game_ids_by_date", 2024, "20241130")


def test_yahoo_cfb_by_date_ignores_a_stored_range_listing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A range page stored by the old code is never read for a by-date league: both days are fetched."""
    import sportsdataverse.providers.yahoo.yahoo_shangrila as shangrila

    calls: List[str] = []

    def fake(**kwargs: Any) -> Dict[str, Any]:
        calls.append(kwargs["dates"])
        day = kwargs["dates"]
        game = {"gameId": f"ncaaf.g.{day.replace('-', '')}01", "startTime": f"{day}T12:00:00-05:00", "status": "FINAL"}
        return {"data": {"leagues": [{"games": [game]}]}}

    monkeypatch.setattr(shangrila, "yahoo_league_game_ids_by_date", fake)
    monkeypatch.setattr(xh, "_sweep_dates", lambda window: [date(2024, 11, 29), date(2024, 11, 30)])
    store = xh.Store(tmp_path, "yahoo", "cfb")
    stale = {"gameId": "ncaaf.g.2024082401", "startTime": "2024-08-24T12:00:00-05:00", "status": "FINAL"}
    store.put("game_ids_by_date", 2024, "20241129_20241130", {"data": {"leagues": [{"games": [stale]}]}}, gz=False)
    xh.yahoo_listing(store, xh.Pacer("yahoo"), "cfb", 2024, refresh=False)
    assert calls == ["2024-11-29", "2024-11-30"]


def test_yahoo_cfb_off_date_listing_is_not_stored(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """If Yahoo ignores ``dates=`` and answers with another day's games, nothing is filed under that day."""
    import sportsdataverse.providers.yahoo.yahoo_shangrila as shangrila

    def fake(**kwargs: Any) -> Dict[str, Any]:  # always the season opener, whatever date was asked for
        game = {"gameId": "ncaaf.g.2024082401", "startTime": "2024-08-24T12:00:00-05:00", "status": "FINAL"}
        return {"data": {"leagues": [{"games": [game]}]}}

    monkeypatch.setattr(shangrila, "yahoo_league_game_ids_by_date", fake)
    monkeypatch.setattr(xh, "_sweep_dates", lambda window: [date(2024, 11, 30)])
    store = xh.Store(tmp_path, "yahoo", "cfb")
    games = xh.yahoo_listing(store, xh.Pacer("yahoo"), "cfb", 2024, refresh=False)
    assert games == []
    assert not store.has("game_ids_by_date", 2024, "20241130")


def test_cbs_envelope_and_box_players() -> None:
    window = xh.season_window("nfl", 2024)
    envelope = _load("cbs_cfb_game_boxscore_2168097_404_envelope.json")
    assert xh._payload_problem("cbs", "cfb", "game_boxscore", envelope, "2168097", 2015, window) == "cbs-404-envelope"
    box = _load("cbs_nfl_game_boxscore_29375848_trimmed.json")
    assert xh._payload_problem("cbs", "nfl", "game_boxscore", box, "29375848", 2024, window) is None
    assert xh.box_players("cbs", box) >= 4


def test_cbs_game_jobs_fetch_plays_unless_enhanced_is_explicitly_false() -> None:
    """The NFL scoreboard's new markup carries no ``enhanced`` flag (None), so plays must still be
    attempted; only a card that explicitly says ``enhanced=False`` (CFB old markup) is skipped.
    This is what unstuck the 0-NFL-plays gap from 2026-12 (the lister returned 0 cards once the
    old ``data-abbrev`` markup went away, and any listed game then had ``enhanced`` None)."""
    games = [
        {"id": "1", "enhanced": None, "final": True},  # new NFL markup: unknown -> attempt
        {"id": "2", "enhanced": True, "final": True},  # CFB old markup, enhanced
        {"id": "3", "enhanced": False, "final": True},  # CFB old markup, not enhanced -> skip plays
    ]
    jobs = xh._game_jobs("cbs", "nfl", 2026, games)
    play_ids = [g["id"] for ep, g in jobs if ep == "game_scoring_plays"]
    assert play_ids == ["1", "2"]


def test_pacer_stops_on_403_and_keeps_going_on_404(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.errors import NoDataError

    pacer = xh.Pacer("cbs")

    def missing() -> Any:
        raise NoDataError("gone")

    assert pacer.call("x", missing) == ("none", None)

    def blocked() -> Any:
        raise AssetFetchError("api.cbssports.com/napi answered HTTP 403 with a non-JSON body")

    with pytest.raises(xh.HarvestBlocked):
        pacer.call("y", blocked)


def test_pacer_rate_comes_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("XWALK_RPS")
    assert xh.Pacer("cbs").rps == 0.5 and xh.Pacer("fox").rps == 1.0
    monkeypatch.setenv("XWALK_YAHOO_RPS", "0.8")
    assert xh.Pacer("yahoo").rps == 0.8


def test_fox_box_season_check_and_players() -> None:
    box = _load("fox_nba_event_data_42022_trimmed.json")
    assert xh._payload_problem("fox", "nba", "event_data", box, "42022", 2025, xh.season_window("nba", 2025)) is None
    problem = xh._payload_problem("fox", "nba", "event_data", box, "42022", 2019, xh.season_window("nba", 2019))
    assert problem == "season-mismatch:2024-10-15"
    assert xh.box_players("fox", box) == 25


def test_yahoo_cfb_season_page_with_the_day_is_still_rejected(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A season page that also holds the asked-for day's games is not a listing of that day, nor is a capped one."""
    import sportsdataverse.providers.yahoo.yahoo_shangrila as shangrila

    def season_page(**kwargs: Any) -> Dict[str, Any]:
        days = ["2024-08-31", "2024-09-07", "2024-09-14"]  # the asked-for day plus later ones
        games = [
            {"gameId": f"ncaaf.g.{d.replace('-', '')}01", "startTime": f"{d}T12:00:00-05:00", "status": "FINAL"}
            for d in days
        ]
        return {"data": {"leagues": [{"games": games}]}}

    monkeypatch.setattr(shangrila, "yahoo_league_game_ids_by_date", season_page)
    monkeypatch.setattr(xh, "_sweep_dates", lambda window: [date(2024, 8, 31)])
    store = xh.Store(tmp_path, "yahoo", "cfb")
    assert xh.yahoo_listing(store, xh.Pacer("yahoo"), "cfb", 2024, refresh=False) == []
    assert not store.has("game_ids_by_date", 2024, "20240831")

    capped = {"gameId": "ncaaf.g.2024083101", "startTime": "2024-08-31T12:00:00-05:00", "status": "FINAL"}
    assert not xh._yahoo_answers_date(
        {"data": {"leagues": [{"games": [capped] * xh._YAHOO_ROW_CAP}]}}, date(2024, 8, 31)
    )


def test_a_game_that_fails_on_two_runs_is_recorded_missing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Yahoo CFB 2020-10-24: every game answers HTTP 500, so each re-run stopped at the same games.
    def getter(provider: str, league: str, endpoint: str, gid: str) -> Any:
        def fetch() -> Any:
            if gid.startswith("bad"):
                raise AssetFetchError("graphite-secure.sports.yahoo.com answered HTTP 500")
            return {"ok": gid}

        return fetch

    monkeypatch.setattr(xh, "_getter", getter)
    monkeypatch.setattr(xh, "_payload_problem", lambda *a: None)
    monkeypatch.setattr(xh, "box_players", lambda *a: 1)
    monkeypatch.setattr(xh, "_MAX_CONSECUTIVE_FAILURES", 3)
    bad = [{"id": f"bad{i}", "final": True} for i in range(3)]

    def run(games: List[Dict[str, Any]]) -> Dict[str, Any]:
        store = xh.Store(tmp_path, "yahoo", "cfb")
        return xh._fetch_games(store, xh.Pacer("yahoo"), "yahoo", "cfb", 2020, games, None)

    with pytest.raises(xh.HarvestBlocked):  # first run: three new failures in a row still stop it
        run(bad + [{"id": "good0", "final": True}])
    store = xh.Store(tmp_path, "yahoo", "cfb")
    assert store.failed("playbook_boxscore", 2020) == {"bad0": 1, "bad1": 1, "bad2": 1}
    assert store.missing("playbook_boxscore", 2020) == {}

    # The host is down too: repeat failures neither stop the run nor become missing.
    monkeypatch.setattr(xh, "_MAX_CONSECUTIVE_FAILURES", 10)
    run(bad)
    assert xh.Store(tmp_path, "yahoo", "cfb").missing("playbook_boxscore", 2020) == {}

    monkeypatch.setattr(xh, "_MAX_CONSECUTIVE_FAILURES", 3)
    tally = run(bad + [{"id": "good0", "final": True}, {"id": "bad3", "final": True}])
    store = xh.Store(tmp_path, "yahoo", "cfb")
    assert tally["written"] == 1 and tally["missing"] == 3
    assert set(store.missing("playbook_boxscore", 2020)) == {"bad0", "bad1", "bad2"}
    assert "bad3" in store.failed("playbook_boxscore", 2020)
    assert run(bad)["skipped"] == 3  # the next run fetches nothing for them


def test_a_repeat_failure_after_the_last_answer_stays_retryable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # An answer before the failure says nothing about the host after it (an outage mid-run).
    def getter(provider: str, league: str, endpoint: str, gid: str) -> Any:
        def fetch() -> Any:
            if gid.startswith("bad"):
                raise AssetFetchError("graphite-secure.sports.yahoo.com answered HTTP 503")
            return {"ok": gid}

        return fetch

    monkeypatch.setattr(xh, "_getter", getter)
    monkeypatch.setattr(xh, "_payload_problem", lambda *a: None)
    monkeypatch.setattr(xh, "box_players", lambda *a: 1)
    store = xh.Store(tmp_path, "yahoo", "cfb")
    store.strike("playbook_boxscore", 2020, "bad0", "fetch failed")
    games = [{"id": "good0", "final": True}, {"id": "bad0", "final": True}]
    tally = xh._fetch_games(store, xh.Pacer("yahoo"), "yahoo", "cfb", 2020, games, None)
    assert tally["written"] == 1 and tally["missing"] == 0
    assert xh.Store(tmp_path, "yahoo", "cfb").missing("playbook_boxscore", 2020) == {}


def test_a_game_that_fails_on_three_runs_is_missing_without_a_later_answer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A finished season's re-run requests only its broken games (Yahoo CFB 2020-10-24), so no
    # later game answers in that run; the third failed run records them missing anyway.
    def getter(provider: str, league: str, endpoint: str, gid: str) -> Any:
        def fetch() -> Any:
            raise AssetFetchError("graphite-secure.sports.yahoo.com answered HTTP 500")

        return fetch

    monkeypatch.setattr(xh, "_getter", getter)
    bad = [{"id": f"bad{i}", "final": True} for i in range(2)]

    def run() -> Dict[str, Any]:
        return xh._fetch_games(xh.Store(tmp_path, "yahoo", "cfb"), xh.Pacer("yahoo"), "yahoo", "cfb", 2020, bad, None)

    assert run()["missing"] == 0 and run()["missing"] == 0
    assert xh.Store(tmp_path, "yahoo", "cfb").failed("playbook_boxscore", 2020) == {"bad0": 2, "bad1": 2}
    assert run()["missing"] == 2
    store = xh.Store(tmp_path, "yahoo", "cfb")
    assert set(store.missing("playbook_boxscore", 2020)) == {"bad0", "bad1"}
    assert store.missing("playbook_boxscore", 2020)["bad0"] == "fetch failed on 3 runs"
    assert run()["skipped"] == 2


def test_a_repeat_failure_before_a_later_answer_is_missing_on_the_second_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def getter(provider: str, league: str, endpoint: str, gid: str) -> Any:
        def fetch() -> Any:
            if gid.startswith("bad"):
                raise AssetFetchError("graphite-secure.sports.yahoo.com answered HTTP 500")
            return {"ok": gid}

        return fetch

    monkeypatch.setattr(xh, "_getter", getter)
    monkeypatch.setattr(xh, "_payload_problem", lambda *a: None)
    monkeypatch.setattr(xh, "box_players", lambda *a: 1)
    bad = [{"id": f"bad{i}", "final": True} for i in range(2)]

    def run(games: List[Dict[str, Any]]) -> Dict[str, Any]:
        return xh._fetch_games(xh.Store(tmp_path, "yahoo", "cfb"), xh.Pacer("yahoo"), "yahoo", "cfb", 2020, games, None)

    assert run(bad)["missing"] == 0
    tally = run(bad + [{"id": "good0", "final": True}])
    assert tally["missing"] == 2 and tally["written"] == 1
    missing = xh.Store(tmp_path, "yahoo", "cfb").missing("playbook_boxscore", 2020)
    assert missing == {"bad0": "fetch failed twice", "bad1": "fetch failed twice"}


def test_partial_yahoo_listing_keeps_games() -> None:
    raw = _load("yahoo_nba_game_ids_by_date_20250617_20250623.json")
    expected = xh._yahoo_games(raw)
    assert expected
    leagues = raw["data"]["leagues"]
    next(league for league in leagues if league.get("games"))["games"].insert(0, None)
    leagues.insert(0, None)
    assert xh._yahoo_games(raw) == expected


def test_yahoo_slot_cap_and_incomplete_responses_remain_retryable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sportsdataverse.providers.yahoo.yahoo_shangrila as shangrila

    raw = _load("yahoo_nba_game_ids_by_date_20250617_20250623.json")
    game = xh._yahoo_games(raw)[0]
    day = xh._et_date(game["startTime"])
    assert day is not None
    league = next(lg for lg in raw["data"]["leagues"] if lg.get("games"))
    raw["data"]["leagues"] = [league]
    league["games"] = [game] * (xh._YAHOO_ROW_CAP - 1) + [None]
    assert not xh._yahoo_answers_date(raw, day)
    monkeypatch.setattr(shangrila, "yahoo_league_game_ids_by_date", lambda **kwargs: raw)
    monkeypatch.setattr(xh, "_sweep_dates", lambda window: [day])
    store = xh.Store(tmp_path, "yahoo", "nba")
    for entries in ([None], [None, game]):
        league["games"] = entries
        games = xh.yahoo_listing(store, xh.Pacer("yahoo"), "nba", 2025, refresh=False)
        assert len(games) == len(entries) - 1
        assert not store.has("game_ids_by_date", 2025, f"{day:%Y%m%d}_{day:%Y%m%d}")


def test_cbs_listing_reads_every_week_without_trusting_the_menu(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CBS's week menu left out the 2024 FCS semifinals (postseason 17) and a 2026 bowl (FCS regular 15)."""
    asked: List[str] = []
    monkeypatch.setattr(xh, "_cbs_page", lambda pacer, url: asked.append(url.split("/scoreboard/")[1]) or ("ok", ""))
    xh.cbs_listing(xh.Store(tmp_path, "cbs", "cfb"), xh.Pacer("cbs"), "cfb", 2024, refresh=True)
    assert sorted(asked) == sorted(
        f"{div}/2024/{phase}/{w}/"
        for div in ("FBS", "FCS")
        for phase, weeks in (("regular", range(1, 17)), ("postseason", range(14, 22)))
        for w in weeks
    )
    asked.clear()
    xh.cbs_listing(xh.Store(tmp_path, "cbs", "nfl"), xh.Pacer("cbs"), "nfl", 2026, refresh=True)
    assert asked == [f"2026/regular/{w}/" for w in range(1, 19)] + [f"2026/post/{w}/" for w in range(19, 24)]


def test_an_empty_cbs_page_is_marked_missing_only_once_the_season_is_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A bowl week read in September has no games yet; a mark left then would hide it after the season."""
    monkeypatch.setattr(xh, "_cbs_page", lambda pacer, url: ("ok", ""))
    store = xh.Store(tmp_path, "cbs", "cfb")
    assert xh.cbs_listing(store, xh.Pacer("cbs"), "cfb", 2024, refresh=True) == []
    assert xh.Store(tmp_path, "cbs", "cfb").missing("scoreboard", 2024) == {}
    assert xh.cbs_listing(store, xh.Pacer("cbs"), "cfb", 2024, refresh=False) == []
    assert xh.Store(tmp_path, "cbs", "cfb").missing("scoreboard", 2024)["FBS_postseason_17"] == "no-cards"


@pytest.mark.parametrize("season, count", [(2026, 6), (2025, 0)])
def test_cbs_listing_filters_captured_cards_to_the_requested_season(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, season: int, count: int
) -> None:
    html = (Path(__file__).parent / "nfl/fixtures/nfl_cbs/scoreboard_2026_regular_16_cards.html").read_text()
    monkeypatch.setattr(xh, "_cbs_page", lambda pacer, url: ("ok", html))
    store = xh.Store(tmp_path, "cbs", "nfl")
    games = xh.cbs_listing(store, xh.Pacer("cbs"), "nfl", season, refresh=True)
    assert len(games) == count
    pages = list((tmp_path / "cbs/nfl/scoreboard" / str(season)).glob("*.json"))
    assert bool(pages) == bool(count)
    for page in pages:
        cards = json.loads(page.read_text())["cards"]
        assert len(cards) == count
        assert all(c["fetched_at"].endswith("+00:00") for c in cards)
        assert all(c["date"].startswith("2026") for c in cards)


@pytest.mark.parametrize("newest_first", [False, True])
@pytest.mark.parametrize("old_timestamp", ["", "2027-01-01T10:00:00+00:00"])
def test_cbs_listing_uses_the_newest_duplicate_card_date(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, newest_first: bool, old_timestamp: str
) -> None:
    from sportsdataverse.football.cbs_common import _parse_scoreboard
    from sportsdataverse.nfl.cbs_pbp.game_id import _CARD_RE

    html = (Path(__file__).parent / "nfl/fixtures/nfl_cbs/scoreboard_2026_regular_16_cards.html").read_text()
    card = _parse_scoreboard(html, _CARD_RE)[0]
    current = {**card, "fetched_at": "2027-01-02T10:00:00+00:00"}
    # Simulate the same captured card left at its stale scheduled date in a fallback week.
    stale = {**card, "date": "20261226"}
    if old_timestamp:
        stale["fetched_at"] = old_timestamp
    store = xh.Store(tmp_path, "cbs", "nfl")
    for week, copy in enumerate(([current, stale] if newest_first else [stale, current]), start=1):
        store.put("scoreboard", 2026, f"regular_{week}", {"cards": [copy]}, gz=False)
    monkeypatch.setattr(xh, "_cbs_page", lambda pacer, url: ("ok", ""))
    monkeypatch.setattr(xh, "_today", lambda: date(2026, 12, 25))
    assert xh.cbs_listing(store, xh.Pacer("cbs"), "nfl", 2026, refresh=False) == [
        {"id": "50029387", "date": "2026-12-24", "enhanced": None, "final": True}
    ]


@pytest.mark.parametrize("refresh", [False, True])
def test_nfl_post_pages_ignore_legacy_missing_marks_and_keep_legacy_cards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, refresh: bool
) -> None:
    from sportsdataverse.football.cbs_common import _parse_scoreboard
    from sportsdataverse.nfl.cbs_pbp.game_id import _CARD_RE

    html = (Path(__file__).parent / "nfl/fixtures/nfl_cbs/scoreboard_2026_regular_16_cards.html").read_text()
    cards = _parse_scoreboard(html, _CARD_RE)
    legacy = [cards[0], {**cards[1], "date": "20261224"}]
    store = xh.Store(tmp_path, "cbs", "nfl")
    store.put("scoreboard", 2026, "postseason_19", {"cards": legacy}, gz=False)
    store.miss("scoreboard", 2026, "postseason_20", "no-cards")
    # Replay the captured cards without the first game, now absent from CBS's page.
    current_html = "\n".join(html.splitlines()[2:])
    asked: List[str] = []

    def page(pacer, url):
        asked.append(url)
        return "ok", current_html if "/post/20/" in url else ""

    monkeypatch.setattr(xh, "_cbs_page", page)
    games = xh.cbs_listing(store, xh.Pacer("cbs"), "nfl", 2026, refresh=refresh)
    assert {g["id"] for g in games} == {c["cbs_game_id"] for c in cards}
    assert next(g["date"] for g in games if g["id"] == cards[1]["cbs_game_id"]) == "2026-12-25"
    assert any("/post/20/" in url for url in asked)
    assert not any("/postseason/" in url for url in asked)
    assert store.load("scoreboard", 2026, "postseason_19") == {"cards": legacy}
    assert store.missing("scoreboard", 2026)["postseason_20"] == "no-cards"
    assert store.load("scoreboard", 2026, "post_20")["cards"]
