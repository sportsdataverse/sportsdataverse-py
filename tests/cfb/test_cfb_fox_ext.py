"""``fox_cfb_pbp`` / CFB segment enumeration on real Fox captures (task 3.5: B-L54, B-L57, B-L58, B-L63)."""

from __future__ import annotations

import json
import pathlib

import pytest

import sportsdataverse.cfb.cfb_fox_ext as ext

HERE = pathlib.Path(__file__).resolve().parent
FOX = HERE / "fixtures" / "fox"


def _load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def test_fox_cfb_pbp_is_sorted_oldest_first(monkeypatch):
    """No CFB live poll is committed, so the NFL one stands in: the same Bifrost drive layout,
    served newest-first until FINAL (DET @ BUF, Fox 11052)."""
    raw = _load(HERE.parent / "nfl" / "fixtures" / "fox" / "fox_nfl_live_mid.json")
    monkeypatch.setattr(ext, "_fox_get", lambda *a, **k: raw)
    ids = [int(i) for i in ext.fox_cfb_pbp("11052")["play_id"].to_list()]
    assert ids[0] > 0 and ids == sorted(ids)
    assert ids[0] == min(int(p["id"]) for s in raw["pbp"]["sections"] for g in s["groups"] for p in g["plays"])


def test_fox_cfb_pbp_play_team_is_a_club_and_the_athlete_has_its_own_column(monkeypatch):
    """Kent State @ Florida State (Fox 41616): a play's entity link is the credited ATHLETE."""
    raw = _load(HERE / "fixtures" / "fox_cfb_event_41616_data.json")
    monkeypatch.setattr(ext, "_fox_get", lambda *a, **k: raw)
    df = ext.fox_cfb_pbp("41616")
    assert set(df["play_team"].to_list()) == {"KENT", "FSU"}
    first = next(p for s in raw["pbp"]["sections"] for g in s["groups"] for p in g["plays"] if p["id"] == "1")
    assert first["entityLink"]["contentType"] == "athlete"
    row = df.filter(df["play_id"] == "1").row(0, named=True)
    assert row["play_player"] == first["entityLink"]["title"]
    assert row["play_team"] != row["play_player"]


def test_the_bowls_segment_carries_every_cfp_game():
    """2025 postseason, captured 2026-10-19: all 11 CFP games are in the bowls segment, which is
    why a failed ``cfp`` group fetch may be dropped (after a retry and a warning)."""
    bowls = {r["game_id"] for r in ext._parse_fox_segment(_load(FOX / "fox_cfb_segment_2025_bowls.json"), "b")}
    cfp = {r["game_id"] for r in ext._parse_fox_segment(_load(FOX / "fox_cfb_segment_2025_cfp.json"), "c")}
    assert len(cfp) == 11
    assert cfp <= bowls


def _season_get(monkeypatch, cfp=None):
    """Serve the 2025 postseason captures: the playoff group answers only under its own ``groupId``."""
    bowls, playoff = (_load(FOX / f"fox_cfb_segment_2025_{n}.json") for n in ("bowls", "cfp"))
    asked = []

    def fake_get(path, params=None, **k):
        group = params["groupId"]
        if path == "cfb/scoreboard/main":
            sid = "2025-cfp-2" if group == "cfp" else "2025-bowls-2"
            return {"selectionGroupList": [{"selectionList": [{"id": sid}]}]}
        asked.append((path.rsplit("/", 1)[1], group))
        if path.endswith("2025-cfp-2") and group == "cfp":
            if cfp is not None:
                raise cfp
            return playoff
        return bowls

    monkeypatch.setattr(ext, "_fox_get", fake_get)
    return asked


def test_a_season_labels_every_postseason_game(monkeypatch):
    """Fox titles one day per segment and calls the bowls 'WEEK 0'; no game may lose its label (NM-0587)."""
    asked = _season_get(monkeypatch)
    df = ext.fox_cfb_schedule(2025)
    assert asked == [("2025-bowls-2", "2"), ("2025-cfp-2", "cfp")]
    assert dict(df["week_label"].value_counts().rows()) == {"Bowls": 36, "Playoffs": 11}
    cfp = {r["game_id"] for r in ext._parse_fox_segment(_load(FOX / "fox_cfb_segment_2025_cfp.json"), "c")}
    assert set(df.filter(df["week_label"] == "Playoffs")["game_id"]) == cfp


def test_a_season_without_a_playoff_segment_keeps_its_bowls(monkeypatch):
    """The playoff segment id is remapped onto every season, so a 404 for it is an answer, not a failure."""
    from sportsdataverse.errors import AssetFetchError, NoDataError

    _season_get(monkeypatch, cfp=NoDataError("404"))
    df = ext.fox_cfb_schedule(2025)
    assert df.height == 47 and df["week_label"].unique().to_list() == ["Bowls"]
    _season_get(monkeypatch, cfp=AssetFetchError("503"))
    with pytest.raises(AssetFetchError):
        ext.fox_cfb_schedule(2025)


def test_a_conference_filter_reaches_the_playoff_segment(monkeypatch):
    """Only the default FBS group is swapped for ``cfp``; the caller's own filter is sent as given."""
    asked = _season_get(monkeypatch)
    ext.fox_cfb_schedule(segment_id="2025-cfp-2", group_id="1")
    ext.fox_cfb_schedule(segment_id="2025-cfp-2")
    assert asked == [("2025-cfp-2", "1"), ("2025-cfp-2", "cfp")]


def test_every_day_of_a_week_carries_its_label():
    """Real NFL week, same Bifrost shape: a title on the first day only, the prefix on every day."""
    raw = _load(HERE.parent / "fixtures" / "fox_api" / "league_scores_segment.json")
    assert {r["week_label"] for r in ext._parse_fox_segment(raw, "2026-3-1")} == {"Week 3"}


def test_league_leaders_name_their_board(monkeypatch):
    raw = _load(HERE.parent / "fixtures" / "fox" / "cfb_league_stats_con_passing_1.json")
    monkeypatch.setattr(ext, "_fox_get", lambda *a, **k: raw)
    df = ext.fox_cfb_league_leaders("passing", page=1)
    assert df.filter(df["leaderboard"] == "pyds")["pyds"].to_list()[0] == "4,330"


def _main_with(cfp_failures, exc=ConnectionError("fox down")):
    main = {"selectionGroupList": [{"selectionList": [{"id": "2025-1-1"}, {"id": "2025-bowls-2"}]}]}
    cfp_main = {"selectionGroupList": [{"selectionList": [{"id": "2025-cfp-2"}]}]}
    calls = []

    def fake_get(path, params=None, **k):
        if (params or {}).get("groupId") == "cfp":
            calls.append("cfp")
            if len(calls) <= cfp_failures:
                raise exc
            return cfp_main
        return main

    return fake_get, calls


def test_a_failed_cfp_group_fetch_is_retried_once(monkeypatch, recwarn):
    fake_get, calls = _main_with(cfp_failures=1)
    monkeypatch.setattr(ext, "_fox_get", fake_get)
    assert ext._fox_segment_ids(2025, "2") == ["2025-1-1", "2025-bowls-2", "2025-cfp-2"]
    assert calls == ["cfp", "cfp"]
    assert not recwarn.list


def test_a_cfp_group_that_fails_twice_warns(monkeypatch):
    fake_get, calls = _main_with(cfp_failures=2)
    monkeypatch.setattr(ext, "_fox_get", fake_get)
    with pytest.warns(UserWarning, match="CFP group enumeration failed twice"):
        assert ext._fox_segment_ids(2025, "2") == ["2025-1-1", "2025-bowls-2"]
    assert calls == ["cfp", "cfp"]


def test_a_successful_cfp_group_fetch_is_made_once(monkeypatch):
    fake_get, calls = _main_with(cfp_failures=0)
    monkeypatch.setattr(ext, "_fox_get", fake_get)
    assert ext._fox_segment_ids(2025, "2") == ["2025-1-1", "2025-bowls-2", "2025-cfp-2"]
    assert calls == ["cfp"]


def test_a_404_cfp_group_is_an_answer_not_retried_or_warned(monkeypatch, recwarn):
    from sportsdataverse.errors import NoDataError

    fake_get, calls = _main_with(cfp_failures=2, exc=NoDataError("404"))
    monkeypatch.setattr(ext, "_fox_get", fake_get)
    assert ext._fox_segment_ids(2025, "2") == ["2025-1-1", "2025-bowls-2"]
    assert calls == ["cfp"]
    assert not recwarn.list


def test_the_cfp_warning_points_at_the_caller(monkeypatch):
    fake_get, _ = _main_with(cfp_failures=2)
    monkeypatch.setattr(
        ext, "_fox_get", lambda path, params=None, **k: {} if "segment" in path else fake_get(path, params)
    )
    with pytest.warns(UserWarning, match="CFP group enumeration failed twice") as record:
        ext.fox_cfb_schedule(2025)
    assert record[0].filename == __file__


@pytest.mark.parametrize("missing", range(1, 8))
def test_boxscore_missing_index_does_not_relabel_later_stats(monkeypatch, missing):
    """Drop each passing stat in turn from the first Kent State row."""
    raw = _load(HERE / "fixtures" / "fox_cfb_event_41616_data.json")
    monkeypatch.setattr(ext, "_fox_get", lambda *a, **k: raw)
    table = raw["boxscore"]["boxscoreSections"][0]["boxscoreItems"][0]["boxscoreTable"]
    complete = ext.fox_cfb_boxscore("41616").to_dicts()
    assert complete[0]["player"] == "D. DeShields"
    table["rows"][0]["columns"].pop(missing)
    assert ext.fox_cfb_boxscore("41616").to_dicts() == complete[: missing - 1] + complete[missing:]


def test_indexed_team_rows_keep_stat_and_identity_alignment(monkeypatch):
    api = HERE.parent / "fixtures" / "fox_api"
    raw = _load(api / "team_gamelog.json")
    monkeypatch.setattr(ext, "_fox_get", lambda *a, **k: raw)
    complete = ext.fox_cfb_team_gamelog("11").to_dicts()
    table = raw["sectionList"][0]["tables"][0]
    table["rows"][0]["columns"].pop(3)
    assert ext.fox_cfb_team_gamelog("11").to_dicts() == complete[:1] + complete[2:]

    raw = _load(api / "team_roster.json")
    complete = ext.fox_cfb_team_roster("11").to_dicts()
    group = raw["groups"][0]
    column = group["headers"][0]["columns"][2]["text"].lower()
    group["rows"][0]["columns"].pop(2)
    assert complete[0][column] is not None
    complete[0][column] = None
    assert ext.fox_cfb_team_roster("11").to_dicts() == complete


def test_incomplete_unindexed_odds_leave_prices_unassigned(monkeypatch, caplog):
    raw = _load(HERE.parent / "fixtures" / "fox_api" / "event_odds.json")
    monkeypatch.setattr(ext, "_fox_get", lambda *a, **k: raw)
    before = ext.fox_cfb_odds("41616").to_dicts()
    raw["sixPack"]["odds"]["rows"][0]["values"].pop(1)
    after = ext.fox_cfb_odds("41616").to_dicts()
    assert after[1] == before[1]
    assert after[0]["team"] == before[0]["team"]
    assert all(after[0][k] is None for k in ("spread", "to_win", "total"))
    assert "ambiguous column positions" in caplog.text


def test_miami_leader_sections_preserve_category_and_stat(monkeypatch):
    raw = _load(FOX / "fox_cfb_team_11_stats.json")
    monkeypatch.setattr(ext, "_fox_get", lambda *a, **k: raw)
    records = ext.fox_cfb_team_stats("11").to_dicts()
    assert len(records) == 23
    assert [r["category"] for r in records] == ["PLAYER STATS"] * 14 + ["TEAM STATS"] * 9
    assert {r["team_id"] for r in records} == {"11"}
    assert [(r["player"], r["stat_abbreviation"], r["value"]) for r in records[:6:2]] == [
        ("Darian Mensah", "PYDS", "4,330"),
        ("Mark Fletcher Jr.", "RYDS", "744"),
        ("Malachi Toney", "RECYDS", "1,269"),
    ]
    leaders = raw["leadersSections"][0]["leaders"]
    leaders.extend([None, {**leaders[0], "name": leaders[2]["name"]}])
    raw["leadersSections"].insert(1, None)
    tied = ext.fox_cfb_team_stats(11, return_as_pandas=True)
    assert tied[tied.stat_abbreviation == "PYDS"].player.tolist() == ["Darian Mensah", "Mark Fletcher Jr."]


def test_repeated_playoff_ids_keep_one_game_across_wire_types():
    bowls, playoff = (_load(FOX / f"fox_cfb_segment_2025_{n}.json") for n in ("bowls", "cfp"))
    for section in playoff["sectionList"]:
        for event in section.get("events") or []:
            tokens = event["entityLink"]["layout"]["tokens"]
            tokens["id"] = int(tokens["id"])
    games = ext._merge_fox_segments({"2025-bowls-2": bowls, "2025-cfp-2": playoff})
    assert len(games) == len({str(game["game_id"]) for game in games}) == 47
    assert sum(game["week_label"] == "Playoffs" for game in games) == 11
