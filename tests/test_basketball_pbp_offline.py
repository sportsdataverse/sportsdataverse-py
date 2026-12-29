"""Offline real-data locks for the ESPN basketball pbp producers (nba / wnba / mbb / wbb).

Every payload is a verbatim ESPN summary (or its ``pickcenter`` array) from the
committed ``tests/fixtures/espn/summary_*.json`` captures or the hoopR / wehoop raw
stores; provenance in ``tests/fixtures/espn/basketball_pbp/README.md``.
"""

from __future__ import annotations

import copy
import gzip
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.mbb import mbb_pbp
from sportsdataverse.nba import nba_pbp
from sportsdataverse.wbb import wbb_pbp
from sportsdataverse.wnba import wnba_pbp

FIX = Path(__file__).parent / "fixtures" / "espn"
BB = FIX / "basketball_pbp"
MODULES = {"nba": nba_pbp, "wnba": wnba_pbp, "mbb": mbb_pbp, "wbb": wbb_pbp}
# real ESPN payloads with no pickcenter (README provenance)
NO_LINE_GAMES = [("mbb", 401829457), ("mbb", 401830342), ("nba", 260312029), ("wnba", 250603003), ("wbb", 400509734)]
PICKCENTER = json.loads((BB / "pickcenter.json").read_text(encoding="utf-8"))
TEAM_TIMEOUT_TYPES = {"RegularTimeOut", "ShortTimeOut", "Full Timeout", "Short Timeout", "No Timeout", "Reset Timeout"}


def _raw(name: str) -> dict:
    with gzip.open(BB / name, "rt", encoding="utf-8") as f:
        return json.load(f)


def _pick(lg: str, pickcenter) -> tuple:
    init = getattr(MODULES[lg], f"helper_{lg}_pickcenter")({"pickcenter": copy.deepcopy(pickcenter)})
    keys = ("gameSpread", "overUnder", "homeFavorite", "gameSpreadAvailable")
    return tuple(None if init[k] is None else np.asarray(init[k]).reshape(-1)[0].item() for k in keys)


@pytest.mark.parametrize(
    ("lg", "game_id", "expected"),
    [
        # one provider: was (2.5, default OU, True, False) for every one of these
        ("mbb", "401856600", (-6.5, 146.5, True, True)),  # DraftKings, MICH -6.5
        ("nba", "401809238", (-4.5, 241.5, True, True)),  # DraftKings, 2025-26
        ("wnba", "401320565", (2.5, 161.0, False, True)),  # Caesars, away favored
        ("wbb", "401468165", (8.0, 147.5, False, True)),  # Caesars, away favored
        # several providers: the values the pre-fix `> 1` path already produced
        ("mbb", "400766104", (-6.5, 132.5, True, True)),
        ("nba", "400578293", (-9.0, 191.0, True, True)),
        # providers in str(provider.id) order: teamrankings "1002" ahead of Caesars "45"
        # (an int sort would read Caesars' -15.5 / 158.5)
        ("mbb", "401364342", (-13.0, 160.5, True, True)),
    ],
)
def test_pickcenter_reads_the_provider(lg: str, game_id: str, expected: tuple) -> None:
    assert _pick(lg, PICKCENTER[lg][game_id]) == expected


@pytest.mark.parametrize(
    ("lg", "game_id", "home_line"),
    [
        ("mbb", "330582427", 17.5),  # consensus UNCA (home) -17.5; the home line was -17.5
        ("nba", "401430219", 4.5),  # consensus MIA (home) -4.5; the home line was -4.5
    ],
)
def test_spread_and_favorite_come_from_the_same_provider(lg: str, game_id: str, home_line: float) -> None:
    # a record-only teamrankings row sorts first: no spread, favorite False for both
    # teams. Its flag used to be paired with consensus' spread.
    spread, _, home_favorite, available = _pick(lg, PICKCENTER[lg][game_id])
    # homeTeamSpread as helper_<lg>_pbp_features builds it
    assert (abs(spread) if home_favorite else -abs(spread), available) == (home_line, True)


NO_LINE = pytest.mark.parametrize(
    "pickcenter",
    [[], {}, None, PICKCENTER["mbb"]["400587253"]],  # last: a lone teamrankings entry with no spread
    ids=["empty", "missing", "null", "no-spread"],
)


@pytest.mark.parametrize("lg", list(MODULES))
@NO_LINE
def test_pickcenter_without_a_spread_is_null(lg: str, pickcenter) -> None:
    """hoopR / wehoop's NA: no invented 2.5 spread, default over/under or home favorite (parity audits 06, P0)."""
    assert _pick(lg, pickcenter) == (None, None, None, False)


def test_mbb_no_line_over_under_is_the_providers_own() -> None:
    from sportsdataverse._espn_basketball_pbp import pickcenter_odds

    row = {"provider": {"id": "1002"}, "overUnder": 139.5}  # a total but no spread
    assert pickcenter_odds([row], None, default_spread=None)["overUnder"] == 139.5


@pytest.mark.parametrize(("lg", "game_id"), NO_LINE_GAMES)
def test_game_without_a_line_has_null_spreads_on_every_play(lg: str, game_id: int) -> None:
    raw = _raw(f"{lg}_{game_id}.json.gz")
    assert not raw.get("pickcenter")
    helper = getattr(MODULES[lg], f"helper_{lg}_pbp")
    plays = pl.from_dicts(helper(game_id, copy.deepcopy(raw))["plays"], infer_schema_length=None)
    for col in ("gameSpread", "homeFavorite", "homeTeamSpread"):
        assert plays[col].null_count() == plays.height, col
    assert plays["gameSpreadAvailable"].unique().to_list() == [False]


def test_mbb_one_provider_spread_reaches_every_play() -> None:
    raw = _raw("mbb_401856600.json.gz")
    out = mbb_pbp.helper_mbb_pbp(401856600, copy.deepcopy(raw))
    plays = pl.from_dicts(out["plays"], infer_schema_length=None)
    # MICH (home) -6.5; the released final.json carried 2.5 / unavailable
    assert plays["gameSpread"].unique().to_list() == [-6.5]  # ESPN's home line (ACC-0214)
    assert plays["homeTeamSpread"].unique().to_list() == [6.5]
    assert plays["gameSpreadAvailable"].unique().to_list() == [True]
    # 5 ShortTimeOut + 1 RegularTimeOut (a full timeout, missed before); 8 TV timeouts excluded
    assert out["timeouts"] == _expected_timeouts(raw["plays"], list(out["timeouts"]), 1)
    assert sum(len(v) for t in out["timeouts"].values() for v in t.values()) == 6


class _Resp:
    def __init__(self, payload: dict) -> None:
        self._payload = payload

    def json(self) -> dict:
        return self._payload


def test_wnba_raw_projection_keeps_field_order_and_fills_missing_sections(monkeypatch) -> None:
    summary = json.loads((FIX / "summary_wnba.json").read_text(encoding="utf-8"))
    monkeypatch.setattr(wnba_pbp, "download", lambda url, **kwargs: _Resp(copy.deepcopy(summary)))
    raw = wnba_pbp.espn_wnba_pbp(int(summary["header"]["id"]), raw=True, return_as_pandas=True)

    # The archived game has the complete projection in its original key order.
    assert list(raw) == list(_raw("wnba_250603003.json.gz"))
    assert raw["predictor"] == raw["season"] == {}
    assert raw["teamInfo"] == raw["timeouts"] == []
    assert raw["plays"] == summary["plays"]


def test_wnba_reader_preserves_nullable_ids_and_row_order_in_pandas(monkeypatch) -> None:
    summary = json.loads((FIX / "summary_wnba.json").read_text(encoding="utf-8"))
    monkeypatch.setattr(wnba_pbp, "download", lambda url, **kwargs: _Resp(copy.deepcopy(summary)))
    game_id = int(summary["header"]["id"])
    plays = wnba_pbp.espn_wnba_pbp(game_id)
    as_pandas = wnba_pbp.espn_wnba_pbp(game_id, return_as_pandas=True)

    assert plays.height == 418
    assert plays["athlete_id_1"].dtype == pl.Int32
    assert plays["athlete_id_1"].null_count() == 48
    restored = pl.from_pandas(as_pandas)
    assert restored.schema == plays.schema
    assert restored.equals(plays)


def _expected_timeouts(plays: list, team_ids: list, first_half_periods: int) -> dict:
    out = {t: {"1": [], "2": []} for t in team_ids}
    for p in plays:
        team = (p.get("team") or {}).get("id")
        if p["type"]["text"] in TEAM_TIMEOUT_TYPES and team is not None and int(team) in out:
            half = "1" if p["period"]["number"] <= first_half_periods else "2"
            out[int(team)][half].append(int(p["id"]))
    return out


@pytest.mark.parametrize(
    ("lg", "first_half_periods", "n_team_timeouts"),
    [
        ("nba", 2, 9),  # 9 "Full Timeout"; the old ShortTimeOut-only filter found 0
        ("wnba", 2, 15),  # 13 "Full Timeout" + 2 "No Timeout"; "Official Timeout" excluded
        ("mbb", 1, 6),  # 6 ShortTimeOut; the 8 OfficialTVTimeOut excluded
        ("wbb", 2, 4),  # 4 ShortTimeOut; the 4 OfficialTVTimeOut excluded
    ],
)
def test_timeouts_map_matches_the_plays(monkeypatch, lg: str, first_half_periods: int, n_team_timeouts: int) -> None:
    summary = json.loads((FIX / f"summary_{lg}.json").read_text(encoding="utf-8"))
    mod = MODULES[lg]
    monkeypatch.setattr(mod, "download", lambda url, **kwargs: _Resp(copy.deepcopy(summary)))
    kw = {"return_parsed": False}  # the dict; espn_<lg>_pbp defaults to the release frame
    out = getattr(mod, f"espn_{lg}_pbp")(game_id=int(summary["header"]["id"]), **kw)
    teams = list(out["timeouts"])
    assert out["timeouts"] == _expected_timeouts(summary["plays"], teams, first_half_periods)
    assert sum(len(v) for t in out["timeouts"].values() for v in t.values()) == n_team_timeouts


def test_nba_timeout_goes_to_the_calling_team_not_a_substring_match() -> None:
    # 2006 MEM vs PHI: "Memphis 20 Sec. timeout" contains "phi", so the name match
    # alone put every Memphis timeout in Philadelphia's list too.
    raw = _raw("nba_260312029.json.gz")
    out = nba_pbp.helper_nba_pbp(260312029, copy.deepcopy(raw))
    assert out["timeouts"] == _expected_timeouts(raw["plays"], list(out["timeouts"]), 2)
    mem, phi = (set(sum(out["timeouts"][t].values(), [])) for t in (29, 20))
    assert mem and phi and not (mem & phi)


def test_nba_name_fallback_matches_whole_words_only() -> None:
    # the same game with every play's team removed, so only the name fallback runs:
    # "Memphis 20 Sec. timeout" must not match PHI inside "Memphis"
    raw = _raw("nba_260312029.json.gz")
    expected = _expected_timeouts(raw["plays"], [29, 20], 2)
    for p in raw["plays"]:
        p.pop("team", None)
    assert nba_pbp.helper_nba_pbp(260312029, raw)["timeouts"] == expected


def test_wnba_timeout_without_a_team_name_goes_to_the_play_team() -> None:
    # 2017 CHI @ MIN: two RegularTimeOut plays read only " Full timeout". The name
    # match credits them to nobody; the play's team.id says CHI (19) and MIN (8).
    raw = _raw("wnba_400927398.json.gz")
    out = wnba_pbp.helper_wnba_pbp(400927398, copy.deepcopy(raw))
    assert out["timeouts"] == _expected_timeouts(raw["plays"], list(out["timeouts"]), 2)
    assert 400927398184 in out["timeouts"][19]["1"] and 400927398402 in out["timeouts"][8]["2"]


def test_mbb_overtime_end_seconds_agree_in_every_overtime() -> None:
    # 2OT game: on the first play of 2OT (4:36), end.period_seconds_remaining took the
    # next play's start (272) while end.game_seconds_remaining was set to 300.
    raw = _raw("mbb_401830342.json.gz")
    out = mbb_pbp.helper_mbb_pbp(401830342, copy.deepcopy(raw))
    plays = pl.from_dicts(out["plays"], infer_schema_length=None)
    second_half_on = plays.filter(pl.col("period.number") >= 2)
    assert second_half_on["end.period_seconds_remaining"].to_list() == (
        second_half_on["end.game_seconds_remaining"].to_list()
    )
    first_of_ot = plays.with_row_index("i").filter(
        (pl.col("period.number") >= 3) & (pl.col("period.number") != pl.col("period.number").shift(1))
    )
    assert first_of_ot["period.number"].to_list() == [3, 4]
    # each first OT play (4:47, 4:36) ends where ESPN's next play starts, not at 5:00
    # (300, after it started: C-M21); the period before it ends at 0:00
    next_clock = [raw["plays"][i + 1]["clock"]["displayValue"].split(":") for i in first_of_ot["i"]]
    assert first_of_ot["end.period_seconds_remaining"].to_list() == [60 * int(m) + int(s) for m, s in next_clock]
    assert plays["end.period_seconds_remaining"].gather(first_of_ot["i"] - 1).to_list() == [0, 0]


def test_mbb_bare_seconds_clock_parses() -> None:
    # hardening: no real MBB feed carries a tenths clock, the NBA/WNBA/WBB paths accept one
    raw = _raw("mbb_401830342.json.gz")
    raw["plays"][-1]["clock"]["displayValue"] = "23.4"
    last = mbb_pbp.helper_mbb_pbp(401830342, raw)["plays"][-1]
    assert (last["clock.minutes"], last["clock.seconds"], last["start.period_seconds_remaining"]) == (0, 23, 23)


def test_zero_spread_takes_that_rows_favorite_flag():
    """A pick'em line (spread 0) has no sign: the same row's favorite flag decides (home if unset).

    Real case: WNBA 401391858 (spread 0, home favorite False).
    """
    from sportsdataverse._espn_basketball_pbp import pickcenter_odds

    row = {"provider": {"id": "1002"}, "spread": 0.0, "overUnder": 160.5, "homeTeamOdds": {"favorite": False}}
    out = pickcenter_odds([row], 165.5)
    assert (out["gameSpread"], out["overUnder"], out["homeFavorite"], out["gameSpreadAvailable"]) == (
        0.0,
        160.5,
        False,
        True,
    )
    row["homeTeamOdds"]["favorite"] = True
    assert pickcenter_odds([row], 165.5)["homeFavorite"] is True
    del row["homeTeamOdds"]
    assert pickcenter_odds([row], 165.5)["homeFavorite"] is True


@pytest.mark.parametrize("game_id", [401829457, 401830342])
def test_mbb_release_frame_without_a_line_keeps_boolean_flags(game_id: int) -> None:
    """The release builder pins the line flags: an all-null home_favorite is Boolean, not Null."""
    from sportsdataverse.mbb.mbb_play_by_play import helper_mbb_play_by_play

    final = mbb_pbp.helper_mbb_pbp(game_id, copy.deepcopy(_raw(f"mbb_{game_id}.json.gz")))
    df = helper_mbb_play_by_play(final)
    assert df.schema["home_favorite"] == pl.Boolean
    assert df["home_favorite"].null_count() == df.height
    assert df.schema["game_spread_available"] == pl.Boolean


def test_mbb_no_line_over_under_follows_provider_order() -> None:
    """With no spread anywhere, the total still comes from the first provider in str(provider.id) order."""
    from sportsdataverse._espn_basketball_pbp import pickcenter_odds

    rows = [{"provider": {"id": "45"}, "overUnder": 150.5}, {"provider": {"id": "1002"}, "overUnder": 139.5}]
    assert pickcenter_odds(rows, None, default_spread=None)["overUnder"] == 139.5  # "1002" < "45"


@pytest.mark.parametrize(("lg", "game_id"), NO_LINE_GAMES)
def test_release_builder_nulls_a_stored_invented_line(lg: str, game_id: int) -> None:
    """Stored payloads processed before the fix carry 2.5 / home favored with gameSpreadAvailable False.

    The invariant the R oracle cannot check (it was built from those payloads): no line, no line columns.
    """
    import importlib

    builder = getattr(importlib.import_module(f"sportsdataverse.{lg}.{lg}_play_by_play"), f"helper_{lg}_play_by_play")
    final = getattr(MODULES[lg], f"helper_{lg}_pbp")(game_id, copy.deepcopy(_raw(f"{lg}_{game_id}.json.gz")))
    for play in final["plays"]:  # what the pre-fix producer stored
        play.update(gameSpread=2.5, homeFavorite=True, homeTeamSpread=2.5, gameSpreadAvailable=False)
    df = builder(final)
    for col in ("game_spread", "home_favorite", "home_team_spread"):
        assert df[col].null_count() == df.height, col
    assert df.schema["home_favorite"] == pl.Boolean and df.schema["game_spread"] == pl.Float64


def test_release_builder_keeps_a_real_line() -> None:
    from sportsdataverse.mbb.mbb_play_by_play import helper_mbb_play_by_play

    df = helper_mbb_play_by_play(mbb_pbp.helper_mbb_pbp(401856600, copy.deepcopy(_raw("mbb_401856600.json.gz"))))
    assert df["home_team_spread"].unique().to_list() == [6.5]
    assert df["home_favorite"].unique().to_list() == [True]


@pytest.mark.parametrize("pickcenter", [[], None], ids=["empty", "missing"])
def test_nhl_pickcenter_without_a_line_is_null(pickcenter) -> None:
    """fastRhockey parity audit 06, P0-5: no invented 1.5 puck line, 5.5 total or home favorite."""
    from sportsdataverse.nhl.nhl_pbp import helper_nhl_pickcenter

    out = helper_nhl_pickcenter({"pickcenter": pickcenter})
    assert out == {"gameSpread": None, "overUnder": None, "homeFavorite": None, "gameSpreadAvailable": False}


def test_nhl_one_provider_is_a_line() -> None:
    """A lone provider used to fall through ``> 1`` to the invented defaults."""
    from sportsdataverse.nhl.nhl_pbp import helper_nhl_pickcenter

    row = {"provider": {"id": "100"}, "spread": -1.5, "overUnder": 6.5, "homeTeamOdds": {"favorite": True}}
    out = helper_nhl_pickcenter({"pickcenter": [row]})
    assert out == {"gameSpread": -1.5, "overUnder": 6.5, "homeFavorite": True, "gameSpreadAvailable": True}


def test_nhl_game_without_a_line_has_null_spreads_on_every_play(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.nhl import nhl_pbp

    summary = json.loads((FIX / "summary_nhl.json").read_text(encoding="utf-8"))  # 2024 SCF G7, no pickcenter
    assert not summary.get("pickcenter")
    monkeypatch.setattr(nhl_pbp, "_download_json", lambda *a, **k: summary)
    plays = pl.DataFrame(nhl_pbp.espn_nhl_pbp(401675111)["plays"], infer_schema_length=None)
    for col in ("gameSpread", "homeFavorite", "homeTeamSpread"):
        assert plays[col].null_count() == plays.height, col


@pytest.mark.parametrize(("spread", "favorite"), [(-1.5, True), (1.5, False), (0.0, None)])
def test_nhl_favorite_falls_back_to_the_spread_sign(spread: float, favorite) -> None:
    """No ``homeTeamOdds.favorite``: the spread is the home line, so a negative one is a home favorite."""
    from sportsdataverse.nhl.nhl_pbp import helper_nhl_pickcenter

    out = helper_nhl_pickcenter({"pickcenter": [{"provider": {"id": "100"}, "spread": spread}]})
    assert out["homeFavorite"] is favorite and out["gameSpreadAvailable"] is True


def test_an_ndarray_pickcenter_is_no_line() -> None:
    """``espn_nhl_pbp`` fills an absent ``pickcenter`` with ``np.array([])``; bool() on it raises in NumPy 2."""
    from sportsdataverse._espn_basketball_pbp import pickcenter_odds
    from sportsdataverse.nhl.nhl_pbp import helper_nhl_pickcenter

    none = {"gameSpread": None, "overUnder": None, "homeFavorite": None, "gameSpreadAvailable": False}
    assert helper_nhl_pickcenter({"pickcenter": np.array([])}) == none
    assert pickcenter_odds(np.array([]), None) == none


def test_nhl_favorite_flag_without_a_spread_is_no_favorite() -> None:
    from sportsdataverse.nhl.nhl_pbp import helper_nhl_pickcenter

    out = helper_nhl_pickcenter({"pickcenter": [{"provider": {"id": "100"}, "homeTeamOdds": {"favorite": True}}]})
    assert out["homeFavorite"] is None and out["gameSpreadAvailable"] is False


def test_nhl_favorite_comes_from_the_spread_row() -> None:
    """A favorite flag on another provider's row (no spread there) is not paired with this spread."""
    from sportsdataverse.nhl.nhl_pbp import helper_nhl_pickcenter

    rows = [
        {"provider": {"id": "100"}, "homeTeamOdds": {"favorite": False}},  # record-only row, sorts first
        {"provider": {"id": "200"}, "spread": -1.5, "homeTeamOdds": {"favorite": True}},
    ]
    out = helper_nhl_pickcenter({"pickcenter": rows})
    assert (out["gameSpread"], out["homeFavorite"], out["gameSpreadAvailable"]) == (-1.5, True, True)


def _stored_final(lg: str, game_id: int) -> dict:
    return _raw(f"final/{lg}_final_{game_id}.json.gz")


def _release_builder(lg: str):
    import importlib

    return getattr(importlib.import_module(f"sportsdataverse.{lg}.{lg}_play_by_play"), f"helper_{lg}_play_by_play")


@pytest.mark.parametrize(
    ("lg", "game_id", "line"),
    [
        ("mbb", 401808271, (-5.5, True, 5.5)),  # DraftKings TENN (home) -5.5 (#1088)
        ("wbb", 401513491, (-2.5, True, 2.5)),
        ("wnba", 401230795, (8.0, False, -8.0)),  # away favored
        ("nba", 400578320, (-3.0, True, 3.0)),
    ],
)
def test_release_builder_reads_the_line_from_pickcenter(lg: str, game_id: int, line: tuple) -> None:
    """Stored per-play keys say no line (2.5 / unavailable) while the same file's pickcenter has one.

    ``game_spread`` is pickcenter's own home line (negative = home favored) and ``home_team_spread`` the
    expected home margin, its negation (ACC-0214)."""
    final = _stored_final(lg, game_id)
    espn_line = next(
        float(p["spread"])
        for p in sorted(final["pickcenter"], key=lambda p: str((p.get("provider") or {}).get("id")))
        if p.get("spread") is not None
    )  # the producers read providers in str(provider.id) order
    assert final["plays"][0]["gameSpreadAvailable"] is False and final["plays"][0]["gameSpread"] == 2.5
    df = _release_builder(lg)(final)
    got = df.select("game_spread", "home_favorite", "home_team_spread", "game_spread_available").unique().rows()
    assert got == [(*line, True)]
    assert got[0][0] == espn_line and got[0][2] == -espn_line and got[0][1] == (espn_line < 0)
    assert df.schema["game_spread"] == pl.Float64 and df.schema["home_favorite"] == pl.Boolean


def test_release_builder_without_any_line_stays_null() -> None:
    """No pickcenter line and a stored invented 2.5: null, never a default (#1044 / #1047)."""
    final = _stored_final("wbb", 400995120)
    assert final["plays"][0]["gameSpread"] == 2.5 and final["plays"][0]["gameSpreadAvailable"] is False
    df = _release_builder("wbb")(final)
    for col in ("game_spread", "home_favorite", "home_team_spread"):
        assert df[col].null_count() == df.height, col
    assert df["game_spread_available"].unique().to_list() == [False]


def test_release_builder_reads_pickcenter_when_the_plays_carry_no_line_keys() -> None:
    final = _stored_final("mbb", 401808271)
    for play in final["plays"]:
        for key in ("gameSpread", "homeFavorite", "gameSpreadAvailable", "homeTeamSpread"):
            del play[key]
    df = _release_builder("mbb")(final)
    assert df.select("game_spread", "home_favorite", "home_team_spread").unique().rows() == [(-5.5, True, 5.5)]


def test_release_builder_keeps_a_stored_line() -> None:
    """A stored available line is what the releases carry: pickcenter does not overwrite it. Its ``gameSpread`` is
    published as ESPN's signed home line (ACC-0214), ``-homeTeamSpread``, whichever way the capture stored it."""
    final = _stored_final("mbb", 401808271)
    for play in final["plays"]:
        play.update(gameSpread=-7.0, homeFavorite=True, homeTeamSpread=7.0, gameSpreadAvailable=True)
    df = _release_builder("mbb")(final)
    assert df.select("game_spread", "home_team_spread").unique().rows() == [(-7.0, 7.0)]
    # a newer capture stored it unsigned: the sign comes back from homeTeamSpread
    for play in final["plays"]:
        play.update(gameSpread=7.0)
    assert _release_builder("mbb")(final).select("game_spread").unique().rows() == [(-7.0,)]
    for play in final["plays"]:
        play.update(gameSpread=-7.0)
    # pickcenter absent, or unparseable: the stored line is never touched
    for pickcenter in (None, [{"provider": {"id": "45"}, "spread": "OFF"}]):
        final["pickcenter"] = pickcenter
        df = _release_builder("mbb")(final)
        assert df.select("game_spread", "home_team_spread").unique().rows() == [(-7.0, 7.0)]


@pytest.mark.parametrize("reverse", [False, True])
def test_missing_team_abbreviation_preserves_scoring_and_sides(reverse: bool) -> None:
    raw = _raw("mbb_400507280.json.gz")
    if reverse:
        raw["header"]["competitions"][0]["competitors"].reverse()
    frame = _release_builder("mbb")(mbb_pbp.helper_mbb_pbp(400507280, raw))
    assert frame.height == 316
    assert frame.select("home_score", "away_score").row(-1) == (62, 65)
    assert frame.select("home_team_id", "away_team_id").unique().rows() == [(2379, 95026)]
    assert frame["home_team_abbrev"].unique().to_list() == ["UMES"]
    assert frame["away_team_abbrev"].null_count() == frame.height
    assert frame.schema["away_team_abbrev"] == pl.String


@pytest.mark.parametrize(("lg", "game_id"), NO_LINE_GAMES)
def test_basketball_abbreviations_are_optional_on_both_sides(lg: str, game_id: int) -> None:
    raw = _raw(f"{lg}_{game_id}.json.gz")
    first, second = raw["header"]["competitions"][0]["competitors"]
    first["team"]["abbreviation"] = None
    second["team"].pop("abbreviation", None)
    helper = getattr(MODULES[lg], f"helper_{lg}_pbp")
    frame = _release_builder(lg)(helper(game_id, raw))
    assert frame.height > 0
    for side in ("home", "away"):
        abbr = frame[f"{side}_team_abbrev"]
        assert abbr.dtype == pl.String and abbr.null_count() == frame.height


def test_missing_abbreviation_does_not_relax_team_id_requirements() -> None:
    raw = _raw("mbb_400507280.json.gz")
    team = raw["header"]["competitions"][0]["competitors"][1]["team"]
    team["id"] = "unknown"
    with pytest.raises(ValueError):
        mbb_pbp.helper_mbb_pbp(400507280, copy.deepcopy(raw))
    del team["id"]
    with pytest.raises(KeyError, match="id"):
        mbb_pbp.helper_mbb_pbp(400507280, raw)
