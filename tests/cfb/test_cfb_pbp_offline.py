import copy
import gzip
import json
import os
import subprocess
import sys
import warnings
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal

import sportsdataverse.cfb.cfb_pbp as cfb_pbp_mod
from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _drop_espn_play_copies, _drop_feed_snapshot_copies
from sportsdataverse.errors import AssetFetchError, DefaultOddsWarning, PlayOrderWarning

# the default-odds captures processed here warn incidentally; test_default_odds_warn asserts it;
# 401628439 warns PlayOrderWarning, asserted by
# test_cfb_whole_game_oracle.py::test_period_monotonic_or_the_step_back_warns
pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parent / "fixtures"


def _load_summary(name="summary_401628455.json"):
    return json.loads((FIX / name).read_text())


def test_raw_allowlist_includes_injuries_and_gamenotes(monkeypatch):
    summary = _load_summary()
    summary["injuries"] = [{"team": {"id": "333"}, "injuries": []}]
    summary["gameNotes"] = [{"type": "note", "headline": "Week 1"}]

    class _Resp:
        def json(self):
            return summary

    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp.download", lambda *a, **k: _Resp())
    raw = CFBPlayProcess(gameId=401628455, raw=True).espn_cfb_pbp()
    assert "injuries" in raw and raw["injuries"], "injuries dropped by raw allowlist"
    assert "gameNotes" in raw and raw["gameNotes"], "gameNotes dropped by raw allowlist"


def test_odds_source_tag_summary_path():
    proc = CFBPlayProcess(gameId=401628455)
    pbp_txt = {
        "pickcenter": [
            {"provider": {"id": "58"}, "spread": -7.5, "overUnder": 52.5, "homeTeamOdds": {"favorite": True}},
            {"provider": {"id": "1002"}, "spread": -7.0, "overUnder": 52.0, "homeTeamOdds": {"favorite": True}},
        ],
    }
    proc._CFBPlayProcess__helper_cfb_pickcenter(pbp_txt)
    assert proc.odds_source == "summary_pickcenter"
    assert proc.gameSpreadAvailable is True


def test_one_provider_line_is_used_when_the_core_odds_request_fails(monkeypatch):
    """Audit #25: 401858224's summary has ONE provider (spread 2.5, total 51.5, AWAY favored). Live, the
    core odds endpoint is asked first; when it fails, that line must win over the defaults (home favored, 55.5)."""

    def _down(*a, **k):
        raise OSError("odds endpoint down")

    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp._download_json", _down)
    summary = json.loads((FIX / "summary_401858224.json").read_text(encoding="utf-8"))
    assert len(summary["pickcenter"]) == 1
    proc = CFBPlayProcess(gameId=401858224)
    with warnings.catch_warnings():
        warnings.simplefilter("error", DefaultOddsWarning)
        odds = proc._CFBPlayProcess__helper_cfb_pickcenter(summary)
    assert proc.odds_source == "summary_pickcenter"
    assert odds["homeFavorite"] is False and odds["overUnder"] == 51.5 and odds["gameSpreadAvailable"] is True


_DEFAULT_ODDS_WARNING = (
    r"CFB game 401628455: no pregame spread is available \(odds_source='{}', gameSpreadAvailable=False\)"
)
_ODDS_KEYS = ("gameSpread", "overUnder", "homeFavorite", "gameSpreadAvailable")


def test_default_odds_warn():
    """W-M14 / R828-2: a default-odds capture warns, and so does its rebuild through the persisted odds.

    401628455 (2024) has an empty ``pickcenter``; offline that resolves to the default spread. The
    rebuild comes back ``odds_source="injected"`` with ``gameSpreadAvailable`` still False, so it must
    warn too: a gate on ``odds_source != "default"`` alone would pass it.
    """
    proc = CFBPlayProcess(gameId=401628455, join_participants=False)
    proc.espn_cfb_pbp(summary=_load_summary())
    with pytest.warns(DefaultOddsWarning, match=_DEFAULT_ODDS_WARNING.format("default")):
        pbp_txt, _ = proc._CFBPlayProcess__helper_cfb_pbp(copy.deepcopy(proc.json))
    persisted = json.loads(json.dumps({k: pbp_txt[k] for k in _ODDS_KEYS}))
    assert persisted == {"gameSpread": 2.5, "overUnder": 55.5, "homeFavorite": True, "gameSpreadAvailable": False}
    again = CFBPlayProcess(gameId=401628455, join_participants=False, odds_override=persisted)
    again.espn_cfb_pbp(summary=_load_summary())
    with pytest.warns(DefaultOddsWarning, match=_DEFAULT_ODDS_WARNING.format("injected")):
        re_txt, _ = again._CFBPlayProcess__helper_cfb_pbp(copy.deepcopy(again.json))
    assert re_txt["odds_source"] == "injected"
    assert re_txt["gameSpreadAvailable"] is False


def test_default_odds_warning_not_on_pickcenter_capture():
    """A capture whose pickcenter carries a spread (401301042) never warns, nor does its rebuild."""
    summary = json.loads((FIX / "summary_401301042.json").read_text(encoding="utf-8"))
    with warnings.catch_warnings():
        warnings.simplefilter("error", DefaultOddsWarning)
        proc = CFBPlayProcess(gameId=401301042, join_participants=False)
        proc.espn_cfb_pbp(summary=summary)
        pbp_txt, _ = proc._CFBPlayProcess__helper_cfb_pbp(copy.deepcopy(proc.json))
        assert pbp_txt["odds_source"] == "summary_pickcenter"
        again = CFBPlayProcess(
            gameId=401301042,
            join_participants=False,
            odds_override=json.loads(json.dumps({k: pbp_txt[k] for k in _ODDS_KEYS})),
        )
        again.espn_cfb_pbp(summary=summary)
        again._CFBPlayProcess__helper_cfb_pbp(copy.deepcopy(again.json))


def test_default_odds_warning_not_on_core_odds_api_spread(monkeypatch):
    """R828-9: an empty pickcenter whose core odds endpoint carries a spread (live 2024+) never warns."""
    odds = {
        "items": [
            {"provider": {"name": "ESPN BET"}, "spread": -6.5, "overUnder": 51.5, "homeTeamOdds": {"favorite": True}}
        ]
    }
    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp._download_json", lambda *a, **k: odds)
    proc = CFBPlayProcess(gameId=401628455, join_participants=False)
    with warnings.catch_warnings():
        warnings.simplefilter("error", DefaultOddsWarning)
        init = proc._CFBPlayProcess__helper_cfb_pickcenter({"pickcenter": []})
    assert proc.odds_source == "core_odds_api"
    assert init == {
        "gameSpread": -6.5,
        "overUnder": 51.5,
        "homeFavorite": True,
        "gameSpreadAvailable": True,
        "overUnderAvailable": True,
    }


_DEFAULT_TOTAL_WARNING = r"CFB game {}: no pregame total is available \(odds_source='{}'\)"


def _pickcenter_odds(game_id: int, edit=None) -> dict:
    """Resolve a real capture's odds offline, after ``edit`` mutates its pickcenter providers."""
    summary = json.loads((FIX / f"summary_{game_id}.json").read_text(encoding="utf-8"))
    for provider in summary["pickcenter"]:
        (edit or (lambda _: None))(provider)
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    return proc._CFBPlayProcess__helper_cfb_pickcenter(copy.deepcopy(proc.json))


def test_pickcenter_without_a_total_defaults_it_and_warns():
    """R828-3: no provider in 400869817's pickcenter has a total; it was 55.0 (55.5 on every other
    path) with no warning. The total feeds the fourth-down surface's implied team totals."""
    with pytest.warns(DefaultOddsWarning, match=_DEFAULT_TOTAL_WARNING.format(400869817, "summary_pickcenter")):
        odds = _pickcenter_odds(400869817)
    assert odds["overUnder"] == 55.5
    assert odds["gameSpreadAvailable"] is True
    assert odds["overUnderAvailable"] is False


def test_pickcenter_all_null_total_does_not_raise():
    """R828-3: an explicit null total on every provider raised IndexError on the empty filter."""
    with pytest.warns(DefaultOddsWarning, match=_DEFAULT_TOTAL_WARNING.format(401301042, "summary_pickcenter")):
        odds = _pickcenter_odds(401301042, lambda provider: provider.update(overUnder=None))
    assert odds["overUnder"] == 55.5
    assert odds["gameSpreadAvailable"] is True
    assert odds["overUnderAvailable"] is False


def test_pickcenter_all_null_spread_takes_the_default_path():
    """C-NF-10(b): a pickcenter whose providers all carry a null spread raised IndexError; it is no
    spread, so it takes the empty-pickcenter path (offline: the defaults, warned)."""
    with pytest.warns(DefaultOddsWarning, match=r"CFB game 401301042: no pregame spread is available"):
        odds = _pickcenter_odds(401301042, lambda provider: provider.update(spread=None))
    assert odds == {
        "gameSpread": 2.5,
        "overUnder": 55.5,
        "homeFavorite": True,
        "gameSpreadAvailable": False,
        "overUnderAvailable": False,
    }


def test_core_odds_api_spread_without_a_total_warns(monkeypatch):
    """R828-3: the core odds endpoint's ESPN BET item with a spread and no total defaults the total, warned."""
    odds = {"items": [{"provider": {"name": "ESPN BET"}, "spread": -6.5, "homeTeamOdds": {"favorite": True}}]}
    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp._download_json", lambda *a, **k: odds)
    proc = CFBPlayProcess(gameId=401628455, join_participants=False)
    with pytest.warns(DefaultOddsWarning, match=_DEFAULT_TOTAL_WARNING.format(401628455, "core_odds_api")):
        init = proc._CFBPlayProcess__helper_cfb_pickcenter({"pickcenter": []})
    assert init == {
        "gameSpread": -6.5,
        "overUnder": 55.5,
        "homeFavorite": True,
        "gameSpreadAvailable": True,
        "overUnderAvailable": False,
    }


def _processed(game_id: int, odds_override=None, match=None) -> CFBPlayProcess:
    """Run a committed capture's full pipeline offline; ``match`` asserts the DefaultOddsWarning text."""
    summary = json.loads((FIX / f"summary_{game_id}.json").read_text(encoding="utf-8"))
    proc = CFBPlayProcess(gameId=game_id, join_participants=False, odds_override=odds_override)
    proc.espn_cfb_pbp(summary=summary)
    if match is None:
        with warnings.catch_warnings():
            warnings.simplefilter("error", DefaultOddsWarning)
            proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    else:
        with pytest.warns(DefaultOddsWarning, match=match):
            proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc


def test_a_defaulted_total_is_flagged_and_survives_the_rebuild():
    """R837-2 / R837-3: 400869817's pickcenter has a spread and no total, so its 55.5 total is a default.

    ``overUnderAvailable`` False records it in the payload and on every play (``gameSpreadAvailable``
    stays True, so a gate on that column alone passed the game). Fed back as ``odds_override`` the
    rebuild is ``odds_source="injected"``, keeps the flag and warns again: before, it relabelled the
    default as an injected market total, unwarned. The fourth-down recommendation is kept (owner ruling
    R837-3); the column is how a consumer tells the total apart.
    """
    proc = _processed(400869817, match=_DEFAULT_TOTAL_WARNING.format(400869817, "summary_pickcenter"))
    assert proc.json["overUnderAvailable"] is False
    assert proc.json["gameSpreadAvailable"] is True
    assert proc.plays_frame["overUnderAvailable"].unique().to_list() == [False]
    persisted = json.loads(json.dumps({k: proc.json[k] for k in (*_ODDS_KEYS, "overUnderAvailable")}))
    again = _processed(400869817, persisted, match=_DEFAULT_TOTAL_WARNING.format(400869817, "injected"))
    assert again.json["odds_source"] == "injected"
    assert again.json["overUnderAvailable"] is False
    assert again.plays_frame["overUnderAvailable"].unique().to_list() == [False]
    assert again.plays_frame["EPA"].equals(proc.plays_frame["EPA"])


def test_a_market_total_is_flagged_available():
    """401301042's pickcenter carries a total: ``overUnderAvailable`` True, no warning."""
    proc = _processed(401301042)
    assert proc.json["overUnderAvailable"] is True
    assert proc.plays_frame["overUnderAvailable"].unique().to_list() == [True]


def _assert_flag(plays: pl.DataFrame, column: str, expected: bool) -> None:
    """``column`` is a Boolean with ``expected`` on every play: never null, never mixed."""
    assert plays[column].dtype == pl.Boolean
    assert plays[column].null_count() == 0
    assert plays[column].unique().to_list() == [expected]


def test_a_game_with_no_odds_has_both_flags_false_and_the_default_inputs():
    """ACC-2026-0112: 401628455 (2024) has an empty pickcenter, so offline no market line is found. The
    model still gets the neutral inputs it was trained with (spread 2.5, home favored, total 55.5), and
    both flags are False on every play and in the payload, so a consumer can drop the game."""
    proc = _processed(401628455, match=_DEFAULT_ODDS_WARNING.format("default"))
    plays = proc.plays_frame
    _assert_flag(plays, "gameSpreadAvailable", False)
    _assert_flag(plays, "overUnderAvailable", False)
    assert plays["gameSpread"].unique().to_list() == [2.5]
    assert plays["homeFavorite"].unique().to_list() == [True]
    assert plays["overUnder"].unique().to_list() == [55.5]
    assert proc.json["gameSpreadAvailable"] is False
    assert proc.json["overUnderAvailable"] is False


def test_a_game_with_odds_has_both_flags_true():
    """ACC-2026-0112: 401301042's pickcenter carries a spread and a total: both flags True on every play."""
    proc = _processed(401301042)
    _assert_flag(proc.plays_frame, "gameSpreadAvailable", True)
    _assert_flag(proc.plays_frame, "overUnderAvailable", True)
    assert proc.json["gameSpreadAvailable"] is True
    assert proc.json["overUnderAvailable"] is True


@pytest.mark.parametrize(("game_id", "expected"), [(400869817, False), (401301042, True)])
def test_an_override_without_the_flag_resolves_it_and_changes_nothing_else(game_id, expected):
    """ACC-2026-0112 (replaces R895-1's null): an ``odds_override`` without ``overUnderAvailable`` (every
    payload persisted before the key, and the cfb-raw reprocess that built the published release) left
    the column null on every play of every season. It now resolves to True only when the override has a
    market spread and a total other than the 55.5 default. 400869817's defaulted total stays False (a
    guess of True would call it a market total, R837-2) and warns; 401301042's market total is True. The
    rebuild equals the original run column for column, the flag, EPA and WP included."""
    total_warning = None if expected else _DEFAULT_TOTAL_WARNING.format(game_id, ".*")
    first = _processed(game_id, match=total_warning)
    legacy = json.loads(json.dumps({k: first.json[k] for k in _ODDS_KEYS}))
    again = _processed(
        game_id,
        legacy,
        match=None if expected else _DEFAULT_TOTAL_WARNING.format(game_id, "injected"),
    )
    assert again.json["odds_source"] == "injected"
    assert again.json["overUnderAvailable"] is expected
    _assert_flag(again.plays_frame, "overUnderAvailable", expected)
    assert_frame_equal(again.plays_frame, first.plays_frame)


def test_a_legacy_default_odds_override_has_no_market_total():
    """A legacy four-key override with ``gameSpreadAvailable`` False still warns the default spread, and
    its total resolves to False: no market line was found for the game."""
    proc = CFBPlayProcess(
        gameId=401628455,
        odds_override={
            "gameSpread": 2.5,
            "overUnder": 55.5,
            "homeFavorite": True,
            "gameSpreadAvailable": False,
        },
    )
    with pytest.warns(DefaultOddsWarning, match=_DEFAULT_ODDS_WARNING.format("injected")):
        init = proc._CFBPlayProcess__helper_cfb_pickcenter({"pickcenter": []})
    assert init["gameSpreadAvailable"] is False
    assert init["overUnderAvailable"] is False


@pytest.mark.parametrize(("spread_available", "expected"), [(True, True), (False, False)])
def test_a_non_default_total_resolves_with_the_spread_flag(spread_available, expected):
    """A legacy override with 401858224's one-provider line (2.5 away favored, total 51.5) resolves True
    with a market spread. Without one no market line was found, so the total is not called a market one."""
    odds = {"gameSpread": 2.5, "overUnder": 51.5, "homeFavorite": False, "gameSpreadAvailable": spread_available}
    proc = CFBPlayProcess(gameId=401858224, odds_override=odds)
    assert proc.odds_override["overUnderAvailable"] is expected
    # a NaN total is no market total
    nan = CFBPlayProcess(gameId=401858224, odds_override={**odds, "overUnder": float("nan")})
    assert nan.odds_override["overUnderAvailable"] is False


def test_a_short_completed_game_carries_the_odds_flags():
    """ACC-2026-0112: 322450006 (2012, final, 26 plays) takes the too-few-plays early return, which skipped
    the game-level columns, so such a game's plays had null odds and null flags in the release
    (400548070 in 2014). The early return now carries the odds inputs and both flags: its own pickcenter
    line (teamrankings 4.5 / 49.5), and the defaults through a rebuild that found none. It still gets no
    EPA / WP."""
    summary = json.loads(gzip.open(FIX / "partial_final_322450006.json.gz", "rt", encoding="utf-8").read())
    no_line = {"gameSpread": 2.5, "overUnder": 55.5, "homeFavorite": True, "gameSpreadAvailable": False}
    # teamrankings has the away team favored: the home team's spread is -4.5
    for odds, flag, spread, home, total in ((None, True, 4.5, -4.5, 49.5), (no_line, False, 2.5, 2.5, 55.5)):
        proc = CFBPlayProcess(gameId=322450006, join_participants=False, odds_override=odds)
        proc.espn_cfb_pbp(summary=copy.deepcopy(summary))
        payload = proc.run_processing_pipeline()
        assert proc.plays_frame is None
        plays = pl.from_dicts(payload["plays"], infer_schema_length=None)
        assert plays.height == 26
        _assert_flag(plays, "gameSpreadAvailable", flag)
        _assert_flag(plays, "overUnderAvailable", flag)
        assert plays["gameSpread"].unique().to_list() == [spread]
        assert plays["homeTeamSpread"].unique().to_list() == [home]
        assert plays["overUnder"].unique().to_list() == [total]
        assert "EPA" not in plays.columns


_LEGACY = {"gameSpread": 7.0, "overUnder": 55.5, "homeFavorite": True, "gameSpreadAvailable": True}


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (True, True),
        (False, False),
        (None, False),
        ("False", False),
        ("true", True),
        ("0", False),
        ("1", True),
        (0, False),
    ],
)
def test_the_override_flag_is_read_strictly(value, expected):
    """R895-5: ``bool("False")`` is True; the new key reads a string flag by its text. None (unknown)
    resolves, and ``_LEGACY``'s total is the 55.5 default, so it is not a market total."""
    proc = CFBPlayProcess(gameId=401628455, odds_override={**_LEGACY, "overUnderAvailable": value})
    assert proc.odds_override["overUnderAvailable"] is expected


@pytest.mark.parametrize("value", [float("nan"), pd.NA, pd.NaT, np.nan])
def test_a_pandas_missing_override_flag_is_unknown(value):
    """R895-7: an override built from a pandas row of older data carries NaN / ``pd.NA`` for the absent
    column; that is unknown, as a missing key is, not an error, and resolves the same way (False on
    ``_LEGACY``'s default 55.5 total)."""
    proc = CFBPlayProcess(gameId=401628455, odds_override={**_LEGACY, "overUnderAvailable": value})
    assert proc.odds_override["overUnderAvailable"] is False


@pytest.mark.parametrize("value", ["no", "", 2, 0.5, [False]])
def test_the_override_flag_rejects_anything_else(value):
    with pytest.raises(ValueError, match="overUnderAvailable"):
        CFBPlayProcess(gameId=401628455, odds_override={**_LEGACY, "overUnderAvailable": value})


_TWO_STATE = [
    (True, True),
    (False, False),
    ("False", False),
    ("TRUE", True),
    (" 0 ", False),
    ("1", True),
    (0, False),
    (1, True),
]


@pytest.mark.parametrize("key", ["homeFavorite", "gameSpreadAvailable"])
@pytest.mark.parametrize(("value", "expected"), _TWO_STATE)
def test_the_required_override_flags_are_read_strictly(key, value, expected):
    """WB-cfb-8: ``bool("False")`` is True, so the two required flags read a string by its text too."""
    proc = CFBPlayProcess(gameId=401628455, odds_override={**_LEGACY, key: value})
    assert proc.odds_override[key] is expected


@pytest.mark.parametrize("key", ["homeFavorite", "gameSpreadAvailable"])
@pytest.mark.parametrize("value", [None, float("nan"), "no", "", 2, 0.5, [False]])
def test_the_required_override_flags_reject_anything_else(key, value):
    """The two keys are required, so None (or a pandas NaN) is an error here, not unknown."""
    with pytest.raises(ValueError, match=key):
        CFBPlayProcess(gameId=401628455, odds_override={**_LEGACY, key: value})


def _core_odds_init(monkeypatch, getter):
    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp._download_json", getter)
    proc = CFBPlayProcess(gameId=401628455, join_participants=False)
    with pytest.warns(DefaultOddsWarning, match=_DEFAULT_ODDS_WARNING.format("default")):
        return proc._CFBPlayProcess__helper_cfb_pickcenter({"pickcenter": []})


def test_a_failed_core_odds_fetch_has_no_market_total(monkeypatch):
    """R895-2: the core odds endpoint raising falls back to the default pair, total included."""

    def _boom(*a, **k):
        raise AssetFetchError("core odds unavailable")

    assert _core_odds_init(monkeypatch, _boom)["overUnderAvailable"] is False


def test_an_empty_core_odds_collection_has_no_market_total(monkeypatch):
    """R895-2: an odds collection with no items falls back to the default pair, total included."""
    assert _core_odds_init(monkeypatch, lambda *a, **k: {"items": []})["overUnderAvailable"] is False


def test_processing_leaves_the_root_logger_alone():
    """R828-5: ``cfb_pbp`` logged through the root module (``logging.debug``), which runs
    ``logging.basicConfig()`` on an unconfigured root: processing a game installed a stderr handler on
    the host's root logger. It logs through its own ``sdv.cfb_pbp`` logger now. A subprocess, because
    pytest's own capture handlers sit on the root logger here."""
    script = "\n".join(
        [
            "import json, logging, sys",
            "from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess",
            "before = list(logging.getLogger().handlers)",
            "summary = json.loads(open(sys.argv[1], encoding='utf-8').read())",
            "CFBPlayProcess(gameId=401301042, join_participants=False).espn_cfb_pbp(summary=summary)",
            "print('ROOT_HANDLERS', len(before), len(logging.getLogger().handlers))",
        ]
    )
    env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[2])}
    out = subprocess.run(
        [sys.executable, "-c", script, str(FIX / "summary_401301042.json")],
        capture_output=True,
        text=True,
        env=env,
        check=True,
        timeout=300,
    )
    assert "ROOT_HANDLERS 0 0" in out.stdout, out.stdout + out.stderr


def _process_capture(game_id: int, edit=None) -> CFBPlayProcess:
    """Process a committed capture offline, after ``edit`` mutates each of its drive plays."""
    path = next(FIX.glob(f"summary_{game_id}*.json*"))
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    for drive in summary["drives"]["previous"]:
        for play in drive["plays"]:
            (edit or (lambda _: None))(play)
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc


def test_the_literal_null_play_text_is_not_a_player_name():
    """C-L6: ESPN's play text "null punt blocked by blocked by" (401628559) named a punter "null"."""
    plays = _process_capture(401628559).plays_frame
    row = plays.filter(pl.col("id") == 401628559102988701)
    assert row["text"].to_list() == ["null punt blocked by blocked by"]
    assert row["punter_player_name"].to_list() == [None]


def test_the_pass_flag_literals_fold_case():
    """C-L16: cfbfastR matches "sacked" with ignore_case. 401628334's sacked-and-recovered fumble is a
    pass play whatever the case of its text (the captures carry no other casing, so this edits one)."""
    sack_id = 401628334102944601

    def shout(play):
        if int(play["id"]) == sack_id:
            play["text"] = play["text"].replace("sacked", "SACKED")

    row = _process_capture(401628334, shout).plays_frame.filter(pl.col("id") == sack_id)
    assert row["type.text"].to_list() == ["Fumble Recovery (Own)"]
    assert "SACKED" in row["text"].item()
    assert row.select("pass", "sack").rows() == [(True, True)]


def test_an_out_of_scheme_play_id_is_placed_by_its_clock():
    """C-M18: 401425418's Q3 kickoff (id 4014254180 among 18-digit ids) sits between the 5:20 and 5:14 plays."""
    with warnings.catch_warnings():
        warnings.simplefilter("error", PlayOrderWarning)
        plays = _process_capture(401425418).plays_frame
    at = plays["id"].to_list().index(4014254180)
    assert at > 0
    assert plays["period"].to_list()[at - 1 : at + 2] == [3, 3, 3]
    assert plays["clock.displayValue"].to_list()[at - 1 : at + 2] == ["5:20", "5:14", "5:14"]


@pytest.mark.parametrize(
    ("game_id", "stray", "neighbours", "lead_text"),
    [
        # the feed files Western Michigan's personal foul AFTER the 9:41 touchdown, at the same clock
        (400548110, 4005481100, (400548110102905801, 400548110102905804), "Richard Montgomery run for 11 yds"),
        # the 11:58 rush follows the 13:23 pass; its twin's id sorts among the 14:43 plays, so a count
        # of the plays with more time left put it between the 13:23 punt and that pass. The processor's
        # second sort repairs the final order, but lead_text (read between the two) keeps the first
        # pass's neighbor: the 13:23 pass under a count, the 11:30 touchdown under the last-row rule
        (401420836, 4014208360, (401420836102867603, 401420836102886901), "Hunter Luepke run for 47 yds for a TD"),
    ],
    ids=["400548110-clock-tie", "401420836-id-not-clock-ordered"],
)
def test_an_out_of_scheme_play_follows_the_last_play_before_it(game_id, stray, neighbours, lead_text):
    """R837-1: the stray goes right after the last play of an earlier period, with more time left, or
    with the same clock and earlier in ESPN's feed -- not after a count of such plays."""
    with warnings.catch_warnings():
        warnings.simplefilter("error", PlayOrderWarning)
        plays = _process_capture(game_id).plays_frame
    ids = plays["id"].to_list()
    at = ids.index(stray)
    assert (ids[at - 1], ids[at + 1]) == neighbours
    assert plays["lead_text"][at].startswith(lead_text)


def test_out_of_scheme_placement_refuses_a_frame_without_its_row_order():
    """R908-2: without the pre-sort `_feed` column the tie-break has nothing to read, so it raises."""
    from sportsdataverse.cfb.cfb_pbp import _place_out_of_scheme_plays

    with pytest.raises(ValueError, match="_feed"):
        _place_out_of_scheme_plays(pl.DataFrame({"id": [1, 2, 3]}))


def test_a_play_copy_filed_outside_its_drive_is_counted_once():
    """R908-3: 401420836 files two plays twice under two ids, and the id sort strands one copy of each
    outside its drive: the 11:58 rush (``...102855603``) among the 14:43 plays, the 10:44 punt
    (``...104895504``) after the next drive's first run. The stranded copy goes, so Gonnella's carries
    and Steindorf's punts match ESPN's box score."""
    plays = _process_capture(401420836).plays_frame
    with gzip.open(next(FIX.glob("summary_401420836*")), "rt", encoding="utf-8") as fh:
        box = {
            (group["name"], athlete["athlete"]["displayName"]): athlete["stats"]
            for team in json.load(fh)["boxscore"]["players"]
            for group in team["statistics"]
            for athlete in group["athletes"]
        }
    carries = plays.filter((pl.col("rush") == True) & (pl.col("rusher_player_name") == "Dominic Gonnella"))
    assert [str(carries.height), str(carries["yds_rushed"].sum())] == box[("rushing", "Dominic Gonnella")][:2]
    punts = plays.filter((pl.col("punt") == True) & pl.col("text").str.starts_with("Kaedin Steindorf punt"))
    assert str(punts.height) == box[("punting", "Kaedin Steindorf")][0]
    ids = plays["id"].to_list()
    assert ids[ids.index(401420836102855601) + 1] == 401420836102855604  # the punt-return TD, then its kickoff
    assert {401420836102855603, 401420836104895504}.isdisjoint(ids)


_X = ("A", 1, 1, 1, 10, 75, "Rush", "X run for 3 yds", 3000)
_Y = ("A", 1, 1, 2, 7, 72, "Rush", "Y run for 2 yds", 2980)
_W = ("B", 1, 2, 1, 10, 80, "Rush", "W run for 1 yd", 2970)
_V = ("B", 1, 2, 2, 9, 79, "Rush", "V run for 1 yd", 2960)
_T = (*_X[:6], "Timeout", "Timeout A, clock 10:00", 3000)
_S = (*_X[:5], 0, *_X[6:])  # no start spot
_PLAY_COLS = ["drive.id", "period.number", "start.team.id", "start.down", "start.distance", "start.yardsToEndzone"]


def _plays(*rows) -> pl.DataFrame:
    cols = [*_PLAY_COLS, "type.text", "text", "start.adj_TimeSecsRem"]
    return pl.DataFrame([dict(zip(cols, r)) for r in rows]).with_row_index("id")


@pytest.mark.parametrize(
    ("order", "home", "copy", "kept"),
    [
        ("xYWcV", _X, _X, False),  # between two plays of the next drive: the copy goes
        ("xYcWV", _X, _X, True),  # after its drive's last play, so in its drive (a replayed down)
        ("WcYxV", _X, _X, True),  # before its drive's first play, so in its drive
        ("xYWcV", _X, (*_X[:7], "X run for 4 yds", 3000), True),  # other text: another play
        ("xYWcV", _X, (*_X[:8], 2990), True),  # other clock: another play
        ("xYWcV", _T, _T, True),  # a marker never goes
        ("xYWcV", _S, _S, True),  # no start spot: too little state to call it a copy
    ],
    ids=["stranded", "drive-end", "drive-start", "text", "clock", "marker", "spotless"],
)
def test_only_a_copy_stranded_outside_its_drive_goes(order, home, copy, kept):
    """R908-3, one case per guard: a row goes only when neither neighbor is in its drive and a row
    INSIDE its drive has the same drive, clock, start state, type and text."""
    row = {"x": home, "c": copy, "Y": _Y, "W": _W, "V": _V}
    df = _plays(*(row[k] for k in order))
    c = order.index("c")
    assert _drop_espn_play_copies(df)["id"].to_list() == [i for i in range(df.height) if kept or i != c]
    # without its twin inside the drive, the stranded row is a play and stays
    alone = df.filter(pl.col("id") != order.index("x"))
    assert _drop_espn_play_copies(alone)["id"].to_list() == alone["id"].to_list()


@pytest.mark.parametrize(
    ("game_id", "play_id", "kept"),
    [
        # each row stands outside its drive and matches a row inside the drive on every key but one
        (252462426, 252462426141, True),  # period: Q3 15:00 and the Q2 0:00 kickoff share one adjusted clock
        (400548291, 400548291101989406, True),  # down: "pass incomplete" on 3rd and 10, the twin on 1st and 10
        (401309834, 401309834101957706, True),  # distance: the 4th-and-12 punt, the twin 4th and 8
        (401524051, 401524051104936103, True),  # spot: 1st and 10 at the 37, the twin at the 25
        (401282272, 401282272104878311, True),  # play type "Kickoff Return (Offense)", the twin "Kickoff"
        (401636866, 401636866104866103, True),  # drive: the twin is filed in another drive, not this rule's call
        # the frame's last row has no next row; out of its drive, its field goal's in-drive twin sends it
        (292900218, 292900218135, False),
        # a clock most of the period shares tells no plays apart: 401327913 reads 0:00 on 95% of its rows
        # and files every kickoff in drive 1, yet scoringPlays has a score before each of these kickoffs
        (401327913, 401327913102000013, True),
        (401327913, 401327913102000033, True),
        (401327913, 401327913103000035, True),
    ],
    ids=[
        "period",
        "down",
        "distance",
        "spot",
        "type",
        "drive",
        "last-row",
        "blank-clock-1",
        "blank-clock-2",
        "blank-clock-3",
    ],
)
def test_a_stranded_copy_needs_every_key_of_its_twin(monkeypatch, game_id, play_id, kept):
    """R312-1, R312-2: one real row per match key (and per frame-edge or blank-clock rule) from the
    stranded_copies/ trimmed captures. ``_refiled_plays`` is out of the way: its drive-level match
    takes the "drive" row (401636866, a drive filed again), which this rule must leave alone."""
    monkeypatch.setattr(cfb_pbp_mod, "_drop_refiled_plays", lambda plays_df: plays_df)
    with gzip.open(FIX / "stranded_copies" / f"{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    assert (play_id in proc.plays_frame["id"].to_list()) is kept


@pytest.mark.parametrize("keys", [("end",), ("homeScore", "awayScore")], ids=lambda k: k[0])
def test_a_play_field_absent_from_every_play_does_not_crash(keys):
    """C-NF-10(a): a block absent from EVERY play leaves json_normalize no column for it; the plays
    build raised ColumnNotFoundError on ``end.down`` / ``homeScore``. Now those columns are null."""
    summary = _load_summary()
    for drive in summary["drives"]["previous"]:
        for play in drive["plays"]:
            for key in keys:
                play.pop(key, None)
    proc = CFBPlayProcess(gameId=401628455, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    assert proc.plays_frame.height > 100


def test_injected_odds_bypasses_network(monkeypatch):
    proc = CFBPlayProcess(
        gameId=401628455,
        odds_override={"gameSpread": -10.5, "overUnder": 60.0, "homeFavorite": True, "gameSpreadAvailable": True},
    )
    # If the override path regressed into the live cascade, this would raise.
    # The method uses dunder-both-sides naming so no Python name mangling applies;
    # patch the class to cover all instances.
    monkeypatch.setattr(
        CFBPlayProcess,
        "__helper__espn_cfb_odds_information__",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("live odds endpoint must not be called")),
    )
    proc._CFBPlayProcess__helper_cfb_pickcenter({"pickcenter": []})
    assert proc.gameSpread == -10.5
    assert proc.overUnder == 60.0
    assert proc.odds_source == "injected"


def test_join_participants_constructor_arg():
    """``join_participants`` is accepted as a constructor arg, not only as a
    post-construction attribute. ``CFBPlayProcess(gameId=..., join_participants=False)``
    selects the fetch-free fast path (skips the participants join + roster fetch)
    at construction. Previously the kwarg was swallowed by ``**kwargs`` and the
    pipeline read it via ``getattr(self, "join_participants", True)``, so passing
    it to the constructor silently no-op'd."""
    assert CFBPlayProcess(gameId=1).join_participants is True  # default: lookups on
    assert CFBPlayProcess(gameId=1, join_participants=False).join_participants is False
    assert CFBPlayProcess(gameId=1, join_participants=True).join_participants is True


def test_odds_override_validation():
    with pytest.raises(ValueError):
        CFBPlayProcess(gameId=1, odds_override={"gameSpread": -3.5})  # missing keys
    with pytest.raises(ValueError):
        CFBPlayProcess(gameId=1, odds_override=[1, 2, 3])  # not a dict


def _stub_competitor():
    """ESPN's placeholder competitor, verbatim key set from game 401256142 (2020).

    A negative team id with "TBD" location/abbreviation; note the ABSENT `name`,
    `color`, `logos` and `groups` that a real team carries.
    """
    return {
        "id": "-2",
        "uid": "s:20~l:23~t:-2",
        "location": "TBD",
        "abbreviation": "TBD",
        "displayName": "TBD",
        "nickname": "TBD",
        "links": [],
    }


def test_placeholder_competitor_raises_nodata(monkeypatch):
    """A TBD opponent has no play-by-play; fail catchably, not on KeyError: 'name'.

    2020 is full of these (COVID cancellations) -- 28 games in that season alone
    died deep inside __helper_cfb_game_data before this guard existed.
    """
    from sportsdataverse.errors import NoDataError

    summary = _load_summary()
    summary["header"]["competitions"][0]["competitors"][1]["team"] = _stub_competitor()

    class _Resp:
        def json(self):
            return summary

    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp.download", lambda *a, **k: _Resp())

    game = CFBPlayProcess(gameId=401256142)
    with pytest.raises(NoDataError, match="placeholder"):
        game.espn_cfb_pbp()
        game.run_processing_pipeline()


def test_missing_team_name_does_not_keyerror(monkeypatch):
    """A real team (positive id) missing only `name` must not raise KeyError.

    The stub guard above catches the TBD case; this pins the belt-and-braces
    .get("name", "") so any other payload shape degrades instead of crashing.
    """
    summary = _load_summary()
    team = summary["header"]["competitions"][0]["competitors"][1]["team"]
    team.pop("name", None)

    class _Resp:
        def json(self):
            return summary

    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp.download", lambda *a, **k: _Resp())

    game = CFBPlayProcess(gameId=401628455)
    try:
        game.espn_cfb_pbp()
        game.run_processing_pipeline()
    except KeyError as exc:  # pragma: no cover - the regression we are pinning
        pytest.fail(f"missing team key should not raise KeyError: {exc}")


# --- ESPN duplicate records whose clocks differ (C39 follow-up) -------------------------------


def _trimmed(game_id: int) -> dict:
    """Load a stored ESPN summary trimmed to the keys the processor reads.

    Provenance: copied from ``cfbfastR-cfb-raw/cfb/json/raw/{game_id}.json`` and
    reduced to ``boxscore``, ``drives``, ``gameInfo``, ``header``, ``pickcenter``
    and ``scoringPlays`` (the whole game is kept -- the processor short-circuits
    before the dedupe on a completed game with fewer than 50 plays, so a slice of
    a handful of plays would never reach the code under test).

    * ``summary_401411109_trimmed.json.gz`` -- Florida State @ Louisville, 2022 week 3.
      ESPN re-entered ten play records with a clock seconds apart from the copy they
      duplicate, including the two canonical pairs: "Jordan Travis pass intercepted"
      (3rd-and-9, 74 to go) at 9:59 and 9:51 and "Malik Cunningham pass incomplete to
      Tyler Hudson" (4th-and-2, 45 to go) at 5:18 and 4:42.
    * ``summary_303102638_trimmed.json.gz`` -- 2010: a touchdown filed as its own kick whose
      snap was 3rd and goal from the 13 (the only goal-to-go such snap past the 10, 2007-13).
    * ``summary_400547866_trimmed.json.gz``, ``summary_400547865_trimmed.json.gz``,
      ``summary_400548023_trimmed.json.gz`` -- 2014 games with an ESPN-typed blocked field goal
      the removed "Extra Point Missed" string relabels mistyped (#641).
    * ``summary_242972641_trimmed.json.gz`` -- Texas @ Texas Tech, 2004 week 9. The
      2004 feed repeats the start state on the next row 49 times; none of those rows
      is a duplicate, and all of them must survive.
    * ``summary_401858228_trimmed.json.gz`` -- Mercer @ Georgia Tech, 2026 week 3. GT
      leads 30-6 in the third when Mercer returns a blocked kick try for a defensive
      two-point conversion.
    * ``summary_401234597_trimmed.json.gz`` -- North Carolina @ Boston College, 2020
      week 5. BC's touchdown with 0:45 left makes it 22-24, and UNC returns the two-point
      try for 26-22.
    * ``summary_401628559_trimmed.json.gz`` -- Penn State @ Minnesota, 2024 week 12.
      Minnesota returns PSU's blocked kick try for two with 0:18 left in the half; ESPN
      filed the return with id ...104999903 and sequence 102998955, both past the next
      drive's kickoff.
    * ``summary_401778334_trimmed.json.gz`` -- Wake Forest @ Mississippi State, 2025 week 1.
    * ``summary_401756960_trimmed.json.gz`` -- Kansas State @ Utah, 2025 week 13.
    * ``summary_401525860_trimmed.json.gz`` -- UCF @ Kansas, 2023 week 6. Each carries a
      two-point touchdown whose text names no try result (see the test below).
    * ``summary_272650152_trimmed.json.gz`` -- Clemson @ NC State, 2007 week 4. Clemson
      intercepts NC State's two-point try and returns it for two; ESPN typed the row
      "Extra Point Good".
    * ``summary_243040265_trimmed.json.gz`` -- USC @ Washington State, 2004. USC returns a
      punt for a touchdown and kicks the extra point (0-14 -> 0-21); late on, Washington
      State returns an interception for a touchdown, calls a timeout and tries for two.
    * ``summary_400547980_trimmed.json.gz`` -- Northwestern @ Notre Dame, 2014. Notre Dame
      returns a fumble for a touchdown and Northwestern returns the try for two.
    * ``summary_401756930_trimmed.json.gz`` -- Baylor @ Cincinnati, 2025 week 9. Two Baylor
      touchdowns whose appended two-point tries carry a no-play penalty.
    * ``summary_322430041_trimmed.json.gz`` -- UMass @ UConn, 2012 week 1. A pick-six ESPN
      typed "Pass Interception".
    * ``summary_282430151_trimmed.json.gz`` -- East Carolina @ Virginia Tech, 2008. Virginia
      Tech returns a blocked ECU extra point "for 2 defensive point conversion".
    * ``summary_243392572_trimmed.json.gz`` -- California @ Southern Miss, 2004. Cal returns
      Southern Miss's missed extra point for two (16-17 -> 16-19); the row has no type.
    * ``summary_400548425_trimmed.json.gz`` -- Idaho @ Georgia Southern, 2014 week 7. Idaho scores
      a touchdown and a two-point pass in one row, in the 2014 "(Two pt pass, ...)" wording.
    * ``summary_401831583_trimmed.json.gz`` -- Arizona @ SMU, 2025 bowl. Two Arizona
      touchdowns whose appended two-point tries fail, one of them re-tried after a penalty.
    * ``summary_401628439_trimmed.json.gz`` -- Georgia Tech @ Georgia, 2024 week 14. Eight
      overtimes; from the third on, alternating two-point attempts.
    * ``summary_400548250_trimmed.json.gz`` -- Utah State @ Boise State, 2014 week 14. Utah
      State returns Boise State's blocked extra point for two; ESPN files the return after
      the kickoff that follows.
    * ``summary_302450154_trimmed.json.gz`` -- Presbyterian @ Wake Forest, 2010. Wake Forest
      returns Presbyterian's blocked extra point for two; ESPN folds it into the touchdown
      row and files no try row.
    * ``summary_282432641_trimmed.json.gz`` -- Eastern Washington @ Texas Tech, 2008 week 1.
      A touchdown row that folds its good two, then the two again as its own row.
    * ``summary_293182305_trimmed.json.gz`` -- Nebraska @ Kansas, 2009 week 11. A good two,
      then an empty "2pt Conversion" row at the same clock.
    * ``summary_292542649_trimmed.json.gz`` -- Colorado @ Toledo, 2009 week 2. "Two-point
      conversion attempt, Aaron Opelt pass failed." typed "2pt Conversion" and scored.
    * ``summary_313090025_trimmed.json.gz`` -- Washington State @ California, 2011 week 10.
      Each of the four touchdowns is one old-NCAA row, play and kick, typed "Extra Point Good".
    * ``summary_282710130_trimmed.json.gz`` -- Wisconsin @ Michigan, 2008 week 5. Michigan
      scores, is flagged for ineligible downfield, and misses the two.
    * ``summary_401282146_trimmed.json.gz`` -- Alabama @ Auburn, 2021 week 13. Four
      overtimes; the third and fourth are two-point attempts, all filed under Alabama.
    * ``summary_322802005_trimmed.json.gz`` -- Navy @ Air Force, 2012 week 6. Navy's
      overtime touchdown is a fumble recovered in the end zone, typed "Rush".
    * ``summary_292810142_trimmed.json.gz`` -- Nebraska @ Missouri, 2009 week 6. Missouri
      scores and kicks the extra point with no time left in the half.
    * ``summary_293250145_trimmed.json.gz`` -- LSU @ Ole Miss, 2009. LSU returns a blocked field
      goal for a touchdown; ESPN typed the row "Field Goal Good".
    * ``summary_282570328_trimmed.json.gz`` -- Utah @ Utah State, 2008. Utah recovers its own
      kickoff for a touchdown.
    * ``summary_332852449_trimmed.json.gz`` -- Missouri State @ North Dakota State, 2013. A punt
      return and a pick-six, each one old-NCAA row typed "Extra Point Good".
    * ``summary_282410024_trimmed.json.gz`` -- Oregon State @ Stanford, 2008. A passing touchdown
      and its good two in one row typed "2pt Conversion".
    * ``summary_401525903_trimmed.json.gz`` -- Kansas @ Cincinnati, 2023. An untyped row repeats
      a touchdown's folded failed two after the kickoff.
    * ``summary_401752854_trimmed.json.gz`` -- Oregon @ Penn State, 2025 week 5. Every first-half
      play is echoed by a zero-yardage stub, and every second-half drive opens with a stale copy
      of its own plays at the drive's start clock.
    * ``summary_401761622_trimmed.json.gz`` -- Southern Miss @ Georgia Southern, 2025. Two real
      plays share text and start state in the same quarter, on different drives.
    * ``summary_400547699_trimmed.json.gz`` -- SMU @ Memphis, 2014 week 9. The last snap is at
      0:00, after a rush to the 5 with 0:30 left.
    * ``summary_282640084_trimmed.json.gz`` -- Ball State @ Indiana, 2008 week 4. A pick-six ESPN
      scores on a scoreboard frozen at 28-20.
    * ``summary_272650194_trimmed.json.gz`` -- Northwestern @ Ohio State, 2007 week 4. "Vernon
      Gholston 21 yd fumble return." -- a touchdown with no touchdown in its text.
    * ``summary_401234617_trimmed.json.gz`` -- Georgia Tech @ Boston College, 2020. A fumble return
      closed by "(Aaron Boumerhi KICK)", typed "Fumble Recovery (Opponent)".
    * ``summary_400756970_trimmed.json.gz`` -- Miami @ Duke, 2015. Miami's eight-lateral kickoff
      return for the winning touchdown, typed "Kickoff Return (Offense)", on the game's last play.
    * ``summary_401403886_trimmed.json.gz`` -- Ole Miss @ Georgia Tech, 2022. Eleven punts and
      sacks filed twice: a textless copy at the previous play's clock, then the play.
    * ``summary_401752914_trimmed.json.gz`` -- Michigan @ Maryland, 2025. "(Sean O'Haire Kick)"
      filed alone, untyped, ahead of the touchdown row that carries it.
    """
    with gzip.open(FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _offline_plays(game_id: int, odds_override=None) -> pl.DataFrame:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False, odds_override=odds_override)
    proc.espn_cfb_pbp(summary=_trimmed(game_id))
    proc.run_processing_pipeline()
    return proc.plays_frame


def _feed_plays(summary: dict) -> list[dict]:
    return [play for drive in summary["drives"]["previous"] for play in drive["plays"]]


def test_espn_duplicate_records_with_differing_clocks_collapse():
    """401411109: the duplicate records ESPN logged with a different clock dedupe to one row."""
    plays = _offline_plays(401411109)
    for text, down, distance, yards_to_endzone in (
        ("Jordan Travis pass intercepted Rance Conner return for no gain to the FlaSt 45", 3, 9, 74),
        ("Malik Cunningham pass incomplete to Tyler Hudson", 4, 2, 45),
    ):
        hits = plays.filter(
            (pl.col("text") == text)
            & (pl.col("start.down") == down)
            & (pl.col("start.distance") == distance)
            & (pl.col("start.yardsToEndzone") == yards_to_endzone),
        )
        assert hits.height == 1, (text, hits.height)
    # a punt whose text is unique keeps its single row (the pre-C39 rule deleted rows like it)
    assert (
        plays.filter(
            pl.col("text") == "Alex Mastromanno punt for 52 yds , Braden Smith returns for no gain to the Lvile 37",
        ).height
        == 1
    )
    # the feed's 198 rows less the 4 quarter-end markers the pipeline drops and 10 duplicates
    lost = Counter(p["text"] for p in _feed_plays(_trimmed(401411109))) - Counter(plays["text"].to_list())
    markers = {text: n for text, n in lost.items() if text.startswith("End of")}
    dupes = {text: n for text, n in lost.items() if text not in markers}
    assert sum(markers.values()) == 4
    assert sum(dupes.values()) == 10
    # only the extra copy went: the feed's other rows carrying that text all survive
    # ("Malik Cunningham pass incomplete to Tyler Hudson" is 6 feed rows, 5 of them real)
    feed_counts = Counter(p["text"] for p in _feed_plays(_trimmed(401411109)))
    assert all(plays.filter(pl.col("text") == text).height == feed_counts[text] - n for text, n in dupes.items())
    assert plays.height == 184


def test_repeated_start_state_rows_all_survive():
    """242972641: the 2004 feed repeats the start state on the next row 49 times, none a duplicate."""
    summary = _trimmed(242972641)
    feed = _feed_plays(summary)

    def start_state(play: dict) -> tuple:
        start = play.get("start", {})
        return (
            start.get("team", {}).get("id"),
            start.get("down"),
            start.get("distance"),
            start.get("yardsToEndzone"),
        )

    assert sum(start_state(a) == start_state(b) for a, b in zip(feed, feed[1:])) == 49

    plays = _offline_plays(242972641)
    lost = Counter(p["text"] for p in feed) - Counter(plays["text"].to_list())
    # only the untyped period and game markers the pipeline drops -- no real play
    assert all(text.startswith(("End of the", "Start of the")) for text in lost), lost
    assert plays.height == 214


# persisted core-odds values (cfbfastR-cfb-raw/cfb/betting/json/{id}.json): the 2025 summaries
# carry an empty pickcenter, and this keeps the run off the live odds endpoint
_ODDS_401752854 = {"gameSpread": -4.5, "overUnder": 52.5, "homeFavorite": True, "gameSpreadAvailable": True}
_ODDS_401761622 = {"gameSpread": 2.5, "overUnder": 60.5, "homeFavorite": False, "gameSpreadAvailable": True}


def test_espn_stub_echoes_and_stale_drive_copies_collapse():
    """401752854: each Oregon @ Penn State play survives once, at its own clock.

    ESPN files the game twice over. In the first half every play is followed by an echo with
    the same text but ``start.yardsToEndzone`` 0 and a zeroed end state, so the adjacent-copy
    rule (which compares the start spot) never matched. In the second half each drive opens
    with copies of its own plays stamped with the drive's start clock (Q4 15:00: the 29-yard
    Dakorien Moore catch and the next three runs, filed again at 14:55, 14:23, 14:15, 13:00).
    """
    plays = _offline_plays(401752854, _ODDS_401752854)
    for text, clock in (
        ("Dante Moore pass complete to Dakorien Moore for 29 yds to the PSU 17 for a 1ST down", "14:55"),
        ("Jayden Limar run for 3 yds to the PSU 14", "14:23"),
        ("Dierre Hill Jr. run for a loss of 3 yards to the PSU 17", "14:15"),
        ("Dante Moore run for 9 yds to the PSU 8", "13:00"),
        ("Noah Whittington run for 6 yds to the ORE 31", "14:55"),
    ):
        assert plays.filter(pl.col("text") == text)["clock.displayValue"].to_list() == [clock], text
    # no play is left twice inside its drive
    key = ["drive.id", "period.number", "start.team.id", "start.down", "start.distance", "text"]
    repeated = plays.filter(pl.col("type.text") != "Timeout").filter(pl.len().over(key) > 1)
    assert repeated.height == 0, repeated.select(*key, "clock.displayValue")
    # ESPN files the punts, kickoffs, a run and a missed field goal first as "Pass Completion";
    # the stub echo or the later copy carries the real type, and that type is the one kept
    assert "Pass Completion" not in plays["type.text"].to_list()
    assert plays.filter(pl.col("text").str.contains(" punt for "))["type.text"].to_list() == ["Punt"] * 7
    # the box score: Oregon 29 completions, Penn State 14
    completions = plays.filter(pl.col("type.text").is_in(["Pass Reception", "Passing Touchdown"]))
    assert completions.group_by("pos_team").len().sort("pos_team").rows() == [(213, 14), (2483, 29)]


def test_real_plays_repeating_text_and_start_state_all_survive():
    """Legit repeats stay: identical text and start state, later and at a lower clock.

    401761622: "Jeffery Pittman run for 4 yds to the USM 29" from 1st and 10 at the 25 opens two
    Southern Miss drives in Q3 (6:58 and 1:14). 401752854: Atticus Sappington's "kickoff for 65
    yds for a touchback" from the 35 follows a Q2 touchdown, opens Q3 at 15:00, and follows the
    touchdowns at 3:16 of Q3 and 12:25 of Q4.

    401761622 also files one punt twice (Q1 11:16, to the GASO 42 and to the USM 48): 211 rows, not 212.
    """
    plays = _offline_plays(401761622, _ODDS_401761622)
    pittman = plays.filter(pl.col("text") == "Jeffery Pittman run for 4 yds to the USM 29")
    assert pittman["clock.displayValue"].to_list() == ["6:58", "1:14"]
    assert plays.height == 211

    plays = _offline_plays(401752854, _ODDS_401752854)
    kicks = plays.filter(
        (pl.col("text") == "Atticus Sappington kickoff for 65 yds for a touchback") & (pl.col("type.text") == "Kickoff")
    )
    assert kicks.select("period.number", "clock.displayValue").rows() == [
        (2, "3:42"),
        (3, "15:00"),
        (3, "3:16"),
        (4, "12:25"),
    ]


def test_defensive_two_point_conversion_is_scored_as_a_try():
    """401858228: Mercer returns a blocked GT kick try for two, GT up 30-6 at 8:20 of Q3.

    The kicking team goes from a try's expected value to -2, so EPA is about -2.9, and
    a 24 -> 22 point lead cannot swing win probability. It published EPA -7.70 (the
    model scored the try as first-and-goal from the 3) and WPA -0.996 (wp_after took
    the kickoff row's wp_before -- Mercer's -- without flipping it into GT's frame).
    """
    plays = _offline_plays(401858228).with_row_index("i")
    d2p = plays.filter(pl.col("type.text") == "Defensive 2pt Conversion")
    assert d2p.height == 1
    r = d2p.row(0, named=True)
    assert -4 <= r["EPA"] <= -2, r["EPA"]
    assert abs(r["wpa"]) < 0.05, r["wpa"]

    td, _, kickoff = plays.filter(pl.col("i").is_between(r["i"] - 1, r["i"] + 1)).iter_rows(named=True)
    assert (td["type.text"], kickoff["type.text"]) == ("Rushing Touchdown", "Kickoff")
    # GT (59) scores and tries; Mercer (2382) receives the kickoff GT then makes
    assert [td["pos_team"], r["pos_team"], kickoff["pos_team"]] == [59, 59, 2382]
    # WP hands over across the three rows: the try starts where the TD ended, and ends
    # where the kickoff starts, restated from the receiver's frame into GT's
    assert abs(td["wp_after"] - r["wp_before"]) < 0.01
    assert r["wp_after"] == pytest.approx(1 - kickoff["wp_before"])
    assert r["home_wp_after"] == pytest.approx(kickoff["home_wp_before"])


def test_a_try_row_starts_where_the_touchdown_ended() -> None:
    """401234597: BC scores to trail UNC 22-24 with 0:45 left; UNC returns the two for 26-22.

    Row N's wp_after is row N+1's wp_before within a possession. The try row's wp_before was
    the WP model on its placeholder start (BC's snap from the 3 again), 0.305 against the
    touchdown's 0.167 -- the TD row's end state is the board with the TD counted and UNC
    about to receive. The try row now starts from the touchdown's wp_after.
    """
    plays = _offline_plays(401234597).with_row_index("i")
    i = plays.filter(pl.col("type.text") == "Defensive 2pt Conversion")["i"][0]
    td, d2p = plays.filter(pl.col("i").is_between(i - 1, i)).iter_rows(named=True)
    assert td["start.pos_team.id"] == d2p["start.pos_team.id"] == 103
    assert d2p["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)
    assert -0.2 < d2p["wpa"] < -0.05, d2p["wpa"]


def test_a_late_filed_defensive_two_follows_its_touchdown() -> None:
    """401628559: ESPN filed Minnesota's return of PSU's try for two at the end of the game.

    Its id (...104999903) sorts after the final whistle and its sequence (102998955) after
    the next drive's kickoff and kneel, so the late-insert pass could not place it: the row
    sat last, in period 2, and took the end-of-game WP (wp_before 0.97, wp_after 1.0). A
    late try row now goes right after the last touchdown sequenced before it.
    """
    plays = _offline_plays(401628559).with_row_index("i")
    i = plays.filter(pl.col("type.text") == "Defensive 2pt Conversion")["i"][0]
    td, d2p, *nxt = plays.filter(pl.col("i").is_between(i - 1, i + 1)).iter_rows(named=True)
    assert td["type.text"] == "Rushing Touchdown", td["type.text"]
    assert [r["type.text"] for r in nxt] == ["Timeout"]
    assert td["period"] == d2p["period"] == 2
    assert d2p["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)
    # on its board (PSU 17-16, 0:19 left in the half) the two the defense takes back is a
    # three-point swing at the break: a real loss for the kicking team, not the placeholder's
    assert -0.25 < d2p["wpa"] < -0.03, d2p["wpa"]


def test_a_two_point_touchdown_reads_espns_structured_result() -> None:
    """The try ESPN folds into a touchdown row, when the text names no result.

    ``two_point_conv_result`` comes from ESPN's pointAfterAttempt; the EP_end overlay read
    only the text ("conversion" plus "failed"), so these rows took the 6.92 unknown.

    * 401778334 "... to the MSU00 TOUCHDOWN, clock 14:06, 1ST DOWN": Two Point Rush, 2 -> 8.
    * 401756960 "J. Jackson run for 24 yds, for a TD (Av. Johnson pass Failed)": 0 -> 6, and
      the defense's return on the next row keeps its own -2.
    * 401525860 "Dylan McDuffie 1 Yd Run": Two Point Rush, value 2 -- UCF's two, not Kansas's:
      the score moves by 6 and UCF's "Defensive 2pt Conversion" follows. The offense's
      result is "failure" and the touchdown realizes 6.
    """
    for game_id, row_id, result, ep_end in (
        (401778334, 401778334456, "success", 8),
        (401756960, 401756960729, "failure", 6),
        (401525860, 401525860103929701, "failure", 6),
    ):
        plays = _offline_plays(game_id).with_row_index("i")
        r = plays.filter(pl.col("id") == row_id).row(0, named=True)
        assert (r["two_point_conv_result"], r["EP_end"]) == (result, ep_end), game_id
        if result == "failure":
            d2p = plays.row(r["i"] + 1, named=True)
            assert (d2p["type.text"], d2p["EP_end"]) == ("Defensive 2pt Conversion", -2), game_id


def test_a_try_the_defence_returned_is_typed_a_defensive_two() -> None:
    """272650152: "Evans, D. pass attempt failed (intercepted), returned by Hamlin, M for
    defensive PAT." -- typed "Extra Point Good", so it realized +1 for NC State (EPA +0.08)
    while Clemson's score went 37 -> 39. 2007-13 carry 36 such rows, 35 of them typed
    "Extra Point Missed" (0 instead of -2).
    """
    plays = _offline_plays(272650152).with_row_index("i")
    r = plays.filter(pl.col("text").str.contains("for defensive PAT")).row(0, named=True)
    assert (r["orig_play_type"], r["type.text"]) == ("Extra Point Good", "Defensive 2pt Conversion")
    assert (r["EP_start"], r["EP_end"]) == (pytest.approx(0.92), -2)
    td = plays.row(r["i"] - 1, named=True)
    assert td["pos_team"] == r["pos_team"] and td["type.text"] == "Passing Touchdown"
    assert r["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)


@pytest.mark.parametrize(
    "text",
    [
        "Ryan Griffith extra point BLOCKED returned for 2-point defensive conversion by Leon McFadden.",
        "Paul Young extra point BLOCKED; Damion Owens return of blocked extra point for two-point defensive conversion.",
        "Two-point conversion attempt, Zac Robinson fumble recovered by Frank Alexander and returned for a "
        "defensive two-point conversion.",
        "KEENUM, Case pass attempt failed (intercepted), returned by FERGUSON, Josh for defensive PAT.",
        "Cole Way rush attempt failed  (fumbled), returned  for defensive PAT..",
        "Ben Ryan extra point BLOCKED returned for 2 defensive point conversion by Stephan Virgil.",
        "Blocked PAT returned by Brandon Flowers for a TWO-POINT CONVERSION.",
        "Two-point conversion attempt, Ricky Dobbs pass FAILED.  Pass intercepted by Brian Rolle and returned for "
        "two-points.",
        "Kelvin Hayden (MSU), missed PAT returned.",
    ],
)
def test_defensive_try_return_text_shapes(text: str) -> None:
    """Every 2004-13 shape of a returned try (the corpus has these nine)."""
    from sportsdataverse.cfb.cfb_pbp import _DEFENSIVE_TRY_RETURN

    assert pl.Series([text]).str.contains(_DEFENSIVE_TRY_RETURN).item()


def test_a_blocked_kick_returned_for_2_defensive_point_conversion_is_a_defensive_two() -> None:
    """282430151: "Ben Ryan extra point BLOCKED returned for 2 defensive point conversion by
    Stephan Virgil." (ECU 20 -> VT +2), typed "Extra Point Missed".

    The 2008 wording ("2 defensive point") and two others ("Blocked PAT returned by X for a
    TWO-POINT CONVERSION", "... returned for two-points.") missed the retype: the row realized
    0 for ECU (EPA -0.92) while Virginia Tech's score rose by 2.
    """
    plays = _offline_plays(282430151).with_row_index("i")
    r = plays.filter(pl.col("text").str.contains("defensive point conversion")).row(0, named=True)
    assert (r["orig_play_type"], r["type.text"]) == ("Extra Point Missed", "Defensive 2pt Conversion")
    assert (r["EP_start"], r["EP_end"]) == (pytest.approx(0.92), -2)
    td = plays.row(r["i"] - 1, named=True)
    assert td["pos_team"] == r["pos_team"] and td["type.text"] == "Passing Touchdown"
    assert r["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)


def test_a_2004_missed_pat_returned_is_a_defensive_two() -> None:
    """243392572: "Wendell Hunter (USM), missed PAT returned." (Southern Miss 16-17 -> 16-19).

    2004 files the three returned tries it has with no type. The row became "Unknown" before
    the defensive-return retype ran, which only looked at try types, so the model scored it
    as a scrimmage snap (EP_start 2.01 here) and its placeholder win probability cost Southern
    Miss 0.29, where the two points are worth 0.13.
    """
    plays = _offline_plays(243392572).with_row_index("i")
    r = plays.filter(pl.col("text").str.contains("missed PAT returned")).row(0, named=True)
    assert r["type.text"] == "Defensive 2pt Conversion"
    assert (r["EP_start"], r["EP_end"]) == (pytest.approx(0.92), -2)
    td = plays.row(r["i"] - 1, named=True)
    assert td["pos_team"] == r["pos_team"] and td["type.text"] == "Rushing Touchdown"
    assert r["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)


def test_a_2014_two_pt_clause_scores_the_two() -> None:
    """400548425: "Elijhaa Penny run for 4 yds for a TD, (Two pt pass, Matt Linehan pass  to
    Deon Watson GOOD)" (Idaho trails 10-33 -> 18-33).

    The two-point text test wanted the word "conversion", which 2014's "(Two pt pass|rush,
    ... GOOD)" never uses (37 rows), and in 2014 ESPN rarely sends pointAfterAttempt: the
    touchdown realized the 6.92 unknown instead of 8.
    """
    plays = _offline_plays(400548425)
    r = plays.filter(pl.col("id") == 400548425103968901).row(0, named=True)
    assert r["type.text"] == "Rushing Touchdown"
    assert r["EP_end"] == 8


def test_a_vendor_touchdowns_last_two_point_attempt_decides() -> None:
    """401831583: "... to the SMU00 TOUCHDOWN, clock 02:37, 1ST DOWN #1 N.Fifita pass attempt
    failed #1 N.Fifita pass attempt failed PENALTY SMU Pass Interference ... NO PLAY #24 Q.Craig
    rush attempt failed" (Arizona 0-24 -> 6-24).

    The 2025+ vendor template names no "conversion", and ESPN's pointAfterAttempt on this row
    is "NA", value 0, so the touchdown took the 6.92 unknown. The last attempt is the one that
    stood; the second touchdown's single "pass attempt failed" (pointAfterAttempt "Two Point
    Pass", 0) already realized 6.
    """
    plays = _offline_plays(401831583)
    for row_id in (401831583536, 401831583650):
        r = plays.filter(pl.col("id") == row_id).row(0, named=True)
        assert (r["type.text"], r["EP_end"]) == ("Passing Touchdown", 6), row_id


def test_a_failed_overtime_two_point_attempt_realises_nothing() -> None:
    """401628439: Georgia and Georgia Tech trade two-point attempts from the third overtime.

    ESPN types each attempt "Two Point Pass" / "Two Point Rush", and the EP_end branch for
    those types read only the 2004 wording "is no good": the nine "Two-Point Conversion
    failed" rows realized 2 (EPA +1.08, the value of a made two) instead of 0.
    """
    plays = _offline_plays(401628439)
    tries = plays.filter(pl.col("type.text").is_in(["Two Point Pass", "Two Point Rush"]))
    failed = tries.filter(pl.col("text") == "Two-Point Conversion failed")
    assert failed.height == 9
    assert failed["EP_end"].to_list() == [0] * 9
    assert failed["EPA"].to_list() == pytest.approx([-0.92] * 9)
    # the attempts ESPN scored (no text) are the made ones
    made = tries.filter(pl.col("scoringPlay") == True)  # noqa: E712
    assert made.height and made["EP_end"].to_list() == [2] * made.height


def test_a_try_filed_after_the_next_kickoff_follows_its_touchdown() -> None:
    """400548250: "Jay Ajayi 19 Yd Run (Dan Goodale PAT blocked)" at 2:05 of the first
    quarter, then the kickoff (2:04), then "Jalen Davis Defensive PAT Conversion" (2:05).

    The return's id and sequence both sort after the kickoff, and no clock steps back, so
    the late-insert pass left it there: the kickoff took the touchdown's end state and the
    return scored its own placeholder (wp_before 0.946 against the touchdown's 0.928).
    """
    plays = _offline_plays(400548250).with_row_index("i")
    i = plays.filter(pl.col("type.text") == "Defensive 2pt Conversion")["i"][0]
    td, d2p, kickoff = plays.filter(pl.col("i").is_between(i - 1, i + 1)).iter_rows(named=True)
    assert (td["type.text"], kickoff["type.text"]) == ("Rushing Touchdown", "Kickoff")
    assert td["pos_team"] == d2p["pos_team"] != kickoff["pos_team"]
    assert d2p["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)
    assert d2p["wp_after"] == pytest.approx(1 - kickoff["wp_before"], abs=1e-6)


def test_a_defensive_two_folded_into_the_touchdown_row_nets_on_it() -> None:
    """302450154: "Brandon Miley pass complete to Anderico Bailey for 18 yards for a TOUCHDOWN.
    Cam Miller extra point blocked returned by Kenny Okoro for two point conversion." (35-7 ->
    35-13, and Wake Forest's 35 -> 37 lands two rows later).

    No try row follows, so no row carried the defense's -2, and the word "conversion" booked
    the touchdown a made two (EP_end 8). The touchdown row now realizes 6 - 2 and carries the
    defensive_two_point_* flags, as the NFL processor does for the same shape.
    """
    plays = _offline_plays(302450154)
    td = plays.filter(pl.col("text").str.contains("returned by Kenny Okoro")).row(0, named=True)
    assert td["type.text"] == "Passing Touchdown"
    assert td["EP_end"] == 4
    assert td["defensive_two_point_attempt"] and td["defensive_two_point_conv"]
    assert plays["defensive_two_point_conv"].sum() == 1
    # a standalone defensive two carries the flags itself, and its touchdown does not
    plays = _offline_plays(401858228)
    flagged = plays.filter(pl.col("defensive_two_point_conv"))
    assert flagged["type.text"].to_list() == ["Defensive 2pt Conversion"]
    assert flagged["defensive_two_point_attempt"].to_list() == [True]


def test_a_try_row_repeating_a_realised_try_realises_nothing() -> None:
    """2007-13 rows that count one try twice.

    * 282432641: "Graham Harrell pass complete to Michael Crabtree for 4 yards for a
      TOUCHDOWN. Graham Harrell pass to Detron Lewis two-point conversion GOOD." (EP_end 8),
      then "Graham Harrell pass to Detron Lewis two-point conversion GOOD." as its own row,
      which added +1.08 on top.
    * 293182305: a good two, then an empty "2pt Conversion" row (typed Missed, -0.92): a
      textless copy of the two, dropped.
    * 292542649: "Two-point conversion attempt, Aaron Opelt pass failed." ESPN flags as a
      scoring play (the score stays 6-0); the text wins, so it is a missed two, not a made one.
    """
    plays = _offline_plays(282432641).with_row_index("i")
    r = plays.filter(pl.col("text") == "Graham Harrell pass to Detron Lewis two-point conversion GOOD.").row(
        0, named=True
    )
    td = plays.row(r["i"] - 1, named=True)
    assert (td["type.text"], td["EP_end"]) == ("Passing Touchdown", 8)
    assert r["type.text"] == "Two-Point Conversion Good" and r["EPA"] == pytest.approx(0)

    plays = _offline_plays(293182305)
    tries = plays.filter(pl.col("orig_play_type") == "2pt Conversion")
    assert tries["text"].fill_null("").str.strip_chars().to_list() == [
        "Two-point conversion attempt, Zac Lee pass to Niles Paul GOOD.",
    ]
    assert tries["EPA"].to_list() == pytest.approx([1.08])

    plays = _offline_plays(292542649)
    r = plays.filter(pl.col("text").str.contains("Aaron Opelt pass failed")).row(0, named=True)
    assert (r["type.text"], r["EP_end"]) == ("Two-Point Conversion Missed", 0)


def test_a_touchdown_filed_as_its_own_kick_is_a_touchdown_and_its_kick() -> None:
    """313090025: "Maynard, Zach left side pass complete to Miller, Anthony for 19 yards to the
    WSU0, 1ST DOWN CAL, TOUCHDOWN, clock 10:57, ... kick attempt good." typed "Extra Point
    Good", as is each of the game's four touchdowns (2007-13: 247 such pass/rush rows).

    The try pin scored each as a kick: EP_start 0.92, EP_end 1, EPA +0.08 for a touchdown
    drive's last play. It is now the pass or rush touchdown the text describes, from the spot
    its gain names, and realizes the touchdown and its kick (7, or 6 on "kick attempt failed
    (blocked)"). Its down and distance are the snap's, not the try's (-1, -1, which the EP model
    cannot score): the end state of the play before, which ended at the snap's spot.
    """
    plays = _offline_plays(313090025)
    tds = plays.filter((pl.col("orig_play_type") == "Extra Point Good") & pl.col("text").str.contains("TOUCHDOWN"))
    assert tds.height == 4
    assert set(tds["type.text"]) == {"Passing Touchdown", "Rushing Touchdown"}
    r = tds.filter(pl.col("text").str.starts_with("Maynard, Zach left side pass complete")).row(0, named=True)
    assert (r["type.text"], r["start.yardsToEndzone"], r["xp_made"], r["EP_end"]) == ("Passing Touchdown", 19, True, 7)
    assert 2 < r["EPA"] < 5
    downs = {
        t: (d, n) for t, d, n in tds.select(pl.col("text").str.slice(0, 12), "start.down", "start.distance").iter_rows()
    }
    # 2nd & 6 at the 19; 2nd & Goal at the 1 and the 5 (ESPN's "& Goal" is distance 0); 4th & 1 at the 43
    assert downs == {"Maynard, Zac": (2, 6), "Sofele, Isi ": (2, 1), "Kapp, Will r": (4, 1), "Galvin, Rick": (2, 5)}
    blocked = tds.filter(pl.col("text").str.contains("kick attempt failed")).row(0, named=True)
    assert (blocked["xp_attempt"], blocked["xp_made"], blocked["EP_end"]) == (True, False, 6)
    # no scrimmage touchdown is left pinned as a try
    assert (tds["EP_start"] != 0.92).all()


@pytest.mark.parametrize(
    ("text", "made"),
    [
        ("Jahvid Best rush for 1 yard for a TOUCHDOWN. Jordan Kay extra point GOOD.", True),
        ("Tony Zenon rush for 35 yards for a TOUCHDOWN.  David Scully extra point GOOD.", True),
        ("Nate Allen 3 yd run for a TOUCHDOWN. Delbert Alvarado extra point MISSED.", False),
        (
            "JONES, Aaron rush right for 8 yards to the NM0, TOUCHDOWN, clock 01:19, MATTOX, Jay kick attempt GOOD.",
            True,
        ),
    ],
)
def test_the_old_ncaa_kick_wordings_on_a_touchdown_row(text: str, made: bool) -> None:
    frame = pl.DataFrame(
        {
            "text": [text],
            "season": [2012],
            "td_play": [True],
            "type.text": ["Rushing Touchdown"],
            "orig_play_type": ["Extra Point Good"],
        }
    )
    out = CFBPlayProcess(gameId=1)._CFBPlayProcess__add_xp_suffix_cols(frame).row(0, named=True)
    assert (out["xp_attempt"], out["xp_made"]) == (True, made)
    # a touchdown ESPN typed as the play itself: read, unless its separate kick row follows
    td = frame.with_columns(pl.lit("Rush").alias("orig_play_type"))
    kick = td.with_columns(pl.lit("Extra Point Good").alias("type.text"), td_play=pl.lit(False))
    for rows, attempt in ((td, True), (pl.concat([td, kick]), False)):
        out = CFBPlayProcess(gameId=1)._CFBPlayProcess__add_xp_suffix_cols(rows)
        assert out["xp_attempt"].to_list()[0] is attempt


def test_a_penalty_between_a_touchdown_and_its_try_is_dead_ball() -> None:
    """282710130: "Allan Evridge pass complete to David Gilreath for 22 yards for a TOUCHDOWN.",
    "Wisconsin penalty 5 yard ineligible downfield on pass accepted.", "Two-point conversion
    attempt, Allan Evridge pass FAILED."

    Only a timeout was handed the touchdown's end state, so the penalty carried the model's
    placeholder for ESPN's try start (wp_before 0.799 after a touchdown ending at 0.081; EP
    about 5.4) and the try inherited from the penalty. The penalty is dead-ball like a
    timeout: it starts and ends at the touchdown's wp_after and the try's 0.92.
    """
    plays = _offline_plays(282710130).with_row_index("i")
    i = plays.filter(pl.col("text").str.starts_with("Wisconsin penalty 5 yard ineligible downfield"))["i"][0]
    td, pen, tr = plays.filter(pl.col("i").is_between(i - 1, i + 1)).iter_rows(named=True)
    assert (td["type.text"], pen["type.text"], tr["type.text"]) == (
        "Passing Touchdown",
        "Penalty",
        "Two-Point Conversion Missed",
    )
    assert pen["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)
    assert pen["wp_after"] == pytest.approx(pen["wp_before"], abs=1e-6)
    assert tr["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)
    assert (pen["EP_start"], pen["EP_end"], pen["EPA"]) == (pytest.approx(0.92), pytest.approx(0.92), 0)


def test_tied_overtime_hands_off_to_an_independently_valued_shootout() -> None:
    """401282146: after both teams' field goals in the second overtime, "Bryce Young Pass to
    John Metchie III for Two-Point Conversion" opens the third.

    Shootout attempts are typed as tries, so each took the end state of the row before it as
    if that were its touchdown -- here Alabama's field goal before it (0.532), and the one
    two-point pass swung win probability by 0.447. ESPN leaves most attempts' team
    empty and the fill copies the previous one's, so consecutive attempts of different teams
    handed over to each other (17 of 31 pairs, 2019-26). An attempt in overtime with no
    touchdown before it starts from its own state.

    This test used to pin ``wp_before > 0.9`` and ``|wpa| < 0.05``. Both came from the
    regulation booster, which never saw an overtime game and read a tied overtime state as
    a walk-off (2022-25 overtime snaps: 0.94 predicted, 0.50 won). Under the shootout rule
    the attempt is a coin flip weighted by the pregame line, and a make is worth a lot: the
    other team must now convert its own attempt (46%) or lose. Scored as a possession that
    hands the other team a drive from the 25, the same make read as -0.40.
    """
    plays = _offline_plays(401282146).sort("game_play_number")
    first = plays.filter(pl.col("type.text") == "Two Point Pass").row(0, named=True)
    assert first["period"] == 7 and first["pos_score_diff_start"] == 0
    assert first["end.pos_score_diff"] == 2  # good
    from sportsdataverse.cfb import cfb_wp_overtime as ot

    prev = plays.filter(pl.col("game_play_number") < first["game_play_number"]).row(-1, named=True)
    assert (prev["period"], prev["type.text"], prev["end.homeScore"], prev["end.awayScore"]) == (
        6,
        "Field Goal Good",
        20,
        20,
    )
    assert (prev["start.pos_team.id"], first["start.pos_team.id"], first["start.pos_team_spread"]) == (333, 333, 21)
    # Alabama wins this round outright on make/miss. Two makes or two misses
    # carry the tied game into another round. Neither depends on the field goal.
    p = ot._params()["p_2pt"]
    tie = ot.tie_value([first["start.pos_team_spread"]])[0]
    assert first["wp_before"] == pytest.approx(p * (1 - p) + (p**2 + (1 - p) ** 2) * tie)
    assert first["wp_before_naive"] == pytest.approx(0.5)
    for suffix, tied in (("", tie), ("_naive", 0.5)):
        assert first["wp_after" + suffix] == pytest.approx((1 - p) + p * tied)
        assert prev["wp_after" + suffix] == pytest.approx(first["wp_before" + suffix])
        assert prev["home_wp_after" + suffix] == pytest.approx(first["home_wp_before" + suffix])
    assert 0.4 < first["wp_before"] < 0.75  # a coin flip; Alabama was favored by 21
    assert 0.15 < first["wpa"] < 0.4
    assert first["wp_after"] < 0.95  # Auburn still has its attempt
    assert first["two_pt_recommendation"] is None  # no kick to weigh it against (was "kick_xp")


def test_the_board_before_a_standalone_try_carries_the_overtime_correction() -> None:
    """293182305 (2009): Kansas ties Nebraska 16-16 with 7:34 left; the extra point is its own
    row and a kickoff follows. The touchdown's wp_after is the board before the try, built
    from the kickoff view (``_board_at``) and put through the WP overtime correction like
    every other regulation prediction. Pinned as observed on the committed card (re-pinned on the
    2026-12-01 WP retrain): without the correction it reads 0.6312 (naive 0.6765).
    """
    plays = _offline_plays(293182305).sort("game_play_number")
    td = plays.filter(pl.col("game_play_number") == 142).row(0, named=True)
    xp = plays.filter(pl.col("game_play_number") == 143).row(0, named=True)
    assert "Dezmon Briscoe for 21 yards for a TOUCHDOWN" in td["text"] and xp["type.text"] == "Extra Point Good"
    assert td["period"] == 4 and td["pos_score_diff_start"] == -6
    assert td["wp_after"] == pytest.approx(0.6266, abs=0.001)
    assert td["wp_after_naive"] == pytest.approx(0.6669, abs=0.001)
    assert xp["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)


def test_an_overtime_try_after_a_touchdown_typed_as_the_play_hands_over() -> None:
    """322802005: "Keenan Reynolds rush for no gain, fumbled, recovered by Navy Jake Zuzek in
    the end zone for a TOUCHDOWN" (typed "Rush") in overtime, then "Nick Sloan extra point
    GOOD." The shootout gate read only the touchdown types and cut this try's handover.
    """
    plays = _offline_plays(322802005).with_row_index("i")
    r = plays.filter((pl.col("text") == "Nick Sloan extra point GOOD.") & (pl.col("period") == 5)).row(0, named=True)
    td = plays.row(r["i"] - 1, named=True)
    assert td["td_play"] and td["pos_team"] == r["pos_team"]
    assert r["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)


def test_a_try_at_the_end_of_a_half_realises_its_own_result() -> None:
    """292810142: "Blaine Gabbert rush for 1 yard for a TOUCHDOWN." and "Grant Ressel extra
    point GOOD." at 0:00 of the second quarter.

    The end-of-half branch books a non-scoring play ending a half -EP_start, and ESPN did not
    flag the kick as scoring: a made extra point realized -0.92. A try row's EPA is its own
    result, EP_end - EP_start.
    """
    plays = _offline_plays(292810142)
    r = plays.filter(pl.col("text") == "Grant Ressel extra point GOOD.").row(0, named=True)
    assert r["clock.displayValue"] == "0:00"
    assert (r["EP_start"], r["EP_end"]) == (pytest.approx(0.92), 1)
    assert r["EPA"] == pytest.approx(0.08)


def _rows_after_flipped_touchdowns(plays: pl.DataFrame) -> list[tuple[dict, list[dict]]]:
    """Each scoring play whose end team ESPN flipped to the scorer, with the rows up to its try."""
    out = []
    for td in plays.filter(
        (pl.col("scoringPlay") == True) & (pl.col("start.pos_team.id") != pl.col("end.pos_team.id"))
    ).iter_rows(named=True):
        nxt = []
        for r in plays.slice(td["i"] + 1, 3).iter_rows(named=True):
            nxt.append(r)
            if r["type.text"] != "Timeout":
                break
        out.append((td, nxt))
    return out


def test_a_try_after_a_return_touchdown_starts_where_the_touchdown_ended() -> None:
    """243040265 / 400547980: a try after a punt return or a fumble return touchdown.

    ESPN flips the touchdown's end team to the scorer, so #577's handover (touchdown kept
    its frame) skipped these: the try kept the WP model's value for its placeholder start,
    the touchdown borrowed its wp_after from it, and USC's made extra point after its punt
    return cost USC 0.036. The try now starts from the touchdown's end state scored for the
    scorer, and the touchdown's wp_after is that value restated for the punting team.
    """
    for game_id, td_type, try_type in (
        (243040265, "Punt Return Touchdown", "Extra Point Good"),
        (400547980, "Fumble Return Touchdown", "Defensive 2pt Conversion"),
    ):
        plays = _offline_plays(game_id).with_row_index("i")
        (td, (tr,)), *_ = _rows_after_flipped_touchdowns(plays)
        assert (td["type.text"], tr["type.text"]) == (td_type, try_type), game_id
        assert tr["start.pos_team.id"] == td["end.pos_team.id"] != td["start.pos_team.id"]
        assert tr["wp_before"] == pytest.approx(1 - td["wp_after"], abs=1e-6), game_id
        assert tr["home_wp_before"] == pytest.approx(td["home_wp_after"], abs=1e-6), game_id
        assert tr["wp_before_naive"] == pytest.approx(1 - td["wp_after_naive"], abs=1e-6), game_id
        if try_type == "Extra Point Good":
            # one point on top of the 0.92 the try was worth: a small gain, not a loss. Old check a strict
            # 0 < wpa; new measured -0.00041 on 243040265: the try is scored from the scorer's frame and the
            # kickoff after it from the receiver's, and the retrained booster is not exactly antisymmetric
            # between the two. 2026-12-01: re-baselined on the owner's approval for the full CFB retrain;
            # follow-up investigation pending. Tolerance = the measured value rounded to the safe side at 1e-4;
            # a real loss (USC's old -0.036) still fails.
            assert -0.0005 < tr["wpa"] < 0.02, tr["wpa"]


def test_a_return_touchdown_hands_over_the_scorers_board() -> None:
    """243040265: USC's punt return touchdown, 0-14 -> 0-20 with 26:31 left.

    What the try inherits is the touchdown's end view in the scorer's frame: USC's lead
    and, before 2014, the try it is about to attempt, as an offensive touchdown's
    end.ExpScoreDiff carries. The plain end view states the lead for the punting team, and
    the pre-2014 defensive-touchdown branch subtracts the try from the scorer's lead.
    """

    plays = _offline_plays(243040265).with_row_index("i")
    (td, (tr,)), *_ = _rows_after_flipped_touchdowns(plays)
    lead = -td["end.pos_score_diff"]
    assert lead == 20
    # the scorer's board: the kickoff to come over the try's outcomes, the touchdown's own
    # wp_after restated from the team that gave up the score to the scorer
    assert tr["wp_before"] == pytest.approx(1 - td["wp_after"], abs=1e-6)
    assert tr["wp_before"] > 0.8
    assert -0.01 < tr["wpa"] < 0.06, tr["wpa"]


def test_a_timeout_between_a_return_touchdown_and_its_try_keeps_the_board() -> None:
    """243040265: Washington State's interception return, a timeout, then its two-point try.

    The timeout scored ESPN's placeholder (0.0074) and the try another (0.0062). Both now
    carry the touchdown's end state for Washington State, and the timeout does not move it.
    """
    plays = _offline_plays(243040265).with_row_index("i")
    _, (td, (timeout, tr)) = _rows_after_flipped_touchdowns(plays)
    assert (timeout["type.text"], tr["type.text"]) == ("Timeout", "Two Point Pass")
    assert timeout["start.pos_team.id"] == tr["start.pos_team.id"] == td["end.pos_team.id"]
    assert timeout["wp_before"] == pytest.approx(1 - td["wp_after"], abs=1e-6)
    assert timeout["wp_after"] == pytest.approx(timeout["wp_before"], abs=1e-6)
    assert tr["wp_before"] == pytest.approx(timeout["wp_after"], abs=1e-6)


def test_a_no_play_on_the_try_does_not_wipe_out_the_touchdown() -> None:
    """401756930: "... rush left for 1 yard gain to the CIN00 TOUCHDOWN, clock 13:34 #13
    S.Robertson pass attempt failed ... PENALTY CIN Face Mask (#2 D.Corleone). NO PLAY #23
    M.Turner rush attempt Successful" (Baylor 12-27 -> 20-27).

    The 2025+ vendor template appends the try, penalties and all, to the touchdown row, and
    ESPN's no-play marker there is the try's. It negated the touchdown: the row stayed
    "Rush" and realized EP_end -0.29 (EPA -6.13), and the "Passing Touchdown" row of the same
    shape did not count as a passing touchdown.
    """
    plays = _offline_plays(401756930)
    rush = plays.filter(pl.col("id") == 401756930616).row(0, named=True)
    assert (rush["orig_play_type"], rush["type.text"]) == ("Rush", "Rushing Touchdown")
    assert rush["td_play"] and rush["rush_td"]
    assert (rush["two_point_conv_result"], rush["EP_end"]) == ("success", 8)
    catch = plays.filter(pl.col("id") == 401756930467).row(0, named=True)
    assert catch["type.text"] == "Passing Touchdown" and catch["pass_td"]


@pytest.mark.parametrize(
    ("text", "scoring", "negated"),
    [
        # the try's no-play marker, on a touchdown ESPN scored
        (
            "No Huddle-Shotgun #13 S.Robertson rush left for 1 yard gain to the CIN00 TOUCHDOWN, clock 13:34 "
            "#13 S.Robertson pass attempt failed PENALTY CIN Pass Interference (#8 O.Arnold) 1 yard from CIN03 "
            "to CIN02. NO PLAY #23 M.Turner rush attempt Successful",
            True,
            False,
        ),
        # the same text on a row ESPN did not score is read whole
        (
            "No Huddle-Shotgun #13 S.Robertson rush left for 1 yard gain to the CIN00 TOUCHDOWN, clock 13:34 "
            "PENALTY CIN Holding 10 yards from CIN10 to CIN20. NO PLAY",
            False,
            True,
        ),
        # a touchdown that did not stand
        (
            "No Huddle-Shotgun #18 C.Coppock rush left for 27 yards gain to the FIU00 TOUCHDOWN nullified by "
            "penalty, clock 06:01 PENALTY KSU Holding (#17 G.Bullock Jr.) 10 yards from FIU27 to FIU37. NO PLAY",
            False,
            True,
        ),
        ("Jordan Travis pass complete to Ontaria Wilson for 20 yds for a TD (NO PLAY)", True, True),
    ],
)
def test_touchdown_negated_reads_the_try_tail_as_the_trys(text: str, scoring: bool, negated: bool) -> None:
    from sportsdataverse.cfb.cfb_pbp import _touchdown_negated

    frame = pl.DataFrame({"text": [text], "scoringPlay": [scoring]})
    assert frame.select(_touchdown_negated()).item() is negated


def test_an_interception_returned_for_a_touchdown_is_typed_one() -> None:
    """322430041: "Mike Wegzyn pass intercepted by Dwayne Gratz at the UMass 37, returned for 37
    yards for a TOUCHDOWN." (UConn 13-0 -> 19-0), typed "Pass Interception".

    Only "pass intercepted for a TD" was retyped, so the row stayed "Interception Return" and
    realized UMass's own EP at the end of a turnover (EPA +0.46).
    """
    plays = _offline_plays(322430041)
    r = plays.filter(pl.col("id") == 322430041105).row(0, named=True)
    assert (r["orig_play_type"], r["type.text"]) == ("Pass Interception", "Interception Return Touchdown")
    assert r["int_td"]
    assert r["EP_end"] == pytest.approx(-6.92)
    assert r["EPA"] < -6


# --- a try ends on the board the kickoff starts from ----------------------------------------


_STANDALONE_TRIES = (
    "Extra Point Good",
    "Extra Point Missed",
    "Two-Point Conversion Good",
    "Two-Point Conversion Missed",
)


def _try_kickoff_pairs(plays: pl.DataFrame) -> list[tuple[dict, dict]]:
    """Each regulation standalone try row with the kickoff that follows it (stoppages and a
    walked-off penalty skipped), as (try, kickoff) rows."""
    rows = plays.sort("game_play_number").to_dicts()
    out = []
    for i, r in enumerate(rows):
        if r["type.text"] not in _STANDALONE_TRIES or (r["period.number"] or 0) > 4:
            continue
        j = i + 1
        while j < len(rows) and rows[j]["type.text"] in ("Timeout", "End Period", "Penalty"):
            j += 1
        if j < len(rows) and "kickoff" in str(rows[j]["type.text"]).lower():
            out.append((r, rows[j]))
    return out


def _restated(row: dict, other: dict) -> float:
    """``other``'s wp_before in ``row``'s team frame."""
    same = other["start.pos_team.id"] == row["start.pos_team.id"]
    return other["wp_before"] if same else 1 - other["wp_before"]


@pytest.mark.parametrize("game_id", [282432641, 292542649, 243040265])
def test_a_try_ends_on_the_board_the_kickoff_starts_from(game_id: int) -> None:
    """2004-13 standalone tries: row N's wp_after is row N+1's wp_before in the same frame.

    The try's own end state was ESPN's placeholder (down -1, 70 yards out), which the model
    scored as a live snap; the kickoff that follows starts from the touchback view of the
    board with the try counted. The try's wp_after is now that value, restated for the
    kicking team, and its WPA is its result: a made kick a little above the board, a miss
    below it.
    """
    plays = _offline_plays(game_id)
    pairs = _try_kickoff_pairs(plays)
    assert len(pairs) >= 3, len(pairs)
    made = []
    for t, k in pairs:
        assert t["wp_after"] == pytest.approx(_restated(t, k), abs=1e-6), (t["id"], t["wp_after"], k["wp_before"])
        if t["type.text"] == "Extra Point Good":
            made.append(t["wpa"])
        elif t["type.text"] == "Extra Point Missed":
            assert t["wpa"] < 0.005, (t["id"], t["wpa"])
    # a made kick is a small gain on the board. Some 2004-13 kickoff rows carry the score
    # of the play after them (282710130: 20-19 on a kickoff taken at 14-19), and that error
    # is the kickoff's, inherited here rather than hidden; the tolerance is for it.
    assert made and min(made) > -0.05, made
    assert sorted(made)[len(made) // 2] >= 0, made


def test_a_touchdown_before_a_standalone_try_ends_on_the_boards_expectation() -> None:
    """292542649 (2009): the touchdown's end state before a standalone try is the kickoff to
    come, weighted over the try's outcomes, so the try starts on its board and a made kick
    gains only the 8% it was not already expected to.

    ESPN ends a 2004-13 touchdown at down -1 on the scorer's own 1, which the model read as
    the scorer pinned at its goal line: every try started below its board (made-XP WPA
    median +0.016). Now touchdown -> try -> kickoff read one board.
    """
    plays = _offline_plays(292542649).sort("game_play_number")
    rows = plays.to_dicts()
    made = [
        (rows[i - 1], r)
        for i, r in enumerate(rows)
        if r["type.text"] == "Extra Point Good"
        and i > 0
        and "touchdown" in str(rows[i - 1]["type.text"]).lower()
        and rows[i - 1]["start.pos_team.id"] == r["start.pos_team.id"]
    ]
    assert len(made) >= 3, len(made)
    for td, xp in made:
        assert xp["wp_before"] == pytest.approx(td["wp_after"], abs=1e-6)
        # the kick realizes the 8% the board did not already count (a kickoff row whose
        # score lags a play can pull it a little under, see the caveat above)
        assert -0.05 < xp["wpa"] < 0.06, (xp["id"], xp["wpa"])


def test_a_penalty_walked_off_before_the_kickoff_sits_on_the_kickoff_board() -> None:
    """282432641: a try, a dead-ball penalty on the kickoff spot, the kickoff. The penalty row
    reads the kickoff's board on both sides, so it moves nothing and the try still hands to
    the kickoff through it.
    """
    rows = _offline_plays(282432641).to_dicts()
    found = 0
    for k, r in enumerate(rows[1:-1], start=1):
        if r["type.text"] != "Penalty" or not str(rows[k - 1]["type.text"]).startswith("Extra Point"):
            continue
        ko = rows[k + 1]
        if "kickoff" not in str(ko["type.text"]).lower():
            continue
        found += 1
        board = ko["wp_before"] if ko["start.pos_team.id"] == r["start.pos_team.id"] else 1 - ko["wp_before"]
        assert r["wp_before"] == pytest.approx(board, abs=1e-6)
        assert r["wpa"] == pytest.approx(0.0, abs=1e-6)
        assert rows[k - 1]["wp_after"] == pytest.approx(board, abs=1e-6)
    assert found == 2


def test_a_field_goal_returned_for_a_touchdown_is_the_defences() -> None:
    """293250145: "Joshua Shene 45 yard field goal BLOCKED, returned by Patrick Peterson for 52
    yards, to the Miss 0 for a TOUCHDOWN. Josh Jasper extra point GOOD." (Ole Miss 3-0 -> 3-7),
    typed "Field Goal Good".

    As the kick it realized Ole Miss's made field goal (EP_end 3, EPA +1.48). It is LSU's blocked
    field-goal touchdown, with the extra point the row folds in.
    """
    plays = _offline_plays(293250145)
    r = plays.filter(pl.col("id") == 293250145029).row(0, named=True)
    assert (r["orig_play_type"], r["type.text"]) == ("Field Goal Good", "Blocked Field Goal Touchdown")
    assert (r["xp_attempt"], r["xp_made"]) == (True, True)
    assert r["EP_end"] == pytest.approx(-7)
    assert r["EPA"] < -8


def test_a_kickoff_the_kicking_team_recovers_for_a_touchdown_is_its_score() -> None:
    """282570328: "Ben Vroman kickoff for 69 yards returned by Curtis Marsh, fumbled, recovered by
    Utah Elijah Wesson at the UthSt 20, Elijah Wesson for 20 yards, to the UthSt 0 for a
    TOUCHDOWN." Utah kicks off and scores (Utah State, the receiver, is the row's team).

    Typed "Kickoff Return Touchdown", the row realized the receiver's touchdown (EP_end +6.92).
    "Kickoff Team Fumble Recovery Touchdown" is the defense's score in the receiver's frame, as in
    cfbfastR.
    """
    plays = _offline_plays(282570328)
    r = plays.filter(pl.col("id") == 282570328051).row(0, named=True)
    assert r["type.text"] == "Kickoff Team Fumble Recovery Touchdown"
    assert (r["start.pos_team.id"], r["end.pos_team.id"]) == (328, 254)
    assert r["EP_end"] == pytest.approx(-6.92)
    assert r["EPA"] < -7


def test_an_own_fumble_recovered_for_a_touchdown_is_a_touchdown() -> None:
    """322802005: "Keenan Reynolds rush for no gain, fumbled, recovered by Navy Jake Zuzek in the
    endzone for a TOUCHDOWN" (overtime, Navy 21-21 -> 27-21), typed "Rush".

    The rush-touchdown rule leaves out every fumble, so the row stayed a rush and realized the
    model's end state (EP_end 6.39) instead of the touchdown.
    """
    plays = _offline_plays(322802005)
    r = plays.filter(pl.col("id") == 322802005186).row(0, named=True)
    assert (r["orig_play_type"], r["type.text"]) == ("Rush", "Fumble Recovery (Own) Touchdown")
    # the flag read off the feed's type is recomputed after the retype
    assert r["touchdown"] is True
    assert r["EP_end"] == pytest.approx(6.92)


def test_a_return_touchdown_filed_as_its_kick_is_the_returns_touchdown() -> None:
    """332852449: a punt return ("Chris Sullens punt 53 yards to the NDSU15, Ryan Smith return 85
    yards to the MOST0, TOUCHDOWN, clock 08:32, ... kick attempt GOOD.") and a pick-six ("Brock
    Jensen pass intercepted by Caleb Schaffitzel at the NDSU19, Caleb Schaffitzel return 19 yards
    to the NDSU0, TOUCHDOWN, clock 13:23, Marcelo Bonani kick attempt GOOD."), each one old-NCAA
    row typed "Extra Point Good" whose start team gave up the score.

    The try pin scored each as a kick (EPA +0.08). They are the returns' touchdowns with their kicks.
    """
    plays = _offline_plays(332852449)
    got = {
        r["id"]: (r["type.text"], r["xp_made"], r["EP_end"])
        for r in plays.filter(pl.col("id").is_in([332852449015, 332852449106])).iter_rows(named=True)
    }
    assert got == {
        332852449015: ("Punt Return Touchdown", True, -7.0),
        332852449106: ("Interception Return Touchdown", True, -7.0),
    }


def test_a_touchdown_filed_as_its_two_point_try_is_a_touchdown() -> None:
    """282410024: "Lyle Moevao pass complete to Sammie Stroughter for 15 yards for a TOUCHDOWN.
    Two-point conversion attempt, Lyle Moevao pass to Shane Morales GOOD." typed "2pt Conversion"
    (Oregon State 28-28 -> 36-28): pinned as a made two (EPA +1.08).
    """
    plays = _offline_plays(282410024)
    r = plays.filter(pl.col("id") == 282410024263).row(0, named=True)
    assert (r["type.text"], r["start.yardsToEndzone"], r["EP_end"]) == ("Passing Touchdown", 15, 8)


def test_an_untyped_repeat_of_a_folded_two_point_try_realises_nothing() -> None:
    """401525903 (2023): "Dee Wiggins 7 Yd pass from Ryan Montgomery (Two-Point Run Conversion
    Failed)", then the kickoff, then an untyped "fumbled, recovered by KU JONES, Emory two-point
    conversion rushing attempt failed; conversion is no good ..." at the same clock.

    The model scored the untyped row as a scrimmage snap after the kickoff. It is the try the
    touchdown already realized: typed as such, it sits behind its touchdown and realizes nothing.
    """
    plays = _offline_plays(401525903).with_row_index("i")
    r = plays.filter(pl.col("id") == 401525903104867604).row(0, named=True)
    td = plays.row(r["i"] - 1, named=True)
    assert (r["type.text"], td["id"]) == ("Two-Point Conversion Missed", 401525903104867601)
    assert r["EP_start"] == pytest.approx(0.92)
    assert r["EP_end"] == pytest.approx(0.92)
    assert r["EPA"] == 0


def test_a_touchdown_started_by_the_wrong_team_is_the_scorers() -> None:
    """322590228 (2012): "Tajh Boyd pass complete to Martavis Bryant for 46 yards for a
    TOUCHDOWN." ESPN started the row as Florida State's and ended it as Clemson's, the scorer
    its scoringPlays[] names. Started by the other side, the touchdown's seven and the
    drive's EPA landed on Florida State. The snap is the scorer's.
    """
    plays = _offline_plays(322590228)
    r = plays.filter(pl.col("id") == 322590228198).row(0, named=True)
    assert r["start.pos_team.id"] == r["end.pos_team.id"] == 228
    assert r["type.text"] == "Passing Touchdown"
    assert r["EP_end"] >= 6.9
    assert r["EPA"] > 0


def test_a_2004_touchdown_started_by_the_wrong_team_is_the_scorers() -> None:
    """243110264 (2004): "Shelton Sampson (UW) rushed left side for a 5 yard touchdown." started
    as Notre Dame's (264) and ended as Washington's (12)."""
    plays = _offline_plays(243110264)
    r = plays.filter(pl.col("id") == 2431102640807).row(0, named=True)
    assert r["start.pos_team.id"] == r["end.pos_team.id"] == 12
    assert r["type.text"] == "Rushing Touchdown"
    assert r["EPA"] > 0


def test_a_game_whose_score_columns_are_reversed_reads_the_header_final():
    # 2016 400876049: ESPN files the away team's points under homeScore for the whole game
    # (the last play shows 35-52 against a 52-35 header final), so every margin read for
    # the wrong side. The columns are swapped back from the header final.
    df = _offline_plays(400876049)
    assert (df["homeScore"].max(), df["awayScore"].max()) == (52, 35)
    td = df.filter((pl.col("scoringPlay") == True) & (pl.col("start.pos_team.id").cast(pl.Utf8) == "2393"))  # noqa: E712
    assert td.row(0, named=True)["end.pos_score_diff"] == 7


@pytest.mark.parametrize(
    ("game_id", "play_id", "espn_type"),
    [
        # "Josh Lambert 47 yd FG BLOCKED blocked by T.J. Semke ...": was a "Penalty" (EPA +1.69)
        (400547866, 400547866102889201, "Blocked Field Goal"),
        # "Terrell Burt 62 Yd Return of Blocked Field Goal (Chris Callahan Kick)": the defense's
        # touchdown was a plain "Blocked Field Goal"
        (400547865, 400547865101909701, "Blocked Field Goal Touchdown"),
        # "James Hairston 48 Yard Field Goal Missed": was an "Extra Point Missed" try (EPA -0.92)
        (400548023, 400548023102999801, "Blocked Field Goal"),
    ],
)
def test_a_blocked_field_goal_keeps_espns_type(game_id: int, play_id: int, espn_type: str) -> None:
    """#641: four string relabels turned ESPN's "Blocked Field Goal (Touchdown)" into "Extra
    Point Missed", and the kick rules after them typed ~71 corpus rows wrongly."""
    plays = _offline_plays(game_id)
    r = plays.filter(pl.col("id") == play_id).row(0, named=True)
    assert (r["orig_play_type"], r["type.text"]) == (espn_type, espn_type)
    if espn_type == "Blocked Field Goal Touchdown":
        assert r["EPA"] < -6


def test_copies_with_a_null_key_never_twin() -> None:
    """A null start-state key is no twin: polars (1.42) matches rows whose join key has four or
    more null columns, which made this clock batch (two plays at 50:00, each repeated later at a
    lower clock) stale although no row has a drive, team, down or distance."""
    df = pl.DataFrame(
        {
            "id": [1, 2, 3, 4],
            "drive.id": pl.Series([None] * 4, dtype=pl.Utf8),
            "period.number": [1] * 4,
            "start.team.id": pl.Series([None] * 4, dtype=pl.Int64),
            "start.down": pl.Series([None] * 4, dtype=pl.Int64),
            "start.distance": pl.Series([None] * 4, dtype=pl.Int64),
            "start.yardsToEndzone": [75] * 4,
            "type.text": ["Rush"] * 4,
            "text": ["A run for 3 yards", "B run for 2 yards", "A run for 3 yards", "B run for 2 yards"],
            "start.adj_TimeSecsRem": [3000, 3000, 2990, 2980],
        }
    )
    assert _drop_espn_play_copies(df)["id"].to_list() == [1, 2, 3, 4]


def test_a_touchdown_filed_as_its_own_kick_from_goal_to_go_past_the_10() -> None:
    """303102638: the play before ended 3rd and goal at the 13 (ESPN's "& Goal" distance 0) and
    the touchdown is "for 13 yards". Goal to go is the distance to the goal line, not 10."""
    plays = _offline_plays(303102638)
    r = plays.filter(pl.col("id") == 303102638107).row(0, named=True)
    assert r["orig_play_type"] == "Extra Point Good"
    assert (r["start.down"], r["start.distance"], r["start.yardsToEndzone"]) == (3, 13, 13)


def test_a_play_ends_at_the_next_plays_clock() -> None:
    """313090025: end.TimeSecsRem is the clock at the next play's start, not the previous play's
    (shift(1) ran every play's clock backwards: a final kneel at 0:14 ended at 0:54 and EP_end
    scored the possession as if the game went on). The last play of a half or game ends at 0:00."""
    plays = _offline_plays(313090025)
    within_half = plays.with_columns(
        next_half=pl.col("half").shift(-1), next_start=pl.col("start.TimeSecsRem").shift(-1)
    ).filter(pl.col("next_half") == pl.col("half"))
    assert (within_half["end.TimeSecsRem"] == within_half["next_start"]).all()
    kickoff = plays.filter(pl.col("id") == 313090025016).row(0, named=True)
    assert (kickoff["start.TimeSecsRem"], kickoff["end.TimeSecsRem"]) == (1557, 1551)
    first_half = plays.filter(pl.col("half") == 1).row(-1, named=True)
    assert (first_half["end.TimeSecsRem"], first_half["end.adj_TimeSecsRem"]) == (0, 1800)
    last = plays.row(-1, named=True)
    assert (last["end.TimeSecsRem"], last["end.adj_TimeSecsRem"]) == (0, 0)


def test_a_live_games_latest_play_keeps_its_clock() -> None:
    """In a game still in progress the latest play has no next play yet: it is not the end of the
    half, so it keeps its own clock instead of 0:00 (which would also send its end spot to the
    end-of-half 99 and feed the live WP a finished half). 313090025 replayed as unfinished."""
    summary = _trimmed(313090025)
    summary["header"]["competitions"][0]["status"]["type"]["completed"] = False
    proc = CFBPlayProcess(gameId=313090025, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    last = proc.plays_frame.row(-1, named=True)
    assert last["end.TimeSecsRem"] == last["start.TimeSecsRem"] == 56
    assert last["end.adj_TimeSecsRem"] == last["start.adj_TimeSecsRem"]


def test_a_returned_kickoff_ends_at_the_receiving_teams_first_down() -> None:
    """401411109: ESPN ends a returned kickoff ("Kickoff Return (Offense)", 2014 on) at down -1,
    its no-down sentinel, and the EP and WP models scored that end with no down flag set: about a
    point below the receiving team's 1st & 10 at the same spot. The return ends at a first down,
    so its EP_end is the next snap's EP_start."""
    plays = _offline_plays(401411109).with_columns(
        next_ep=pl.col("EP_start").shift(-1), next_type=pl.col("type.text").shift(-1)
    )
    returns = plays.filter((pl.col("type.text") == "Kickoff Return (Offense)") & (pl.col("scoringPlay") == False))
    assert returns.height == 3
    assert returns["end.down"].to_list() == [1, 1, 1]
    assert returns["next_type"].is_in(["Rush", "Pass Reception", "Pass Incompletion", "Sack"]).all()
    assert (returns["EP_end"] - returns["next_ep"]).abs().max() < 1e-6


def test_a_play_that_ends_the_half_leaves_a_possession_worth_nothing() -> None:
    """The half ends after the first half's last play, regulation's last play before overtime and
    a finished game's last play. Without a score nothing follows, so EP_end is 0 and EPA is
    -EP_start, as cfbfastR books them. EP_end was the model at 0:00 on the 1 (about -0.4), the
    game's last play was never flagged (its flag read an unfilled null), and regulation's last
    play read the overtime start as a 0:00 end."""
    smu = _offline_plays(400547699)
    last = smu.row(-1, named=True)
    assert (last["end_of_half"], last["EP_end"]) == (True, 0.0)
    assert last["EPA"] == pytest.approx(-last["EP_start"])
    # the rush to the 5 with 0:30 left does not end the half: the 0:00 snap follows it, and its
    # end is that snap (it was moved to the 1 at 0:00 and booked EPA -3.34)
    rush = smu.row(-2, named=True)
    assert rush["end_of_half"] is False
    assert (rush["end.yardsToEndzone"], rush["EP_end"]) == (5, pytest.approx(last["EP_start"]))
    first_half = _offline_plays(313090025).filter(pl.col("half") == 1).row(-1, named=True)
    assert (first_half["end_of_half"], first_half["EP_end"]) == (True, 0.0)
    # 401282146 goes to overtime: regulation's last play ends the possession
    regulation = _offline_plays(401282146).filter(pl.col("period") == 4).row(-1, named=True)
    assert (regulation["type.text"], regulation["end_of_half"], regulation["EP_end"]) == ("Rush", True, 0.0)
    assert regulation["EPA"] == pytest.approx(-regulation["EP_start"])


def test_a_live_games_latest_play_does_not_end_the_half() -> None:
    """In a game still in progress the latest play has no next play yet: it is not the end of
    anything, so it keeps its EP_end. 400547699 replayed as unfinished."""
    summary = _trimmed(400547699)
    summary["header"]["competitions"][0]["status"]["type"]["completed"] = False
    proc = CFBPlayProcess(gameId=400547699, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    last = proc.plays_frame.row(-1, named=True)
    assert last["end_of_half"] is False
    assert last["EP_end"] != 0.0


@pytest.mark.parametrize(
    ("game_id", "play_id", "scored_as"),
    [
        (282640084, 282640084110, "Interception Return Touchdown"),
        (272650194, 272650194040, "Fumble Recovery (Opponent) Touchdown"),
        (401234617, 401234617102878701, "Fumble Recovery (Opponent) Touchdown"),
    ],
)
def test_a_score_espn_marks_is_typed_from_the_row(game_id: int, play_id: int, scored_as: str) -> None:
    """ESPN scores the row but no text rule names the touchdown: a pick-six on a frozen
    scoreboard (no margin change to say who scored), a 2004-07 "21 yd fumble return.", and a
    2014+ fumble return closed by the kick. Each realized the model's end state (EP_end about
    +0.3) instead of the defense's touchdown."""
    row = _offline_plays(game_id).filter(pl.col("id") == play_id).row(0, named=True)
    assert row["type.text"] == scored_as
    assert row["EP_end"] <= -6.0


def test_a_game_ending_kickoff_return_touchdown_keeps_its_score() -> None:
    """400756970: Miami's eight-lateral kickoff return beat Duke on the game's last play. Typed
    "Kickoff Return (Offense)", it realized a dead possession at the end of the game; it is a
    kickoff return touchdown, and the end of the game does not take its points away."""
    last = _offline_plays(400756970).row(-1, named=True)
    assert (last["type.text"], last["end_of_half"]) == ("Kickoff Return Touchdown", True)
    assert last["EP_end"] > 6.0
    assert last["EPA"] == pytest.approx(last["EP_end"] - last["EP_start"])


def test_a_textless_copy_of_a_play_is_dropped() -> None:
    """401403886: ESPN files eleven punts and sacks twice -- a row with no text at the previous
    play's clock, then the play with its text. Kept, each was booked twice."""
    plays = _offline_plays(401403886)
    assert plays.filter(pl.col("id") == 401403886101928402).height == 0
    assert plays.filter(pl.col("id") == 401403886101929001).height == 1
    textless = plays.filter((pl.col("text").fill_null("").str.strip_chars() == "") & (pl.col("type.text") != "Timeout"))
    assert textless.height == 0


def test_an_untyped_try_fragment_is_not_a_play() -> None:
    """401752914 files "(Sean O'Haire Kick)" alone and untyped ahead of the touchdown row that
    carries the kick. Scored as a snap it booked EPA 0.42, and as a row in the touchdown's drive
    it moved the touchdown to the end of the game; the touchdown stays before its kickoff."""
    plays = _offline_plays(401752914).with_row_index("i")
    assert plays.filter(pl.col("id") == 401752914786).height == 0
    td = plays.filter(pl.col("id") == 401752914787).row(0, named=True)
    after = plays.filter(pl.col("i") == td["i"] + 1).row(0, named=True)
    assert (td["type.text"], after["id"]) == ("Passing Touchdown", 401752914738)


def _snapshot_capture(game_id: int) -> dict:
    """A capture from ``fixtures/snapshot_copies/`` (provenance: ``fixtures/README.md``), outside the oracle's glob."""
    with gzip.open(FIX / "snapshot_copies" / f"{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _snapshot_plays(game_id: int) -> pl.DataFrame:
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=_snapshot_capture(game_id))
    proc.run_processing_pipeline()
    return proc.plays_frame


def _feed_frame(summary: dict) -> pl.DataFrame:
    """The feed's drive plays, flattened as the processor flattens them, with their drive id."""
    rows = [
        {**play, "drive": {"id": drive["id"]}} for drive in summary["drives"]["previous"] for play in drive["plays"]
    ]
    return pl.json_normalize(rows, separator=".", infer_schema_length=None)


@pytest.mark.parametrize(
    ("game_id", "rows", "plays", "left_twice"),
    [(292620166, 1417, 172, 0), (312602572, 889, 156, 0), (400756912, 1493, 193, 2)],
)
def test_a_feeds_repeated_snapshots_collapse_and_the_game_is_enriched(game_id, rows, plays, left_twice):
    """Over 500 rows of live-feed snapshots read as a corrupt game and published unenriched.

    The snapshot copies go before the size guard, so each game is processed: every play has a
    period. 400756912 also files Badgley's 23-yard field goal twice; ESPN's kicking line has five, not
    six. It keeps one pair, "Brad Kaaya pass complete to Joseph Yearby for 11 yds"
    at 2:50, because ESPN's later copy corrected the start distance (7 to 6), and a different
    start state is a different play to every copy rule.

    The counts are after ``_refiled_plays``, which drops the drives these feeds also hold under a
    second drive id or clock: 292620166 went from 209 plays to 172, and from 28 rushes and passes off
    ESPN's team box to 2.
    """
    assert len(_feed_plays(_snapshot_capture(game_id))) == rows
    frame = _snapshot_plays(game_id)
    assert frame.height == plays
    assert frame["period"].null_count() == 0
    key = ["drive.id", "period.number", "clock.displayValue", "text", "start.down", "start.yardsToEndzone"]
    assert frame.filter(pl.col("type.text") != "Timeout").filter(pl.len().over(key) > 1).height == left_twice


def test_preparation_collapses_snapshots_before_the_size_gate():
    from sportsdataverse.cfb.cfb_pbp import _prepare_plays

    summary = _snapshot_capture(400756912)
    assert len(_feed_plays(summary)) == 1493
    prepared = _prepare_plays(summary["drives"])
    assert 50 <= prepared.height <= 500
    assert len(_feed_plays(summary)) == 1493
    text = "Brad Kaaya pass complete to Joseph Yearby for 52 yds to the FlAtl 1 for a 1ST down"
    matches = _feed_frame(summary).filter(pl.col("text") == text)
    assert prepared.filter(pl.col("text") == text)["id"].to_list() == [matches["id"][-1]]


def test_a_snapshot_keeps_the_last_copy_of_each_play():
    """400756912: the completion echoed 74 times keeps one row, the last copy's id."""
    feed = _feed_frame(_snapshot_capture(400756912))
    text = "Brad Kaaya pass complete to Joseph Yearby for 52 yds to the FlAtl 1 for a 1ST down"
    assert feed.filter(pl.col("text") == text).height == 74
    kept = _drop_feed_snapshot_copies(feed).filter(pl.col("text") == text)
    assert kept["id"].to_list() == [feed.filter(pl.col("text") == text)["id"][-1]]


def test_back_to_back_timeouts_outside_a_replayed_drive_both_stay():
    """401013351: two identical Wisconsin timeouts at 0:03, in a drive with no other copy, are two timeouts."""
    feed = _feed_frame(_snapshot_capture(401013351))
    timeouts = pl.col("text") == "Timeout WISCONSIN, clock 00:03"
    assert feed.filter(timeouts).height == 2
    assert _drop_feed_snapshot_copies(feed).filter(timeouts).height == 2


def test_a_copy_filed_ahead_of_a_penalty_still_goes():
    """400547745: the incompletion and punt filed ahead of the offside that set them up are copies."""
    feed = _feed_frame(_snapshot_capture(400547745))
    for text in (
        "Cole Stoudt pass incomplete to Germone Hopper, broken up by Jermaine Reve",
        "Bradley Pinion punt for 46 yds, fair catch by James Quick at the Lvile 17",
    ):
        rows = pl.col("text") == text
        assert feed.filter(rows).height == 2, text
        kept = _drop_feed_snapshot_copies(feed).with_row_index("_p").filter(rows)
        # the copy after the offside stays, so the drive reads 3rd-and-7, offside, 3rd-and-2
        assert kept.height == 1, text
        assert kept["id"].to_list() == [feed.filter(rows)["id"][-1]], text


def test_a_frame_missing_a_snapshot_key_is_left_alone():
    """Without every key a copy cannot be told from a distinct play, so nothing is dropped."""
    feed = _feed_frame(_snapshot_capture(292620166))
    assert _drop_feed_snapshot_copies(feed).height < feed.height
    sparse = feed.drop("end.yardLine")
    assert_frame_equal(_drop_feed_snapshot_copies(sparse), sparse)


def test_processed_plays_carry_play_id_the_espn_id():
    """``play_id`` is the play ``id`` as an Int64, right after it, in the frame and the plays dicts."""
    proc = _process_capture(401628455)
    df = proc.plays_frame
    assert df.schema["play_id"] == pl.Int64
    assert df.columns.index("play_id") == df.columns.index("id") + 1
    assert df["play_id"].to_list() == df["id"].cast(pl.Int64).to_list()
    assert df["play_id"].null_count() == 0 and df["play_id"].n_unique() == df.height
    assert [p["play_id"] for p in proc.json["plays"]] == df["play_id"].to_list()


def _two_point_plays(game_id: int, summary: dict | None = None) -> pl.DataFrame:
    """Run a game from ``fixtures/two_point/`` (trimmed like ``_trimmed``; kept out of the whole-game oracle's captures).

    * ``401282256_trimmed.json.gz`` -- Florida Atlantic @ Old Dominion, 2021 week 11. A try ESPN's
      pointAfterAttempt calls good (value 2) on a touchdown row the scoreboard moves 6.
    * ``401858241_trimmed.json.gz`` -- Missouri State @ SMU, 2026 week 4. A try pointAfterAttempt
      calls failed (value 0) that stood after a pass-interference re-try ("rush attempt
      Successful"); the scoreboard moves 8.
    """
    if summary is None:
        summary = _two_point_summary(game_id)
    proc = CFBPlayProcess(gameId=game_id, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


def _two_point_summary(game_id: int) -> dict:
    with gzip.open(FIX / "two_point" / f"{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def test_two_point_result_follows_the_scoreboard_where_espn_disagrees():
    """sportsdataverse-py#1636: on a touchdown row the scoreboard's 8 or 6 decides the try.

    ESPN's pointAfterAttempt alone said "success" on 401282256's +6 row and "failure" on
    401858241's +8 row; both finals are ESPN's official ones, and EP_end followed the wrong call.
    """
    for game_id, pts, result in ((401282256, 6, "failure"), (401858241, 8, "success")):
        plays = _two_point_plays(game_id)
        row = plays.filter(
            (pl.col("td_play") == True)
            & (pl.col("pos_score_pts") == pts)
            & pl.col("two_point_conv_result").is_not_null()
        )
        assert row["two_point_conv_result"].to_list() == [result], game_id
        assert row["EP_end"].to_list() == [float(pts)], game_id


def test_a_settled_two_point_result_outranks_a_text_failed():
    """sportsdataverse-py#1636: where the scoreboard settled the try, a text "failed" does not move EP_end.

    401858241's +8 touchdown, its last re-try rewritten to "rush attempt failed": the result stays a
    success and EP_end 8.
    """
    summary = _two_point_summary(401858241)
    hits = [p for p in _feed_plays(summary) if "I.Myers caught at SMU00" in p.get("text", "")]
    assert len(hits) == 1 and hits[0]["text"].count("rush attempt Successful") == 1
    hits[0]["text"] = hits[0]["text"].replace("rush attempt Successful", "rush attempt failed")
    row = _two_point_plays(401858241, summary).filter((pl.col("td_play") == True) & (pl.col("pos_score_pts") == 8))
    assert row["two_point_conv_result"].to_list() == ["success"]
    assert row["EP_end"].to_list() == [8.0]


def test_the_box_gives_a_kicking_team_touchdown_to_no_returner():
    """282570328: Marsh fumbles the kickoff return and Utah's Wesson takes it in for 20 yards."""
    from sportsdataverse.football.usage_box import create_usage_box

    box = create_usage_box(_process_capture(282570328).plays_frame, league="cfb")
    marsh = [r for r in box["st_returners"] if "Marsh" in (r["player_name"] or "")]
    assert [(r["kick_returns"] > 0, r["kick_return_tds"]) for r in marsh] == [(True, 0)]
    assert sum(r["kick_return_tds"] + r["kickoff_return_tds_allowed"] for r in box["st_team"]) == 0


def test_the_box_gives_a_punting_team_touchdown_to_no_returner():
    """302820166: Forrest fumbles the punt return and New Mexico State's Clay recovers it in the end zone."""
    from sportsdataverse.football.usage_box import create_usage_box

    with gzip.open(FIX / "return_tds" / "summary_302820166_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    proc = CFBPlayProcess(gameId=302820166, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    plays = proc.plays_frame
    assert plays.filter(pl.col("type.text") == "Punt Team Fumble Recovery Touchdown").height == 1
    box = create_usage_box(plays, league="cfb")
    forrest = [r for r in box["st_returners"] if r["player_name"] == "Bubba Forrest"]
    assert [(r["punt_returns"] > 0, r["punt_return_tds"]) for r in forrest] == [(True, 0)]
    assert sum(r["punt_return_tds"] + r["punt_return_tds_allowed"] for r in box["st_team"]) == 0
    assert sum(r["punt_return_tds_allowed"] for r in box["st_punters"]) == 0


def test_overtime_pipeline_keeps_scored_frame_and_payload_in_sync():
    """San José State and South Florida went to five overtimes in the Hawaiʻi Bowl."""
    with gzip.open(FIX / "summary_401677087_trimmed.json.gz", "rt", encoding="utf-8") as stream:
        summary = json.load(stream)
    proc = CFBPlayProcess(gameId=401677087, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    payload = proc.run_processing_pipeline()
    frame = proc.plays_frame
    assert frame.height == len(payload["plays"]) == 226
    assert frame["period"].max() == 9
    assert "_series_start" not in frame.columns
    assert frame["cpoe"].count() == 94
    assert frame["play_id"].to_list() == [play["play_id"] for play in payload["plays"]]
    assert frame["cpoe"].to_list() == [play["cpoe"] for play in payload["plays"]]
