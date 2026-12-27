"""Dispatch entry: ESPN today, fall-through order and provenance for the adapters that come later."""

from __future__ import annotations

import copy
import gzip
import json
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.football.sources import dispatch
from sportsdataverse.football.sources.contract import KNOWN_LOSSY
from sportsdataverse.football.sources.dispatch import (
    SOURCE_ORDER,
    AdaptedGame,
    AllSourcesFailed,
    ProcessedGame,
    SourceUnavailable,
    _fallthrough_order,
    _process_game,
)

from .conftest import CFB_GAME_ID, NFL_GAME_ID

# Processing a default-odds capture warns DefaultOddsWarning incidentally;
# tests/cfb/test_cfb_pbp_offline.py::test_default_odds_warn asserts it.
pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")


def test_espn_offline_dispatch_runs_the_real_pipeline(nfl_processed: ProcessedGame):
    """The ESPN path serves a stored summary through the real pipeline, with full provenance."""
    prov = nfl_processed.provenance
    assert nfl_processed.game["source"] is prov
    assert prov["requested"] == prov["served"] == "espn" and prov["fallback"] is False
    assert [a["source"] for a in prov["attempts"]] == ["espn"] and prov["attempts"][0]["ok"]
    assert prov["playByPlaySource"] == "full" and prov["native_ids"] == {"espn_event_id": str(NFL_GAME_ID)}
    assert prov["contract"]["ok"] and prov["contract"]["gop_ok"]
    assert prov["lossy_columns"] == []
    assert prov["odds"] == {"source": "summary_pickcenter", "default": False, "from_idmap": False}
    assert nfl_processed.health == {"espn": "ok"}
    assert len(nfl_processed.game["plays"]) > 100
    assert isinstance(nfl_processed.plays_frame, pl.DataFrame)
    assert nfl_processed.plays_frame is nfl_processed.processor.plays_frame
    # the offline path never joins participants (no roster / plays fan-out)
    assert nfl_processed.processor.join_participants is False


def test_offline_guard_ends_with_its_consumer(nfl_processed):
    """The download block must not outlive the fixture that raised it.

    It was session-scoped once, so every NFL live test after this directory hit "network call
    on the offline path" (live-tests-cron run 35638161356). ``nfl_processed`` is session-scoped
    and ran under the block, so this is the case that leaked.
    """
    import sportsdataverse.cfb.cfb_pbp as cfb_mod
    import sportsdataverse.nfl.cbs_pbp.game_id as cbs_id_mod
    import sportsdataverse.nfl.nfl_pbp as nfl_mod
    from sportsdataverse.dl_utils import download

    assert nfl_mod.download is cfb_mod.download is cbs_id_mod.download is download


def test_cfb_offline_dispatch(cfb_summary, no_network):
    """CFB dispatch builds the game from a stored summary without touching the network."""
    out = _process_game("cfb", CFB_GAME_ID, payloads={"espn": cfb_summary})
    assert out.provenance["served"] == "espn" and out.provenance["contract"]["ok"]
    assert out.game["gameId"] == CFB_GAME_ID and len(out.game["plays"]) > 100
    assert set(out.game["advBoxScore"]) >= {"pass", "rush", "receiver", "team"}


def test_a_final_the_processor_will_not_model_dispatches_without_a_frame(no_network):
    """A final with too few plays (``corrupt_pbp_check``) comes back unmodelled, and dispatch returns it.

    ``partial_final_322450006.json.gz`` is ESPN's summary of 322450006 (2012, final, 26 plays), captured
    2026-12-07 for Game on Paper's GAMEONPAPER-3 fix. Dispatch read ``proc.plays_frame``, which
    ``CFBPlayProcess`` set only on the modeled path, and raised AttributeError.
    """
    import gzip
    import json
    from pathlib import Path

    path = Path(__file__).parents[2] / "cfb" / "fixtures" / "partial_final_322450006.json.gz"
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    out = _process_game("cfb", 322450006, payloads={"espn": summary})
    assert out.plays_frame is None and out.processor.plays_frame is None
    assert len(out.game["plays"]) == 26
    assert out.provenance["validation"] == {}


def test_cfb_header_without_a_week(cfb_summary, no_network):
    """ESPN leaves ``week`` out of some headers (the NFL's 1999 playoffs, sportsdataverse-py#1605): CFB
    raised KeyError('week') in the payload both pipelines return. The game carries None and the plays
    frame keeps ``week`` Int32 rather than dtype Null. The processor directly: dispatch's contract
    requires ``header.week`` and hands such a game to the next source."""
    from sportsdataverse.cfb import CFBPlayProcess

    summary = copy.deepcopy(cfb_summary)
    del summary["header"]["week"]
    proc = CFBPlayProcess(gameId=CFB_GAME_ID, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    game = proc.run_processing_pipeline()
    assert game["week"] is None and len(game["plays"]) > 100
    assert proc.plays_frame.schema["week"] == pl.Int32 and proc.plays_frame["week"].is_null().all()


@pytest.mark.parametrize(
    ("league", "source", "expected"),
    [
        ("nfl", "espn", ("espn", "shield", "cbs", "yahoo", "fox")),
        ("nfl", "shield", ("shield", "cbs", "yahoo", "fox", "espn")),
        ("nfl", "cbs", ("cbs", "shield", "yahoo", "fox", "espn")),
        ("cfb", "espn", ("espn", "cbs", "yahoo", "ncaa", "fox")),
        ("cfb", "ncaa", ("ncaa", "cbs", "yahoo", "fox", "espn")),
    ],
)
def test_fallthrough_order(league, source, expected):
    assert _fallthrough_order(league, source) == expected
    assert _fallthrough_order(league, source, fallthrough=False) == (source,)
    assert set(expected) == set(SOURCE_ORDER[league])


def test_unknown_league_or_source():
    with pytest.raises(ValueError):
        _fallthrough_order("nhl", "espn")
    with pytest.raises(ValueError):
        _fallthrough_order("nfl", "ncaa")


@pytest.fixture
def fast_processor(monkeypatch):
    """Stub the pipeline so fall-through tests do not pay 8 s per attempt; the real run is covered above."""
    calls = []

    def _stub(league, espn_id, adapted):
        calls.append(adapted)
        frame = pl.DataFrame({"id": [1]})
        return SimpleNamespace(plays_frame=frame), {"plays": [{"id": 1}], "advBoxScore": {}}

    monkeypatch.setattr(dispatch, "_run_processor", _stub)
    return calls


def test_alternate_requested_falls_through_to_espn(nfl_summary, fast_processor, alternates_unavailable, monkeypatch):
    def _shield_down(league, espn_id, ctx):
        raise SourceUnavailable("shield down")

    monkeypatch.setitem(dispatch._ADAPTERS, ("nfl", "shield"), _shield_down)
    out = _process_game("nfl", NFL_GAME_ID, source="shield", payloads={"espn": nfl_summary})

    prov = out.provenance
    assert prov["requested"] == "shield" and prov["served"] == "espn" and prov["fallback"] is True
    assert [(a["source"], a["ok"]) for a in prov["attempts"]] == [
        ("shield", False),
        ("cbs", False),
        ("yahoo", False),
        ("fox", False),
        ("espn", True),
    ]
    assert out.health["shield"] == "SourceUnavailable: shield down"
    # every NFL alternate is registered now, so `alternates_unavailable` stubs them all and each
    # hands over on its own terms -- no slot is left reporting "not implemented"
    assert out.health["cbs"] == "SourceUnavailable: cbs down"
    assert out.health["yahoo"] == "SourceUnavailable: yahoo down"
    assert out.health["fox"] == "SourceUnavailable: fox down"
    assert fast_processor[0].summary is nfl_summary  # ESPN consumed its injected payload


def test_the_processor_learns_which_feed_served_the_game(nfl_summary, fast_processor, monkeypatch):
    served = dispatch.AdaptedGame(summary=nfl_summary)
    monkeypatch.setitem(dispatch._ADAPTERS, ("nfl", "shield"), lambda league, espn_id, ctx: served)
    out = _process_game("nfl", NFL_GAME_ID, source="shield")
    assert out.provenance["served"] == "shield" and fast_processor[0].source == "shield"


def test_contract_failure_is_a_fall_through_reason(nfl_summary, fast_processor, monkeypatch):
    gutted = copy.deepcopy(nfl_summary)
    for d in gutted["drives"]["previous"]:
        for p in d["plays"]:
            del p["statYardage"]

    monkeypatch.setitem(dispatch._ADAPTERS, ("nfl", "cbs"), lambda league, espn_id, ctx: AdaptedGame(summary=gutted))
    out = _process_game("nfl", NFL_GAME_ID, source="cbs", payloads={"espn": nfl_summary})

    assert out.provenance["served"] == "espn"
    assert out.health["cbs"].startswith("contract: missing=['plays[].statYardage']")
    assert len(fast_processor) == 1  # the gutted summary never reached the processor


def test_alternate_adapter_provenance(nfl_summary, fast_processor, monkeypatch):
    adapted = copy.deepcopy(nfl_summary)
    adapted["header"]["competitions"][0]["playByPlaySource"] = "shield"
    seen = {}

    def _fake_shield(league, espn_id, ctx):
        seen["ctx"] = ctx
        return AdaptedGame(summary=adapted, native_ids={"shield_game_id": "abc"}, notes=["open drive synthesized"])

    monkeypatch.setitem(dispatch._ADAPTERS, ("nfl", "shield"), _fake_shield)
    row = {"espn_event_id": str(NFL_GAME_ID), "shield_game_id": "abc"}
    out = _process_game("nfl", NFL_GAME_ID, source="shield", idmap_row=row, payloads={"shield": {"raw": 1}})

    prov = out.provenance
    assert prov["served"] == "shield" and prov["fallback"] is False
    assert prov["playByPlaySource"] == "shield" and prov["native_ids"] == {"shield_game_id": "abc"}
    assert prov["notes"] == ["open drive synthesized"]
    assert prov["lossy_columns"] == list(KNOWN_LOSSY[("nfl", "shield")]) and "*_player_id" in prov["lossy_columns"]
    assert seen["ctx"].idmap_row is row and seen["ctx"].payload == {"raw": 1}


def test_processor_exception_falls_through(nfl_summary, alternates_unavailable, monkeypatch):
    def _explode(league, espn_id, adapted):
        raise RuntimeError("boom")

    monkeypatch.setattr(dispatch, "_run_processor", _explode)
    with pytest.raises(AllSourcesFailed) as ei:
        _process_game("nfl", NFL_GAME_ID, payloads={"espn": nfl_summary})
    errs = {a.source: a.error for a in ei.value.attempts}
    assert errs["espn"] == "processor: RuntimeError: boom"
    # every alternate IS registered now, so each fails on its own terms (unmapped id, no
    # payload) rather than "not implemented"
    assert all("SourceUnavailable" in errs[s] for s in ("shield", "cbs", "yahoo", "fox"))
    assert len(errs) == 5


def test_no_fallthrough_raises_with_one_attempt(monkeypatch):
    """``fallthrough=False`` tries exactly one source and stops.

    Every CFB slot is registered now, so this can no longer lean on an unimplemented one: it
    picks ``fox`` and makes it fail on its own terms. The crosswalk leg is stubbed because it
    is a **release-asset download** -- left live, this test reaches github.com from the suite
    and fails on a runner with no network.
    """
    import sportsdataverse.cfb.fox_pbp.to_espn_summary as fox_cfb

    monkeypatch.setattr(fox_cfb, "_crosswalk_fox_id", lambda espn_id, seasons: None)
    with pytest.raises(AllSourcesFailed) as ei:
        _process_game("cfb", CFB_GAME_ID, source="fox", fallthrough=False, idmap_row={"season": 2026})
    assert [a.source for a in ei.value.attempts] == ["fox"]
    assert "not computable" in ei.value.attempts[0].error


def test_a_registered_source_with_no_id_fails_on_its_own_terms():
    """``ncaa`` IS registered now, so a game it cannot key must say so rather than report
    "not implemented" -- the two are different failures and only one is worth retrying.

    The id-map row is explicit: omitting it lets ``_process_game`` resolve the cascade, and a
    runner with ``SDV_DATA_API_URL`` or ``SDV_IDMAP_DIR`` set could hand back a row that DOES
    carry ``ncaa_game_id``, so the assertion would stop reaching the path it names.
    """
    with pytest.raises(AllSourcesFailed) as ei:
        _process_game(
            "cfb", CFB_GAME_ID, source="ncaa", fallthrough=False, idmap_row={"espn_event_id": str(CFB_GAME_ID)}
        )
    ((source, error),) = [(a.source, a.error) for a in ei.value.attempts]
    assert source == "ncaa"
    assert "SourceUnavailable" in error and "no ncaa_game_id" in error


def test_stored_closing_line_becomes_odds_override(nfl_summary, fast_processor):
    row = {
        "espn_event_id": str(NFL_GAME_ID),
        "spread_line": 8.5,
        "total_line": 40.5,
        "odds_source": "nflverse_schedule",
    }
    out = _process_game("nfl", NFL_GAME_ID, payloads={"espn": nfl_summary}, idmap_row=row)
    assert fast_processor[0].odds_override == {
        "gameSpread": 8.5,
        "overUnder": 40.5,
        "homeFavorite": True,
        "gameSpreadAvailable": True,
        "overUnderAvailable": True,
    }
    assert out.provenance["odds"]["from_idmap"] is True
    # an explicit odds_override wins over the stored line
    fast_processor.clear()
    explicit = {"gameSpread": 3.0, "overUnder": 44.0, "homeFavorite": False, "gameSpreadAvailable": True}
    _process_game("nfl", NFL_GAME_ID, payloads={"espn": nfl_summary}, idmap_row=row, odds_override=explicit)
    assert fast_processor[0].odds_override == explicit


def test_default_odds_are_flagged_in_provenance(nfl_summary, no_network):
    stripped = copy.deepcopy(nfl_summary)
    stripped["pickcenter"] = []
    out = _process_game("nfl", NFL_GAME_ID, payloads={"espn": stripped})
    assert out.provenance["odds"] == {"source": "default", "default": True, "from_idmap": False}


def test_adapter_returning_the_wrong_type_falls_through(
    nfl_summary, fast_processor, alternates_unavailable, monkeypatch
):
    """A misbehaving adapter is a fall-through reason, not an AttributeError out of dispatch.

    GOP maps :class:`AllSourcesFailed` to its 404; an exception escaping ``_process_game``
    is a 500 on the game page instead.
    """
    monkeypatch.setitem(dispatch._ADAPTERS, ("nfl", "shield"), lambda league, espn_id, ctx: None)
    out = _process_game("nfl", NFL_GAME_ID, source="shield", payloads={"espn": nfl_summary})
    assert out.provenance["served"] == "espn"
    assert out.health["shield"] == "SourceUnavailable: adapter returned NoneType, expected AdaptedGame"


def test_a_stalled_source_hands_over_within_the_budget(
    nfl_summary, fast_processor, alternates_unavailable, monkeypatch
):
    """A non-ESPN adapter past ``$SDV_PY_SOURCE_TIMEOUT`` is abandoned and every alternate left is
    skipped, so a hung host costs the request one budget rather than every retry of every request."""
    import threading
    import time

    release = threading.Event()
    daemon = []

    def _stalled(league, espn_id, ctx):
        daemon.append(threading.current_thread().daemon)  # an abandoned thread must not hold up exit
        release.wait(5)
        raise SourceUnavailable("released")

    monkeypatch.setenv(dispatch.SOURCE_TIMEOUT_ENV, "1")
    monkeypatch.setitem(dispatch._ADAPTERS, ("nfl", "shield"), _stalled)
    t0 = time.perf_counter()
    try:
        out = _process_game("nfl", NFL_GAME_ID, source="shield", payloads={"espn": nfl_summary})
    finally:
        release.set()
    assert time.perf_counter() - t0 < 4
    assert out.provenance["served"] == "espn"
    assert out.health["shield"] == (
        "SourceUnavailable: shield gave no game within the alternate sources' 1s (SDV_PY_SOURCE_TIMEOUT)"
    )
    assert out.health["cbs"].startswith("SourceUnavailable: skipped: the alternate sources' 1s is spent")
    assert daemon == [True]


def test_the_id_map_read_does_not_spend_the_budget(nfl_summary, fast_processor, alternates_unavailable, monkeypatch):
    """The clock starts at the first alternate, after the id-map read (which has its own ceiling)."""
    import time

    def _slow_idmap(league, espn_id):
        time.sleep(1.2)
        return {}, "data_api"

    monkeypatch.setenv(dispatch.SOURCE_TIMEOUT_ENV, "1")
    monkeypatch.setattr(dispatch, "_resolve_idmap_row", _slow_idmap)
    monkeypatch.setitem(
        dispatch._ADAPTERS, ("nfl", "shield"), lambda league, espn_id, ctx: AdaptedGame(summary=nfl_summary)
    )
    out = _process_game("nfl", NFL_GAME_ID, source="shield", payloads={"espn": nfl_summary})
    assert out.provenance["served"] == "shield"


def test_without_fallthrough_a_slow_source_is_waited_for(nfl_summary, fast_processor, monkeypatch):
    """With nothing to hand over to (the parity runs), the budget is off."""
    import time

    def _slow(league, espn_id, ctx):
        time.sleep(1.3)
        return AdaptedGame(summary=nfl_summary)

    monkeypatch.setenv(dispatch.SOURCE_TIMEOUT_ENV, "1")
    monkeypatch.setitem(dispatch._ADAPTERS, ("nfl", "shield"), _slow)
    out = _process_game("nfl", NFL_GAME_ID, source="shield", idmap_row={}, fallthrough=False)
    assert out.provenance["served"] == "shield"


def test_a_base_exception_reaches_the_caller(monkeypatch):
    """What an inline adapter would propagate (SystemExit, pytest's outcomes) still propagates."""

    class _Stop(BaseException):
        pass

    def _adapter(league, espn_id, ctx):
        raise _Stop

    monkeypatch.setenv(dispatch.SOURCE_TIMEOUT_ENV, "30")
    with pytest.raises(_Stop):
        dispatch._call_adapter(_adapter, "nfl", 1, dispatch.SourceContext(), "cbs", dispatch._Budget())


def test_within_budget_the_next_source_runs_and_errors_pass_through(
    nfl_summary, fast_processor, alternates_unavailable, monkeypatch
):
    """Budgeted adapters run on their own thread; their own errors and results reach dispatch unchanged."""
    monkeypatch.setenv(dispatch.SOURCE_TIMEOUT_ENV, "30")

    def _times_out(league, espn_id, ctx):
        raise TimeoutError("read timed out")  # the adapter's own timeout, not the budget's

    monkeypatch.setitem(dispatch._ADAPTERS, ("nfl", "shield"), _times_out)
    monkeypatch.setitem(
        dispatch._ADAPTERS, ("nfl", "cbs"), lambda league, espn_id, ctx: AdaptedGame(summary=nfl_summary)
    )
    out = _process_game("nfl", NFL_GAME_ID, source="shield", payloads={"espn": nfl_summary})
    assert out.health["shield"] == "TimeoutError: read timed out"
    assert out.provenance["served"] == "cbs"


def test_espn_and_injected_payloads_run_inline(monkeypatch):
    """No thread for the terminal fallback or for an offline payload (nothing to fetch)."""
    import threading

    monkeypatch.setenv(dispatch.SOURCE_TIMEOUT_ENV, "30")
    seen = []

    def _adapter(league, espn_id, ctx):
        seen.append(threading.current_thread() is threading.main_thread())

    budget = dispatch._Budget()
    dispatch._call_adapter(_adapter, "nfl", 1, dispatch.SourceContext(), "espn", budget)
    dispatch._call_adapter(_adapter, "nfl", 1, dispatch.SourceContext(payload={"x": 1}), "cbs", budget)
    dispatch._call_adapter(_adapter, "nfl", 1, dispatch.SourceContext(), "cbs", budget)
    assert seen == [True, True, False]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(None, 15.0), ("", 15.0), ("2.5", 2.5), ("0", None), ("-1", None), ("x", 15.0), ("inf", 15.0), ("nan", 15.0)],
)
def test_source_timeout_env(raw, expected, monkeypatch):
    if raw is None:
        monkeypatch.delenv(dispatch.SOURCE_TIMEOUT_ENV, raising=False)
    else:
        monkeypatch.setenv(dispatch.SOURCE_TIMEOUT_ENV, raw)
    assert dispatch._source_timeout() == expected


def test_the_id_map_read_is_bounded_and_does_not_retry(monkeypatch):
    """The read sits outside every per-source budget, so it carries its own ceiling."""
    from sportsdataverse.football.sources import idmap

    seen = {}

    def _fetch(league, espn_id, **kwargs):
        seen.update(kwargs)
        return {"espn_event_id": str(espn_id)}

    monkeypatch.setenv(dispatch.IDMAP_BASE_URL_ENV, "https://api.example")
    monkeypatch.setattr(idmap, "_fetch_idmap_row", _fetch)
    row, how = dispatch._resolve_idmap_row("nfl", NFL_GAME_ID)
    assert how == "data_api" and row == {"espn_event_id": str(NFL_GAME_ID)}
    assert seen == {"base_url": "https://api.example", "timeout": dispatch.IDMAP_TIMEOUT, "num_retries": 0}


def test_both_dispatchers_share_failure_types_and_budget():
    from sportsdataverse._common import source_budget
    from sportsdataverse.basketball.sources import dispatch as basketball

    for name in ("Attempt", "SourceUnavailable", "AllSourcesFailed", "_Budget", "_call_adapter"):
        assert getattr(dispatch, name) is getattr(source_budget, name) is getattr(basketball, name)


@pytest.mark.parametrize("failure", [TimeoutError("read timed out"), PermissionError("forbidden")])
def test_exhausted_source_preserves_provider_error(monkeypatch, failure):
    def unavailable(*args, **kwargs):
        raise failure

    monkeypatch.setattr(dispatch, "_adapter_for", lambda league, source: unavailable)
    with pytest.raises(AllSourcesFailed) as err:
        _process_game("nfl", NFL_GAME_ID, fallthrough=False)
    assert err.value.__cause__ is failure
    assert type(failure).__name__ in err.value.attempts[0].error


@pytest.mark.parametrize(
    "failure",
    [
        NoDataError("game unavailable"),
        AssetFetchError("HTTP 403"),
        TimeoutError("read timed out"),
        ValueError("malformed summary"),
    ],
)
def test_espn_fetch_preserves_the_terminal_provider_error(monkeypatch, failure):
    cls, method = dispatch._processor_class("nfl")

    def fail(self):
        raise failure

    monkeypatch.setattr(cls, method, fail)
    with pytest.raises(AllSourcesFailed) as caught:
        _process_game("nfl", NFL_GAME_ID, fallthrough=False)
    assert caught.value.__cause__ is failure
    assert len(caught.value.attempts) == 1
    assert caught.value.attempts[0].error == f"{type(failure).__name__}: {failure}"


@pytest.mark.parametrize("failure", [TypeError, AttributeError, AssertionError, NameError])
def test_dispatch_does_not_hide_adapter_defects(monkeypatch, failure):
    def broken(*args, **kwargs):
        raise failure("broken adapter")

    monkeypatch.setattr(dispatch, "_adapter_for", lambda league, source: broken)
    with pytest.raises(failure, match="broken adapter"):
        _process_game("nfl", NFL_GAME_ID, fallthrough=False)


def test_bad_shield_envelope_falls_through_to_espn(nfl_summary, fast_processor, alternates_unavailable, monkeypatch):
    """A list of plays where the CLE at JAX game object belongs is a provider error."""
    from sportsdataverse.nfl.shield_pbp.to_espn_summary import _shield_adapter

    fixture = Path(__file__).parents[2] / "fixtures" / "nfl_shield" / "2026_01_CLE_JAX.json.gz"
    with gzip.open(fixture, "rt", encoding="utf8") as stream:
        shield = json.load(stream)
    monkeypatch.setitem(dispatch._ADAPTERS, ("nfl", "shield"), _shield_adapter)
    row = {"shield_game_id": shield["id"], "home_espn_team_id": "30", "away_espn_team_id": "5"}
    bad_envelope = {"data": shield["driveChart"]["plays"]}
    result = _process_game(
        "nfl", NFL_GAME_ID, source="shield", idmap_row=row, payloads={"shield": bad_envelope, "espn": nfl_summary}
    )
    assert result.provenance["served"] == "espn"
    assert result.health["shield"] == "ValueError: Shield game detail data must be a mapping or null"
    assert fast_processor[0].summary is nfl_summary
