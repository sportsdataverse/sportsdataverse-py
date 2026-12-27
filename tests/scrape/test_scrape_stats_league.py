"""League-parameterization tests for the Phase 2 capture layer.

The heavyweight behavioral suites stay in the owning -raw repos (they exercise
their own league's behavior against this engine); these tests pin the
league-varying seams: season-string spelling, period time math, id decoding,
and the refill census. All offline.
"""

import gzip
import importlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from sportsdataverse.nba.nba_lineups import _QUARTER_BOX_RANGE_TYPE, _period_start_range
from sportsdataverse.scrape.stats import league_config, periods, refill
from sportsdataverse.scrape.stats.endpoints import (
    measure_types_for,
    season_string,
    season_variants,
)

_WNBA_PERIOD_BOXES = Path(__file__).parents[1] / "fixtures" / "wnba_period_boxes"

# -- league_config -------------------------------------------------------------


def test_configs_are_consistent_and_resolvable() -> None:
    for cfg in (league_config.NBA, league_config.WNBA):
        assert league_config.by_league_id(cfg.league_id) is cfg
        mod = importlib.import_module(cfg.stats_module)
        fns = [n for n in dir(mod) if n.startswith(f"{cfg.stats_prefix}_")]
        assert len(fns) > 50, f"{cfg.stats_module} exposes {len(fns)} wrappers"


def test_unknown_league_id_raises() -> None:
    with pytest.raises(KeyError):
        league_config.by_league_id("99")


# -- endpoints: span vs bare season spelling -----------------------------------


# Signature-only stubs: season_variants() introspects the parameter NAMES to pick
# the season spelling, so a docstring body is all these need. (A bare ``...`` body
# would be collapsed back onto the ``def`` line by ruff format, which trips E704 in
# formatter-unaware linters -- ruff itself documents E704 as formatter-conflicting.)
def _fake_endpoint_span(season: str = "", league_id: str = "") -> None:
    """Stub taking the span-spelled ``season`` param."""


def _fake_endpoint_year(season_year: str = "", league_id: str = "") -> None:
    """Stub taking the bare-year ``season_year`` param."""


def _fake_endpoint_year_nullable(season_year_nullable: str = "", league_id: str = "") -> None:
    """Stub taking the nullable bare-year ``season_year_nullable`` param."""


def test_nba_spans_the_season_string_wnba_stays_bare() -> None:
    """The load-bearing league difference: a bare year silently returns zero
    rows on several NBA endpoints, while the WNBA API takes the bare year."""
    (_v_nba,) = list(season_variants(_fake_endpoint_span, 2023, "00"))
    assert _v_nba[1]["season"] == "2023-24"
    (_v_wnba,) = list(season_variants(_fake_endpoint_span, 2023, "10"))
    assert _v_wnba[1]["season"] == "2023"


def test_season_year_is_bare_in_both_leagues() -> None:
    """`season_year` (draftcombine spelling) takes the bare draft year even on
    the NBA side — it is deliberately absent from _SPAN_SEASON_PARAMS."""
    for league_id in ("00", "10"):
        (variant,) = list(season_variants(_fake_endpoint_year, 2019, league_id))
        assert variant[1]["season_year"] == "2019"


def test_season_year_nullable_is_still_a_season_filter() -> None:
    """drafthistory's spelling must not fall through to "no season".

    _SEASON_PARAMS is matched by EXACT name, so `season_year_nullable` did not
    match `season_year` and the sweep sent league_id alone. Unfiltered,
    drafthistory answers with the whole 1947-2026 history, so the miss does not
    surface as an empty capture — it writes the identical full-history payload
    under every season (the state wehoop-wnba-stats-raw is in today).
    """
    for league_id in ("00", "10"):
        (variant,) = list(season_variants(_fake_endpoint_year_nullable, 2003, league_id))
        assert variant[1]["season_year_nullable"] == "2003", (
            "season_year_nullable dropped -> every season captures the full draft history"
        )


def test_season_string_spelling() -> None:
    assert season_string(2023) == "2023-24"
    assert season_string(1999) == "1999-00"


def test_measure_override_never_touches_other_axes() -> None:
    default = ("Regular Season", "Playoffs")
    got = measure_types_for("nba_stats_leaguedashteamstats", "season_type_all_star", default)
    assert got == default


# -- periods: league- and era-aware window math --------------------------------


def test_nba_window_matches_the_possession_engine_reader() -> None:
    """Drift-guard: the capture window must equal what nba_lineups computes when
    it reads these payloads back. Pinned for regulation + deep OT."""
    assert periods.QUARTER_BOX_RANGE_TYPE == _QUARTER_BOX_RANGE_TYPE
    for period in range(1, 13):
        assert periods.period_start_range(period, 2024, "00") == _period_start_range(period)


def test_wnba_halves_era_boundaries() -> None:
    # Through 2005: two 20-minute halves. Period 2 opens at 1200s, OT at 2400s.
    assert periods.regulation_shape(2005, "10") == (2, 1200)
    assert periods.period_elapsed_seconds(2, 2005, "10") == 1200
    assert periods.period_elapsed_seconds(3, 2005, "10") == 2400  # OT1
    assert periods.period_elapsed_seconds(4, 2005, "10") == 2700  # OT2


def test_wnba_quarters_era_boundaries() -> None:
    # From 2006: four 10-minute quarters. Period 2 opens at 600s, OT at 2400s.
    assert periods.regulation_shape(2006, "10") == (4, 600)
    assert periods.period_elapsed_seconds(2, 2006, "10") == 600
    assert periods.period_elapsed_seconds(5, 2006, "10") == 2400  # OT1
    assert periods.period_elapsed_seconds(6, 2006, "10") == 2700  # OT2


def test_wnba_regulation_total_is_constant_across_the_format_change() -> None:
    """2400s regulation in BOTH eras — the trap: a total check cannot catch a
    mixed-up era, only the period boundaries can."""
    for season in (2005, 2006):
        p, s = periods.regulation_shape(season, "10")
        assert p * s == 2400


def test_period_start_range_is_a_one_second_window() -> None:
    start, end = periods.period_start_range(2, 2006, "10")
    assert (start, end) == ("8400", "8410")


def _wnba_moment(start_range: int) -> int:
    """Real WNBA game time (tenths) at which the endpoint reads ``start_range``:
    the same quarter of a 12-minute-quarter game, with the same time left."""
    if start_range >= 28800:
        return start_range - 4800
    quarter, into = divmod(start_range, 7200)
    return quarter * 6000 + 6000 - (7200 - into)


def test_wnba_answers_come_from_the_twelve_minute_clock() -> None:
    """Real answers to the old windows, against the same games' rotations. They
    list the five on court at the 12-minute-clock moment, not at the tick asked."""
    games = json.loads((_WNBA_PERIOD_BOXES / "games.json").read_text(encoding="utf-8"))
    sides = {}
    for gid, game in games.items():
        for period, box in game["periods"].items():
            asked = periods.period_elapsed_seconds(int(period), periods.season_of(gid, "10"), "10") * 10
            for team in box.values():
                listed = {p["personId"] for p in team["players"]}
                if period == "1":
                    assert not listed  # 12:00 left never happens in a WNBA quarter
                    continue
                if len(listed) != 5:
                    continue
                stints = [s for s in game["stints"] if s[0] == team["teamId"]]
                at = [{pid for _, pid, i, o in stints if i <= t < o} for t in (_wnba_moment(asked), asked)]
                assert at[0] == listed
                assert at[1] != listed
                sides[period] = sides.get(period, 0) + 1
    assert set(sides) == {"2", "3", "4", "5"}


def test_wnba_windows_open_at_the_real_tick() -> None:
    """Read back on that clock, each quarter's window is its own opening tick."""
    for period in range(1, 9):
        start = int(periods.period_start_range(period, 2026, "10")[0])
        assert _wnba_moment(start) == periods.period_elapsed_seconds(period, 2026, "10") * 10, period


def test_wnba_first_half_window_is_unchanged() -> None:
    # 3,205 of 3,206 stored first-half boxes with exactly five zero-minute players list the starters.
    assert periods.period_start_range(1, 2005, "10") == ("0", "10")


def test_corrected_wnba_windows_list_the_five_on_court() -> None:
    """Real answers to the corrected windows, against the stored rotations."""
    from sportsdataverse.nba.nba_lineups import _period_box_oncourt

    games = json.loads((_WNBA_PERIOD_BOXES / "corrected_windows.json").read_text(encoding="utf-8"))
    extras = 0
    for game in games.values():
        for period, on_court in game.get("on_court", {}).items():
            got = _period_box_oncourt(game["periods"][period])
            assert len(got) == 2
            for team, five in on_court.items():
                listed = got[int(team)]
                if period == "5" and len(listed) != 5:  # the caller takes exactly five or nothing
                    assert set(five) < set(listed)
                    extras += 1
                else:
                    assert sorted(listed) == five
    assert extras == 2


def test_old_wnba_windows_give_nobody() -> None:
    """Game 7's stored answers list five players of another moment in periods 3 and 4."""
    from sportsdataverse.nba.nba_lineups import _period_box_oncourt

    games = json.loads((_WNBA_PERIOD_BOXES / "corrected_windows.json").read_text(encoding="utf-8"))
    old = games["1042600307"]["periods"]
    assert [len(old[p]["boxScoreTraditional"]["homeTeam"]["players"]) for p in ("3", "4")] == [5, 5]
    for payload in old.values():
        assert not periods.window_is_corrected(payload, "10")
        assert not any(_period_box_oncourt(payload).values())
    assert periods.window_is_corrected(games["1020600147"]["periods"]["1"], "10")
    assert periods.window_is_corrected(old["3"], "00")  # the NBA windows never changed
    assert not periods.window_is_corrected({}, "10")


def test_live_wnba_period_boxes_ask_for_wnba_windows(monkeypatch) -> None:
    from sportsdataverse.nba import nba_possessions, nba_stats

    asked = []

    def _record(**kwargs):
        asked.append(kwargs["start_range"])
        return {"boxScoreTraditional": {}}

    monkeypatch.setattr(nba_stats, "nba_stats_boxscoretraditionalv3", _record)
    nba_possessions._fetch_box_periods("1022600071", 5, league_id="10", raw_store_dir="", raw_store_readonly=False)
    nba_possessions._fetch_box_periods("0022300001", 5, raw_store_dir="", raw_store_readonly=False)
    assert asked == ["1200", "8400", "15600", "22800", "28800", "0", "7200", "14400", "21600", "28800"]


def test_season_of_league_offsets() -> None:
    assert periods.season_of("0020500469", "00") == 2006  # NBA: END year
    assert periods.season_of("1022600071", "10") == 2026  # WNBA: calendar year
    assert periods.season_of("0029900012", "00") == 2000  # 19xx pivot


def test_periods_in_game_reads_pbp_and_clamps() -> None:
    pbp = {"game": {"actions": [{"period": 1}, {"period": 4}, {"period": "5"}]}}
    assert periods.periods_in_game(pbp) == 5
    assert periods.periods_in_game({"game": {"actions": [{"period": 99}]}}) == periods.MAX_PERIODS
    assert periods.periods_in_game(None) == 0
    assert periods.periods_in_game({"game": {}}) == 0


# -- refill: census + root resolution (offline) --------------------------------


def test_find_empty_maps_the_store_layout(tmp_path) -> None:
    (tmp_path / "leagueleaders" / "1996").mkdir(parents=True)
    (tmp_path / "leagueleaders" / "1996" / "playoffs_pergame.json").write_text("{}")
    (tmp_path / "drafthistory").mkdir()
    (tmp_path / "drafthistory" / "2001.json").write_text("{}")
    ok = tmp_path / "leagueleaders" / "1996" / "regular-season_totals.json"
    ok.write_text(json.dumps({"resultSets": []}))  # a REAL empty answer — must survive
    empty = refill.find_empty(tmp_path)
    assert empty[1996] == {("leagueleaders", "playoffs_pergame")}
    assert empty[2001] == {("drafthistory", None)}


def test_refill_finds_and_replaces_compressed_empty_captures(tmp_path, monkeypatch) -> None:
    """A ``.json.gz`` holding ``{}`` is as empty as a plain one; a real small answer and a damaged file are left alone."""
    season = tmp_path / "leagueleaders" / "2026"
    season.mkdir(parents=True)
    again, gone = season / "again.json.gz", season / "gone.json.gz"
    again.write_bytes(gzip.compress(b"{}"))
    gone.write_bytes(gzip.compress(b"{}"))
    (season / "real.json.gz").write_bytes(gzip.compress(b'{"resultSets": []}'))
    (season / "real.json").write_text("{}")  # never read beside its .gz, so not a gap
    (season / "damaged.json.gz").write_bytes(gzip.compress(b"{}")[:12])
    assert refill.find_empty(tmp_path) == {2026: {("leagueleaders", "again"), ("leagueleaders", "gone")}}

    payload = {"resultSets": [{"name": "LeagueLeaders", "headers": ["X"], "rowSet": [[1]]}]}
    stats = SimpleNamespace(nba_stats_leagueleaders=lambda variant, **_k: payload if variant == "again" else {})
    monkeypatch.setattr(
        refill, "plan_season", lambda *_a: iter([("leagueleaders", v, {"variant": v}) for v in ("again", "gone")])
    )
    monkeypatch.setattr(refill, "load_proxies", lambda: [])
    monkeypatch.setattr(refill.importlib, "import_module", lambda _name: stats)
    assert refill.main(league_config.NBA, ["--allow-direct"], default_root=tmp_path) == 0
    assert json.loads(gzip.decompress(again.read_bytes())) == payload
    assert not gone.exists(), "still empty: no file, so the next sweep asks again"
    assert sorted(f.name for f in season.iterdir()) == ["again.json.gz", "damaged.json.gz", "real.json", "real.json.gz"]


def test_store_root_env_override(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv(league_config.NBA.store_env, str(tmp_path))
    assert refill.store_root(league_config.NBA, tmp_path / "unused") == tmp_path
    monkeypatch.delenv(league_config.NBA.store_env)
    assert refill.store_root(league_config.NBA, tmp_path / "d") == tmp_path / "d"


def test_refill_asks_the_api_for_the_dir_year_minus_the_store_offset(tmp_path, monkeypatch) -> None:
    """NBA dir 2026 holds 2025-26, so its refetch must ask the API for 2025 -- asking
    for 2026 would refill 2026-27 into the 2025-26 directory."""
    target = tmp_path / "leagueleaders" / "2026" / "playoffs_pergame.json"
    target.parent.mkdir(parents=True)
    target.write_text("{}")
    asked: list[int] = []

    def plan(season, *_a):
        asked.append(season)
        return iter([("leagueleaders", "playoffs_pergame", {"season": str(season)})])

    payload = {"resultSets": [{"name": "LeagueLeaders", "headers": ["X"], "rowSet": [[1]]}]}
    stats = SimpleNamespace(nba_stats_leagueleaders=lambda **_k: payload)
    monkeypatch.setattr(refill, "plan_season", plan)
    monkeypatch.setattr(refill, "load_proxies", lambda: [])
    monkeypatch.setattr(refill.importlib, "import_module", lambda _name: stats)
    assert refill.main(league_config.NBA, ["--allow-direct"], default_root=tmp_path) == 0
    assert asked == [2025]
    assert json.loads(target.read_text()) == payload


def test_refill_check_mode_is_offline(tmp_path, capsys) -> None:
    (tmp_path / "leagueleaders" / "1996").mkdir(parents=True)
    (tmp_path / "leagueleaders" / "1996" / "playoffs_pergame.json").write_text("{}")
    rc = refill.main(league_config.NBA, ["--check"], default_root=tmp_path)
    assert rc == 0
    out = capsys.readouterr().out
    assert "1 contentless payloads" in out


def test_refill_plan_executes_only_gaps_and_never_replaces_a_recovered_capture(tmp_path, monkeypatch):
    captures = Path(__file__).resolve().parents[1] / "fixtures/wnba_stats/endpoints"
    files = ("leaguegamelog", "leaguedashteamstats")
    plan = [(name, "regular-season", {"season": "2023"}) for name in files]
    monkeypatch.setattr(refill, "plan_season", lambda *_: iter(plan))
    root = tmp_path / "archive"
    answers = {}
    for endpoint, variant, _ in plan:
        p = refill.payload_path(root, endpoint, 2023, variant)
        p.parent.mkdir(parents=True)
        answers[endpoint] = json.loads((captures / f"{endpoint}.json").read_bytes())
        p.write_bytes(b"{}")

    work = refill._refill_plan(root, league_config.WNBA, SimpleNamespace(), refill.find_empty(root))
    assert [r.endpoint for r in work] == list(files)
    seen = []

    def fetch(endpoint, kwargs):
        seen.append(endpoint)
        return answers[endpoint]

    refill._execute(work, fetch)
    assert seen == list(files)
    assert not refill.find_empty(root)
    assert all(json.loads(r.path.read_bytes()) == answers[r.endpoint] for r in work)
    refill._execute(work, fetch)
    assert seen == list(files)
