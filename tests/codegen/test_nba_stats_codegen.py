import importlib
from pathlib import Path

import pytest
import yaml


def test_nba_stats_module_imports_and_has_workhorse():
    mod = importlib.import_module("sportsdataverse.nba.nba_stats")
    assert hasattr(mod, "nba_stats_leaguedashplayerstats")
    assert hasattr(mod, "nba_stats_playercareerstats")
    assert hasattr(mod, "nba_stats_playbyplayv3")
    # endpoints resolved live by the capture sweep (commonallplayers) and ones
    # materialized from the hoopR-only param list (teamdashboardbyclutch) are included
    assert hasattr(mod, "nba_stats_commonallplayers")
    assert hasattr(mod, "nba_stats_teamdashboardbyclutch")
    # capture-confirmed-live endpoints ship even when a source marks them
    # deprecated (2026-08-23 probe sweep): scoreboardv2 probed live on both
    # hosts; boxscoretraditionalv2 is sweep-live under nba_api's v3-preference
    assert hasattr(mod, "nba_stats_scoreboardv2")
    assert hasattr(mod, "nba_stats_boxscoretraditionalv2")
    # endpoints the probes confirmed dead stay excluded: playercareerbycollege
    # 500s on both hosts; the v1 scoreboard returns an HTML page
    assert not hasattr(mod, "nba_stats_playercareerbycollege")
    assert not hasattr(mod, "nba_stats_scoreboard")
    # drafthistory joined at 113: LeagueID=00 was mis-marked "barren" in the
    # catalog, so it had never been generated for the NBA side.
    assert hasattr(mod, "nba_stats_drafthistory")
    # video endpoints joined at 128: the 2026-08 capture sweep's shape detector
    # misread their dict resultSets envelope ({Meta:{videoUrls},playlist}) as dead;
    # a 2026-08-26 re-probe confirmed all three live on stats.nba.com.
    assert hasattr(mod, "nba_stats_videodetailsasset")
    assert hasattr(mod, "nba_stats_videoevents")
    assert hasattr(mod, "nba_stats_videoeventsasset")
    # videodetails (no "asset") is genuinely dead (500-empty) and stays excluded
    assert not hasattr(mod, "nba_stats_videodetails")
    # the six nba.com "Inside the Game" endpoints joined at 134 (2026-12-07)
    assert hasattr(mod, "nba_stats_dunkscoreleaders")
    # the NBA Cup standings joined at 135 (2026-12-22)
    assert hasattr(mod, "nba_stats_iststandings")
    # a player's remaining schedule joined at 136 (2026-12-24): the sweep's sample was an off-season call with no rows
    assert hasattr(mod, "nba_stats_playernextngames")
    assert len(mod.__all__) == 136  # live or capture-confirmed-live stats endpoints


def test_wnba_stats_module_imports():
    mod = importlib.import_module("sportsdataverse.wnba.wnba_stats")
    assert hasattr(mod, "wnba_stats_leaguedashplayerstats")
    assert hasattr(mod, "wnba_stats_playbyplayv3")
    # capture-live overrides wehoop's client-side deprecate_stop opinion
    assert hasattr(mod, "wnba_stats_hustlestatsboxscore")
    # probe-dead on stats.wnba.com (2026-08-23): 500s with wehoop's own defaults
    assert not hasattr(mod, "wnba_stats_teamhistoricalleaders")
    assert not hasattr(mod, "wnba_stats_playercareerbycollege")
    # shot quality and gravity joined at 113 (2025 onward); the other four Inside the Game endpoints 500 here
    assert hasattr(mod, "wnba_stats_gravityleaders")
    assert not hasattr(mod, "wnba_stats_handlescore")
    assert len(mod.__all__) == 113  # live or capture-confirmed-live stats endpoints


def _endpoints(stem: str) -> dict:
    path = Path(__file__).resolve().parents[2] / "tools" / "codegen" / "endpoints" / f"{stem}.yaml"
    return {e["path"].split("/")[-1]: e for e in yaml.safe_load(path.read_text(encoding="utf-8"))["endpoints"]}


def _query_keys(endpoint: dict) -> set[str]:
    return {p.get("query_key", p["name"]) for p in endpoint["extra_params"]}


@pytest.mark.parametrize("stem", ["nba_stats", "wnba_stats", "nbagl_stats"])
def test_game_logs_send_the_opponent_key_the_server_reads(stem):
    # Probed 2026-12-24 on the NBA: OppTeamID returned every row (922 player games, 904 team games), OpponentTeamID
    # 38 and 30. The WNBA and G League do the same: 6,587 player games against 441, and 10,550 against 329.
    for slug in ("playergamelogs", "teamgamelogs"):
        keys = _query_keys(_endpoints(stem)[slug])
        assert "OpponentTeamID" in keys
        assert "OppTeamID" not in keys


def test_the_nba_cup_filter_is_nba_only():
    # ISTRound filters on stats.nba.com for LeagueID=00; the WNBA host answered it with no teams (2026-12-24).
    nba = {name for name, e in _endpoints("nba_stats").items() if "ISTRound" in _query_keys(e)}
    # Asked with and without it on 2026-12-24: the rows changed on 41 endpoints and stayed the same on these.
    assert len(nba) == 41
    assert not nba & {f"playerdashboardby{s}" for s in ("clutch", "gamesplits", "lastngames", "teamperformance")}
    assert "playerdashptshotdefend" not in nba  # HTTP 500 with the filter
    for stem in ("wnba_stats", "nbagl_stats"):
        assert not [name for name, e in _endpoints(stem).items() if "ISTRound" in _query_keys(e)]


@pytest.mark.parametrize(("stem", "count"), [("nba_stats", 13), ("wnba_stats", 4)])
def test_generated_season_parameters_keep_the_published_wire_defaults(stem, count):
    """Descriptions should never overwrite the default sent to the server."""
    from tools.codegen import gen_nba_stats as gen

    cfg = gen.STEMS[stem]
    committed = _endpoints(stem)
    checked = 0
    for ep in gen._stats_eps(cfg["league_id"]):
        slug = ep["slug"]
        if slug not in gen._ITG_DOCS[stem]:
            continue
        published = committed[slug]
        actual = gen._endpoint_entry(ep, stem, cfg["default_league"], published["parser"], gen.parsed_sets(stem, slug))
        expected = {p["query_key"]: p for p in published["extra_params"]}
        for param in actual["extra_params"]:
            name = param["query_key"]
            if name in ("Season", "SeasonType"):
                assert param == expected[name], (stem, slug, name)
                checked += 1
    assert checked == count
