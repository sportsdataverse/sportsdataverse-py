"""Offline tests for the sdv CLI (sportsdataverse.cli)."""

from __future__ import annotations

import json

import pytest

from sportsdataverse.cli import _build_parser, main

# ---------------------------------------------------------------------------
# Parser shape
# ---------------------------------------------------------------------------


def test_parser_has_all_subcommands():
    parser = _build_parser()
    # Probe the subparsers action — argparse doesn't expose them directly,
    # but we can test via help text
    help_text = parser.format_help()
    for sub in ("find-team", "find-athlete", "find-event", "list-functions", "function-count", "cache"):
        assert sub in help_text, f"subcommand {sub!r} missing from help"


def test_parser_requires_a_subcommand():
    parser = _build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args([])


@pytest.mark.parametrize(
    "subcommand",
    [
        "find-team",
        "find-athlete",
        "find-event",
    ],
)
def test_find_subcommands_require_league(subcommand):
    """--league is required on every find-* subcommand so the CLI never
    silently picks one."""
    parser = _build_parser()
    with pytest.raises(SystemExit):
        # Missing --league
        parser.parse_args([subcommand, "name"])


# ---------------------------------------------------------------------------
# Handlers (mocked so we don't hit the network)
# ---------------------------------------------------------------------------


def test_function_count_default_prints_aligned_table(capsys):
    """Default (non-JSON) output should be a two-column aligned table."""
    exit_code = main(["function-count"])
    assert exit_code == 0
    out = capsys.readouterr().out
    # Each league line is "  LEAGUE  COUNT"
    for league in ("nba", "wnba", "mbb", "wbb", "cfb", "nfl", "mlb", "nhl"):
        assert league in out


def test_function_count_header_preserves_the_discovered_rows(capsys):
    from sportsdataverse.cli import _print_two_col

    assert main(["--json", "function-count"]) == 0
    counts = json.loads(capsys.readouterr().out)
    rows = [(league, str(count)) for league, count in counts.items()]
    _print_two_col(rows, header=("League", "Functions"))
    lines = capsys.readouterr().out.splitlines()
    assert [tuple(line.split()) for line in lines] == [("League", "Functions"), *rows]
    assert len({len(line) for line in lines}) == 1
    assert len(rows) == len(counts)


def test_function_count_with_league_flag_prints_int(capsys):
    exit_code = main(["function-count", "--league", "mlb"])
    assert exit_code == 0
    out = capsys.readouterr().out.strip()
    # Single integer line
    assert out.isdigit()
    assert int(out) > 100


def test_function_count_json_emits_dict(capsys):
    exit_code = main(["--json", "function-count"])
    assert exit_code == 0
    out = capsys.readouterr().out
    payload = json.loads(out)
    assert isinstance(payload, dict)
    core = {"nba", "wnba", "mbb", "wbb", "cfb", "nfl", "mlb", "nhl"}
    assert core <= set(payload)


def test_list_functions_with_search_filters(capsys):
    exit_code = main(["list-functions", "--league", "mlb", "--search", "statcast"])
    assert exit_code == 0
    out = capsys.readouterr().out
    # Every printed line should contain 'statcast'
    lines = [line for line in out.strip().splitlines() if line.strip()]
    assert all("statcast" in line.lower() for line in lines)
    assert "statcast_search" in out


def test_list_functions_parsers_only_filters_to_parse_prefix(capsys):
    exit_code = main(["list-functions", "--league", "mlb", "--parsers-only"])
    assert exit_code == 0
    out = capsys.readouterr().out
    lines = [line for line in out.strip().splitlines() if line.strip()]
    assert all(line.startswith("parse_") for line in lines)


def test_list_functions_parsers_only_and_wrappers_only_are_mutex(capsys):
    """argparse mutual-exclusion should reject the combo."""
    parser = _build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["list-functions", "--parsers-only", "--wrappers-only"])


# ---------------------------------------------------------------------------
# find-team / find-athlete / find-event (mocked endpoints)
# ---------------------------------------------------------------------------


@pytest.fixture
def fake_nba_lookup(monkeypatch):
    """Replace the generated wrappers' HTTP sink with deterministic data."""
    teams_site = {
        "sports": [
            {
                "leagues": [
                    {
                        "teams": [
                            {
                                "team": {
                                    "id": "13",
                                    "displayName": "Los Angeles Lakers",
                                    "location": "Los Angeles",
                                    "abbreviation": "LAL",
                                    "name": "Lakers",
                                    "shortDisplayName": "Lakers",
                                },
                            },
                        ],
                    },
                ],
            },
        ],
    }
    scoreboard = {
        "events": [
            {
                "id": "401585607",
                "name": "Dallas Mavericks at Boston Celtics",
                "competitions": [
                    {
                        "competitors": [
                            {"homeAway": "home", "team": {"displayName": "Boston Celtics", "abbreviation": "BOS"}},
                            {"homeAway": "away", "team": {"displayName": "Dallas Mavericks", "abbreviation": "DAL"}},
                        ],
                    },
                ],
            },
        ],
    }

    def fake_get(url):
        if "/teams" in url and "/roster" not in url:
            return teams_site
        if "/scoreboard" in url:
            return scoreboard
        return {}

    class _Resp:
        def __init__(self, payload):
            self._payload = payload

        def json(self):
            return self._payload

    def fake_download(url, params=None, **kw):
        return _Resp(fake_get(url))

    # find.py calls the generated espn_*_teams_site / _scoreboard wrappers, which
    # import _get from _codegen_runtime -> patch _codegen_runtime.download.
    import sportsdataverse._codegen_runtime as rt

    monkeypatch.setattr(rt, "download", fake_download)
    from sportsdataverse.find import clear_team_cache

    clear_team_cache()
    yield
    clear_team_cache()


def test_cli_find_team_pretty_output(fake_nba_lookup, capsys):
    exit_code = main(["find-team", "lakers", "--league", "nba"])
    assert exit_code == 0
    out = capsys.readouterr().out
    assert "id: 13" in out
    assert "Lakers" in out


def test_cli_find_team_json_output(fake_nba_lookup, capsys):
    exit_code = main(["--json", "find-team", "lakers", "--league", "nba"])
    assert exit_code == 0
    out = capsys.readouterr().out
    payload = json.loads(out)
    assert payload["id"] == "13"
    assert payload["abbreviation"] == "LAL"


def test_cli_find_team_no_match_exits_with_code_1(fake_nba_lookup, capsys):
    exit_code = main(["find-team", "ZZZZZ", "--league", "nba"])
    assert exit_code == 1
    out = capsys.readouterr().out
    assert "(no match)" in out


def test_cli_find_event_with_home_filter(fake_nba_lookup, capsys):
    exit_code = main(
        [
            "--json",
            "find-event",
            "2024-06-17",
            "--league",
            "nba",
            "--home",
            "Boston",
        ],
    )
    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["id"] == "401585607"


@pytest.mark.parametrize(("status", "error"), [(403, "AssetFetchError"), (404, "NoDataError")])
def test_cli_fetch_errors_print_sdv_message_and_exit_2(monkeypatch, capsys, status, error):
    """C-L57: a failed or empty fetch is ``sdv: <msg>`` on stderr and exit 2, not a traceback."""
    import sportsdataverse._codegen_runtime as rt
    from sportsdataverse.find import clear_team_cache

    class _Resp:
        status_code = status
        text = "Forbidden"

        def json(self):
            raise ValueError("not json")

    monkeypatch.setattr(rt, "download", lambda url, params=None, **kw: _Resp())
    clear_team_cache()
    try:
        exit_code = main(["find-team", "lakers", "--league", "nba"])
    finally:
        clear_team_cache()
    err = capsys.readouterr().err
    assert exit_code == 2, error
    assert err.startswith("sdv: ") and f"HTTP {status}" in err and "Traceback" not in err


# ---------------------------------------------------------------------------
# cache subcommand
# ---------------------------------------------------------------------------


def test_cli_cache_mode_get_returns_current(capsys):
    from sportsdataverse import cache as cache_mod

    cache_mod.set_cache_mode("off")
    exit_code = main(["cache", "mode"])
    assert exit_code == 0
    assert capsys.readouterr().out.strip() == "off"


def test_cli_cache_mode_set_and_get_roundtrip(capsys):
    from sportsdataverse import cache as cache_mod

    try:
        exit_code = main(["cache", "mode", "--set", "memory"])
        assert exit_code == 0
        assert cache_mod.get_cache_mode() == "memory"
        capsys.readouterr()  # discard
        main(["cache", "mode"])
        assert capsys.readouterr().out.strip() == "memory"
    finally:
        cache_mod.set_cache_mode("off")


def test_cli_cache_stats_shows_entries(capsys):
    from sportsdataverse import cache as cache_mod

    try:
        cache_mod.set_cache_mode("memory")
        cache_mod._MEMORY_CACHE.clear()
        cache_mod.cache_set("https://x.example/a", None, {"v": 1})
        capsys.readouterr()  # drain
        exit_code = main(["cache", "stats"])
        assert exit_code == 0
        out = capsys.readouterr().out
        assert "mode: memory" in out
        assert "entries: 1" in out
    finally:
        cache_mod._MEMORY_CACHE.clear()
        cache_mod.set_cache_mode("off")


def test_cli_cache_clear_drops_entries(capsys):
    from sportsdataverse import cache as cache_mod

    try:
        cache_mod.set_cache_mode("memory")
        cache_mod._MEMORY_CACHE.clear()
        for i in range(3):
            cache_mod.cache_set(f"https://x.example/{i}", None, {"i": i})
        capsys.readouterr()  # drain
        exit_code = main(["cache", "clear"])
        assert exit_code == 0
        assert "cleared 3 entries" in capsys.readouterr().out
        assert cache_mod.cache_stats()["entries"] == 0
    finally:
        cache_mod._MEMORY_CACHE.clear()
        cache_mod.set_cache_mode("off")


def test_card_uses_first_valid_clubhouse_from_espn_capture():
    import json
    from pathlib import Path

    from sdv_cli.render import _link

    source = Path(__file__).parent / "fixtures/espn/teams_nba.json"
    teams = json.loads(source.read_bytes())["sports"][0]["leagues"][0]["teams"]
    for row in teams:
        team = row["team"]
        target = next(link for link in team["links"] if "clubhouse" in link["rel"])
        assert _link(team, "clubhouse") == target["href"]
        bad = [None, dict(target, href=team), dict(target, href="  "), dict(target, rel="clubhouse-extra")]
        assert _link({"links": len(teams)}, "clubhouse") is None
        assert _link({"logos": [None, *team["logos"]]}) == team["logos"][0]["href"]
        assert _link({"links": bad}, "clubhouse") is None
        assert _link({"links": bad + [dict(target, rel="clubhouse")]}, "clubhouse") == target["href"]


@pytest.mark.parametrize("invalid", [None, True, "0", 3])
def test_dispatch_rejects_invalid_handler_exit_code(monkeypatch, capsys, invalid):
    from sportsdataverse import cli

    monkeypatch.setattr(cli, "cmd_function_count", lambda args: invalid)
    assert main(["function-count"]) == 2
    assert "sdv: Command returned an invalid exit code" in capsys.readouterr().err
