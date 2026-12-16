"""The ESPN wrappers recorded as dead on 2026-10-07, re-probed with real ids on 2026-12-15.

Each fixed wrapper is replayed on its 2026-12-15 capture (``tests/fixtures/espn/README.md``): the URL it
requests is the route ESPN links (the ``$ref`` of the parent document), and the frame matches the capture
and the columns the generated docs promise. The routes that stay dead warn ``DeprecationWarning``.
"""

from __future__ import annotations

import importlib
import json
import warnings
from pathlib import Path

import pytest
import yaml

from tools.codegen import generate, spec

_FX = Path(__file__).resolve().parents[1] / "fixtures" / "espn"
_SCHEMAS = generate.ROOT / "tools" / "codegen" / "schemas"
_LEAGUES = {lg.prefix: lg for lg in spec.load_leagues(generate.ENDPOINTS / "leagues.yaml").leagues}
_CORE = "https://sports.core.api.espn.com/v2/sports"
_WEB = "https://site.web.api.espn.com/apis/common/v3/sports"
_SEEN: dict = {}


def _capture(stem: str) -> dict:
    return json.loads((_FX / f"{stem}.json").read_text(encoding="utf-8"))


def _module(prefix: str):
    lg = _LEAGUES[prefix]
    pkg = f"sportsdataverse.{lg.group}.{prefix}" if lg.group else f"sportsdataverse.{prefix}"
    return importlib.import_module(f"{pkg}.{prefix}_espn_ext")


def _call(monkeypatch, prefix: str, fn_name: str, payload: dict, **kwargs):
    """Call the wrapper against a stub ``_get``; return (requested url, parsed result)."""
    mod = _module(prefix)
    _SEEN.clear()

    def fake_get(url, params=None, **_kw):
        _SEEN.update(url=url, params=dict(params or {}))
        return payload

    monkeypatch.setattr(mod, "_get", fake_get)
    return _SEEN, getattr(mod, fn_name)(**kwargs)


def _columns(schema: str, section: str | None = None) -> list:
    doc = yaml.safe_load((_SCHEMAS / f"{schema}.yaml").read_text(encoding="utf-8"))
    assert "unverified" not in doc, schema
    if section is None:
        return [c["name"] for c in doc["columns"]]
    (frame,) = [f for f in doc["frames"] if f["section"] == section]
    return [c["name"] for c in frame["columns"]]


def test_game_team_record_reads_the_records_route(monkeypatch):
    payload = _capture("event_competitor_record_nba")
    seen, frame = _call(monkeypatch, "nba", "espn_nba_game_team_record", payload, event_id=401937107, team_id=30)
    assert (
        seen["url"] == f"{_CORE}/basketball/leagues/nba/events/401937107/competitions/401937107/competitors/30/records"
    )
    assert frame["name"].to_list() == [item["name"] for item in payload["items"]]
    assert frame.columns == _columns("event_competitor_record")


def test_game_propbets_reads_one_books_props(monkeypatch):
    payload = _capture("event_propbets_nfl")
    seen, frame = _call(monkeypatch, "nfl", "espn_nfl_game_propbets", payload, event_id=401873133, provider_id=100)
    assert seen["url"] == f"{_CORE}/football/leagues/nfl/events/401873133/competitions/401873133/odds/100/propBets"
    assert seen["params"] == {"limit": 500}  # ESPN pages at 25 without a limit
    assert frame.height == payload["count"] == len(payload["items"]) > 0
    assert frame.columns == _columns("event_propbets")


def test_game_leaders_parses_the_categories(monkeypatch):
    payload = _capture("event_leaders_nfl")
    seen, frame = _call(monkeypatch, "nfl", "espn_nfl_game_leaders", payload, event_id=401873098)
    assert seen["url"] == f"{_CORE}/football/leagues/nfl/events/401873098/competitions/401873098/leaders"
    assert frame.height == sum(len(c["leaders"]) for c in payload["categories"]) > 0
    assert set(frame["category_name"].to_list()) == {c["name"] for c in payload["categories"] if c["leaders"]}
    assert frame.columns == _columns("event_leaders")


def test_coach_season_reads_the_season_coach_route(monkeypatch):
    payload = _capture("coach_season_nba")
    seen, frame = _call(monkeypatch, "nba", "espn_nba_coach_season", payload, coach_id=52120, season=2027)
    assert seen["url"] == f"{_CORE}/basketball/leagues/nba/seasons/2027/coaches/52120"
    assert frame["id"].cast(str).to_list() == [str(payload["id"])]
    assert frame.columns == _columns("coach_season")


def test_player_awards_fetches_every_award(monkeypatch):
    payload = _capture("athlete_awards_nba")
    seen, frame = _call(monkeypatch, "nba", "espn_nba_player_awards", payload, athlete_id=1966)
    assert seen["params"] == {"limit": 500}
    assert frame.height == payload["count"] == len(payload["items"]) > 25  # more than ESPN's default page
    assert frame.columns == _columns("athlete_awards")


def test_league_calendar_lists_every_game_day(monkeypatch):
    payload = _capture("league_calendar_nba")
    seen, out = _call(monkeypatch, "nba", "espn_nba_league_calendar", payload)
    assert seen["url"] == f"{_CORE}/basketball/leagues/nba/calendar/ondays"
    assert out["dates"]["date"].to_list() == payload["eventDate"]["dates"]
    assert out["dates"]["calendar_type"].unique().to_list() == ["ondays"]
    # the NBA lists season types without weeks: one row each, week columns null
    assert out["sections"]["section_label"].to_list() == [s["label"] for s in payload["sections"]]
    assert out["sections"]["week"].null_count() == out["sections"].height
    for section, frame in out.items():
        assert frame.columns == _columns("league_calendar", section)
    seen, _ = _call(monkeypatch, "nba", "espn_nba_league_calendar", payload, calendar_type="offdays")
    assert seen["url"] == f"{_CORE}/basketball/leagues/nba/calendar/offdays"


def test_league_calendar_keeps_footballs_week_labels_and_ranges(monkeypatch):
    """What the deprecated Site v2 calendar gave football users: each week's label, start and end."""
    payload = _capture("league_calendar_nfl")
    _, out = _call(monkeypatch, "nfl", "espn_nfl_league_calendar", payload)
    weeks = out["sections"].filter(out["sections"]["week"].is_not_null())
    expected = [
        (s["label"], w["label"], w["startDate"], w["endDate"])
        for s in payload["sections"]
        for w in s.get("entries") or []
    ]
    assert weeks.select("section_label", "week_label", "week_start_date", "week_end_date").rows() == expected
    assert len(expected) > 20  # preseason, 18 regular-season weeks, postseason
    regular = weeks.filter(weeks["section_label"] == "Regular Season")
    assert regular["season_type"].unique().to_list() == [2]
    assert regular["week"].to_list() == list(range(1, regular.height + 1))
    assert out["sections"]["season"].unique().to_list() == [2026]


def test_league_calendar_parser_gives_documented_columns_when_empty():
    from sportsdataverse._common_espn_parsers import parse_league_calendar

    out = parse_league_calendar({"eventDate": {"dates": []}})
    for section, frame in out.items():
        assert frame.height == 0
        assert frame.columns == _columns("league_calendar", section)


def test_season_draft_rounds_gives_one_row_per_pick(monkeypatch):
    payload = _capture("season_draft_rounds_nba")
    seen, frame = _call(monkeypatch, "nba", "espn_nba_season_draft_rounds", payload, season=2026)
    assert seen["url"] == f"{_CORE}/basketball/leagues/nba/seasons/2026/draft/rounds"
    assert frame.height == sum(len(r["picks"]) for r in payload["items"]) > 0
    assert frame["round_number"].unique().sort().to_list() == [r["number"] for r in payload["items"]]
    assert frame.columns == _columns("season_draft_rounds")


def test_season_draft_rounds_keeps_its_columns_when_espn_lists_no_rounds(monkeypatch):
    """College leagues, MLB and the NHL answer zero rounds (MLB 2026: count 0, captured 2026-12-15)."""
    payload = _capture("season_draft_rounds_mlb")
    assert payload["count"] == 0
    _, frame = _call(monkeypatch, "mlb", "espn_mlb_season_draft_rounds", payload, season=2026)
    full = _call(monkeypatch, "nba", "espn_nba_season_draft_rounds", _capture("season_draft_rounds_nba"), season=2026)[
        1
    ]
    assert frame.height == 0
    assert frame.schema == full.schema
    assert frame.columns == _columns("season_draft_rounds")


@pytest.mark.parametrize(("prefix", "slug", "group"), [("nfl", "nfl", 9), ("cfb", "college-football", 80)])
def test_season_qbr_defaults_to_a_group(monkeypatch, prefix, slug, group):
    payload = _capture("season_qbr_nfl")
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)  # a whole page (pageCount 1) stays silent
        seen, frame = _call(monkeypatch, prefix, f"espn_{prefix}_season_qbr", payload, season=2025)
    assert seen["url"] == f"{_CORE}/football/leagues/{slug}/seasons/2025/types/2/groups/{group}/qbr/0"
    assert frame["athlete_id"].n_unique() == payload["count"] == len(payload["items"])
    assert frame.filter(frame["stat_name"] == "qbr").height == payload["count"]
    assert frame.columns == _columns("season_qbr")


def test_season_qbr_group_default_is_set_only_for_nfl_and_cfb():
    """``league_defaults`` reaches only nfl / cfb: the endpoint's own default stays None (no group segment), so a
    football league added later (cfl, ufl and xfl carry no football scope today) requests the bare route."""
    cfg = spec.load_leagues(generate.ENDPOINTS / "leagues.yaml")
    params = spec.load_parameters(generate.ENDPOINTS / "parameters.yaml")
    apis = [spec.load_espn_api(generate.ENDPOINTS / f"{a}.yaml", params) for a in generate.ESPN_APIS]
    (ep,) = [e for a in apis for e in a.endpoints if e.short == "season_qbr"]
    assert next(p for p in ep.path_params if p.python_name == "group_id").default is None
    defaults = {}
    for lg in cfg.leagues:
        for v in generate._espn_league_views(lg, apis, cfg.hosts):
            if v.short == "season_qbr":
                defaults[lg.prefix] = next(p for p in v.path_params if p.python_name == "group_id").default
    assert defaults == {"nfl": 9, "cfb": 80}
    for prefix in ("cfl", "ufl", "xfl"):
        assert not hasattr(_module(prefix), f"espn_{prefix}_season_qbr")


def test_season_qbr_week_parses_one_row_per_passer_and_stat(monkeypatch):
    payload = _capture("season_qbr_week_nfl")
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)  # a whole page (pageCount 1) stays silent
        seen, frame = _call(monkeypatch, "nfl", "espn_nfl_season_qbr_week", payload, season=2024, week=1)
    assert seen["url"] == f"{_CORE}/football/leagues/nfl/seasons/2024/types/2/weeks/1/qbr/0"
    assert seen["params"] == {"limit": 500}
    assert frame["athlete_id"].n_unique() == payload["count"] == len(payload["items"])
    assert frame.filter(frame["stat_name"] == "qbr").height == payload["count"]
    assert frame.columns == _columns("season_qbr_week")


def test_season_qbr_warns_on_a_short_page():
    from sportsdataverse._common_espn_parsers import parse_season_qbr

    page = dict(_capture("season_qbr_nfl"), pageCount=2, pageIndex=1)
    with pytest.warns(UserWarning, match="page 1 of 2") as caught:
        parse_season_qbr(page)
    assert caught[0].filename == __file__  # stacklevel reaches the caller, past the parser's wrapper


def test_player_vs_player_reads_a_batter_pitcher_split(monkeypatch):
    payload = _capture("athlete_vs_athlete_mlb")
    seen, frame = _call(monkeypatch, "mlb", "espn_mlb_player_vs_player", payload, athlete_id=39832, opp_id=32081)
    assert seen["url"] == f"{_CORE}/baseball/leagues/mlb/athletes/39832/vsathlete/32081"
    assert frame.height == sum(len(c["stats"]) for c in payload["splits"]["categories"]) > 0
    assert set(frame["opposing_athlete_id"].to_list()) == {32081}
    assert frame.columns == _columns("athlete_vs_athlete")


def test_player_bio_returns_team_history_and_awards(monkeypatch):
    payload = _capture("athlete_bio_nba")
    seen, out = _call(monkeypatch, "nba", "espn_nba_player_bio", payload, athlete_id=1966)
    assert seen["url"] == f"{_WEB}/basketball/nba/athletes/1966/bio"
    assert out["team_history"]["display_name"].to_list() == [t["displayName"] for t in payload["teamHistory"]]
    assert out["awards"]["name"].to_list() == [a["name"] for a in payload["awards"]]
    for section, frame in out.items():
        assert frame.columns == _columns("athlete_bio", section)
    # ESPN omits ``awards`` for an athlete with none: the frame keeps its columns
    no_awards = {k: v for k, v in payload.items() if k != "awards"}
    _, out = _call(monkeypatch, "nba", "espn_nba_player_bio", no_awards, athlete_id=1966)
    assert out["awards"].height == 0
    assert out["awards"].columns == _columns("athlete_bio", "awards")


@pytest.mark.parametrize(
    ("fn", "kwargs"),
    [
        ("espn_nba_calendar_site", {}),
        ("espn_nba_season_draft_round_picks", {"season": 2026, "round_num": 1}),
        ("espn_nba_game_scoringplays", {"event_id": 401937107}),
        ("espn_nba_player_notes", {"athlete_id": 1966}),
        ("espn_nba_player_records", {"athlete_id": 1966}),
        ("espn_nba_league_notes", {}),
        ("espn_nba_season_freeagents", {"season": 2027}),
        ("espn_nba_player_info", {"athlete_id": 1966}),
    ],
)
def test_dead_routes_warn_before_they_request(monkeypatch, fn, kwargs):
    """The repo's deprecation policy (spec.Endpoint.deprecated): warn, then still request. The warning comes first,
    so a caller sees it even when the dead route then raises."""
    mod = _module("nba")

    def requested(*_a, **_kw):
        raise RuntimeError("requested")

    monkeypatch.setattr(mod, "_get", requested)
    with (
        pytest.warns(DeprecationWarning, match=rf"{fn} is deprecated and will be removed in 0\.4\.0.*2026-12-15"),
        pytest.raises(RuntimeError, match="requested"),
    ):
        getattr(mod, fn)(return_parsed=False, **kwargs)
