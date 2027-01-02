"""Team-history, coach, report and NET/RPI pages: what is stored, what is refused, and how new paths are found."""

from __future__ import annotations

import re
from types import SimpleNamespace

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.mbb.mbb_ncaa_fetch import _PageServerError, cached_path
from sportsdataverse.scrape.ncaa import pages as P
from sportsdataverse.scrape.ncaa.capture import _drop_cached

_NIT = "selection_rankings/nitty_gritties"
_INDEX_2026 = "selection_rankings/season_divisions/18703/nitty_gritties"  # MBB 2025-26 in the bundled id table
_RANKINGS = "rankings?academic_year=2026&division=1&sport_code=MBB"
_FBS = "rankings?academic_year=2026&division=11&sport_code=MFB"
_LIST = "rankings/national_ranking?academic_year=2026.0&division=1.0&ranking_period=166.0&sport_code=MBB&stat_seq=168.0"
_STATS = "teams/605989/season_to_date_stats"
_PASSING = f"{_STATS}?year_stat_category_id=15769"
_TEAM_LIST = "team/inst_team_list?academic_year=2026&conf_id=-1&division=2&sport_code=MBB"
_DII_INDEX = "selection_rankings/season_divisions/18705/nitty_gritties"  # MBB D-II 2025-26
_FILLER = "<!-- site chrome -->" * 600
#: What tells the kinds apart, copied from a real page of each (2026-12-21/22); ``{0}`` is the path's first group. The
#: team sheet's line is rebuilt from its id: four real sheets passed live that day, none was kept.
_REAL = {
    r"teams/history/(\w+)/(\d+)": '<option selected="selected" value="{1}">USC</option>'
    '<option selected="selected" value="{0}">Sport</option><table  id="team_history_data_table"  class="mytbl dataTable" >',
    r"teams/coaches_summary/(\w+)/(\d+)": '<option selected="selected" value="{1}">USC</option>'
    '<option selected="selected" value="{0}">Sport</option><table  id="coaches_summary_data_table"  class="mytbl dataTable" >',
    r"rankings\?academic_year=(\d+)&division=(\d+)&sport_code=(\w+)": '<option value="{2}" selected>Sport</option>'
    '<option value="{0}.0" selected ><option value="{1}.0" selected >'
    '<input id="rankings_stat_seq" type="hidden" name="stat_seq" value="">',
    r"rankings/national_ranking\?academic_year=(.+)&division=(.+)&ranking_period=(.+)&sport_code=(\w+)&stat_seq=(.+)": (
        '<option value="{3}" selected>Sport</option><option value="{0}" selected ><option value="{1}" selected >'
        '<option value="{2}" selected ><input id="sport_year_div_stat_seq" type="hidden" name="stat_seq" value="{4}">'
        '<table id="rankings_table"><th width="5%" align="left">Rank</th>'
    ),
    r"team/inst_team_list\?academic_year=(\d+)&conf_id=(-?\d+)&division=(\d+)&sport_code=(\w+)": (
        '<input id="params_form_sport_code" type="hidden" name="sport_code" value="{3}">'
        '<input id="params_form_academic_year" type="hidden" name="academic_year" value="{0}">'
        '<input id="params_form_division" type="hidden" name="division" value="{2}">'
        '<input id="params_form_conf_id" type="hidden" name="conf_id" value="{1}"><a href="/teams/610077">AUM</a>'
    ),
    r"teams/(\d+)": '<option selected="selected" value="{0}">2025-26</option>'
    '<a class="nav-link active" href="/teams/{0}">Schedule/Results</a><a class="nav-link" href="/teams/{0}/roster">Roster</a>',
    r"teams/(\d+)/roster": '<option selected="selected" value="{0}">2025-26</option>'
    '<a class="nav-link" href="/teams/{0}">Schedule/Results</a><div id="team_{0}_rosters_form">',
    r"people/\d+\?sport_code=\w+": '<div class="card-header">Baseball Head Coaching Positions</div>'
    '<table id="coach_history_data_table" class="mytbl dataTable">',
    r"teams/(\d+)/season_to_date_stats": '<option selected="selected" value="{0}">2025-26</option>'
    '<table id="stat_grid" class="small_font dataTable"><input type="hidden" name="year_stat_category_id" value="15767"/>'
    '<a class="nav-link active" href="/teams/{0}/season_to_date_stats?year_stat_category_id=15767">Rushing</a>'
    '<a class="nav-link" href="/teams/{0}/season_to_date_stats?year_stat_category_id=15769">Passing</a>',
    r"teams/(\d+)/season_to_date_stats\?year_stat_category_id=(\d+)": '<option selected="selected" value="{0}">2025-26'
    '</option><table id="stat_grid" class="small_font"><input type="hidden" name="year_stat_category_id" value="{1}"/>',
    r"players/(\d+)": '<select onchange="change_player(this.value)" name="player[id]" id="player_id">'
    '<option value="9337264">Southern California stats</option>'
    '<option selected="selected" value="{0}">Goorin, Jonah #21 G</option></select>'
    '<table width="100%" align="center" class="dataTable dataTable-bordered small_font" id="career_totals_{0}_player">',
    r"reports/.*": '<table width="100%" class="mytable" align="center" id="stat_grid">',
    r"selection_rankings/season_divisions/.*": "<th>Thru Games</th>",
    rf"{_NIT}/\d+/teams/\d+/team_sheet": '<div id="team_sheet_609469">',
    rf"{_NIT}/\d+": '<table id="selection_rankings_nitty_gritty_data_table" class="display dataTable">',
}


def _kind(path: str) -> str:
    return next(pattern for pattern in _REAL if re.fullmatch(pattern, path))


def _page(path: str, links: str = "") -> str:
    line = _REAL[_kind(path)].format(*re.fullmatch(_kind(path), path).groups())
    return f"<html>{_FILLER}{line}{links}</html>"


class _Site:
    """A fetcher over a dict; a value that is an exception is raised, a missing path is a 404."""

    def __init__(self, pages: dict) -> None:
        self.pages, self.asked, self.closed, self.opened = pages, [], 0, []

    def fetch_html(self, path: str, *, force: bool = False) -> str:
        assert force  # the fetcher's own cache must not answer
        self.asked.append(path)
        page = self.pages.get(path, NoDataError("HTTP 404"))
        if isinstance(page, Exception):
            raise page
        return page

    def __exit__(self, *exc: object) -> None:
        self.closed += 1


def _season() -> dict:
    """One MBB season as the site links it: index, three dated reports, and the Final report's team sheets."""
    index = "".join(
        f'<a href="/{_NIT}/{i}">{day}</a>' for i, day in ((30, "04/06/2026 (Final)"), (20, "03/15/2026 (Selections)"))
    )
    index += f'<a target="x" href="/{_NIT}/10">\n 03/14/2026 </a>'
    sheet = f"{_NIT}/30/teams/609469/team_sheet"
    linked = '<a href="/reports/attendance?id=5">a</a><a href="/reports/wlt_streaks?id=6">w</a>'
    site = {
        _RANKINGS: _page(_RANKINGS, linked),
        "reports/attendance?id=5": _page("reports/attendance?id=5"),
        _INDEX_2026: _page(_INDEX_2026, index),
        sheet: _page(sheet),
        "teams/history/MBB/657": _page("teams/history/MBB/657"),
        "teams/coaches_summary/MBB/657": _page("teams/coaches_summary/MBB/657"),
    }
    for i in (10, 20, 30):
        report = f"{_NIT}/{i}"
        site[report] = _page(report, f'<a href="/{report}/teams/609469/team_sheet">s</a><a href="/{sheet}.pdf">p</a>')
    return site


def test_the_stored_pages_lead_to_every_page_of_the_season(tmp_path):
    site = _Site(_season())
    for _round in range(4):
        P.capture_pages(
            P.season_page_paths(tmp_path, "MBB", [2026], ["657"]), out=tmp_path, fetcher_factory=lambda: site
        )
    assert sorted(site.asked) == sorted(site.pages)  # each page once; team sheets of the Final report only
    assert site.closed == 3  # the fourth round had nothing to ask, so it opened no browser
    assert P.stored_page(tmp_path, _RANKINGS) == site.pages[_RANKINGS]


def test_a_season_with_no_final_report_uses_selections_and_a_running_one_has_no_sheets(tmp_path):
    for day, sheets in (("05/24/2026 (Selections)", 1), ("12/20/2026", 0)):
        P._store(P.page_file(tmp_path, _INDEX_2026), f'<a href="/{_NIT}/7">{day}</a>')
        P._store(P.page_file(tmp_path, f"{_NIT}/7"), f'<a href="/{_NIT}/7/teams/1/team_sheet">s</a>')
        paths = P.season_page_paths(tmp_path, "MBB", [2026], [])
        assert sum(p.endswith("team_sheet") for p in paths) == sheets


def test_football_has_two_divisions_and_no_net_reports(tmp_path):
    assert P.season_page_paths(tmp_path, "MFB", [2026], []) == [
        f"rankings?academic_year=2026&division={d}&sport_code=MFB" for d in (11, 12)
    ]


@pytest.mark.parametrize(
    "path", [_RANKINGS, _INDEX_2026, "teams/history/MBB/657", "teams/coaches_summary/MBB/7", _STATS]
)
def test_a_404_on_a_page_that_leads_to_others_is_not_remembered(tmp_path, path):
    counts = P.capture_pages([path], out=tmp_path, fetcher_factory=lambda: _Site({}))
    assert counts["failed"] == 1
    assert P.stored_page(tmp_path, path) is None


def test_a_missing_page_is_remembered_and_a_cut_off_one_is_not_stored(tmp_path):
    whole = _page("teams/history/MBB/1")
    site = _Site({"teams/history/MBB/1": whole[:-7]})
    counts = P.capture_pages(
        [*site.pages, "reports/attendance?id=2", _PASSING], out=tmp_path, fetcher_factory=lambda: site
    )
    assert counts == {"captured": 0, "skipped": 0, "unavailable": 2, "failed": 1}
    assert P.stored_page(tmp_path, "teams/history/MBB/1") is None
    assert P.stored_page(tmp_path, "reports/attendance?id=2") == ""


def _teams() -> dict:
    """The team set of one MBB season: the school's pages name two coaches, the rankings page links one list."""
    return {
        "teams/history/MBB/657": _page("teams/history/MBB/657", '<a href="/people/44632">c</a>'),
        "teams/coaches_summary/MBB/657": _page(
            "teams/coaches_summary/MBB/657", '<a href="/people/44632?sport_code=MBB"></a><a href="/people/7">c</a>'
        ),
        "people/44632?sport_code=MBB": _page("people/44632?sport_code=MBB"),
        "people/7?sport_code=MBB": _page("people/7?sport_code=MBB"),
        _RANKINGS: _page(_RANKINGS, f'<a href="/{_LIST.replace("&", "&amp;")}">Winning Percentage</a>'),
        _LIST: _page(_LIST),
        _STATS: _page(_STATS),
        _PASSING: _page(_PASSING),
    }


def test_the_team_set_follows_coaches_lists_and_stat_categories(tmp_path):
    site = _Site(_teams())
    stats = {_STATS: 2026, "teams/1/season_to_date_stats": 2027}  # the running season is not asked for
    for _round in range(3):
        paths = P.team_page_paths(tmp_path, "MBB", [2026], ["657"], stats)
        P.capture_pages(paths, out=tmp_path, fetcher_factory=lambda: site)
    assert sorted(site.asked) == sorted(site.pages)  # each page once; the category shown first is not asked again
    assert site.closed == 2


def _division() -> dict:
    """One D-II season from its team list: one conference, one team with its roster, its school and that one's coach."""
    conference, rankings = _TEAM_LIST.replace("=-1", "=828"), _RANKINGS.replace("division=1", "division=2")
    menu = '<a href="javascript:changeConference(-1);">ALL</a><a href="javascript:changeConference(828);">CCAA</a>'
    team, listed = "teams/610077", _LIST.replace("=1.0", "=2.0")
    school = '<a href="/teams/history/MBB/9">h</a><a href="/teams/history/WBB/8">another sport</a>'
    return {
        _TEAM_LIST: _page(_TEAM_LIST, menu),
        conference: _page(conference, menu),
        team: _page(team, school),
        f"{team}/roster": _page(f"{team}/roster", school),
        f"{team}/season_to_date_stats": f"<html>{_FILLER}{_SCOREBOARD}</html>",  # the site has none
        "teams/history/MBB/9": _page("teams/history/MBB/9", '<a href="/people/5">c</a>'),
        "teams/coaches_summary/MBB/9": _page("teams/coaches_summary/MBB/9"),
        "people/5?sport_code=MBB": _page("people/5?sport_code=MBB"),
        rankings: _page(
            rankings, f'<a href="/{listed.replace("&", "&amp;")}">A</a><a href="/reports/attendance?id=5">a</a>'
        ),
        listed: _page(listed),
        "reports/attendance?id=5": _page("reports/attendance?id=5"),
        _DII_INDEX: _page(_DII_INDEX),
    }


def test_a_school_only_a_national_list_names_is_captured_too(tmp_path):
    """As of the final statistics, which are not always the period a rankings page opens on (MBB 2018)."""
    rankings, final = (
        "rankings?academic_year=2018&division=1&sport_code=WBB",
        '<option value="147.0" >4/2-Final Statistics',
    )
    early, late = (_LIST.replace("=2026", "=2018").replace("MBB", "WBB").replace("=166", f"=1{i}") for i in (46, 47))
    history, stats, coach = "teams/history/WBB/9", "teams/57439/season_to_date_stats", "people/5?sport_code=WBB"
    site = _Site({p: _page(p) for p in ("teams/coaches_summary/WBB/9", f"{stats}?year_stat_category_id=15769", coach)})
    site.pages[rankings] = _page(rankings, f'{final}<a href="/{early.replace("&", "&amp;")}">Scoring</a>')
    site.pages[late] = _page(late, '<a href="/teams/57439">New Orleans</a>')
    site.pages[stats] = _page(stats, f'<a href="/{history}">h</a><a href="/teams/history/MBB/8">other sport</a>')
    site.pages[history] = _page(history, '<a href="/people/5">c</a>')
    for _round in range(6):
        paths = P.team_page_paths(tmp_path, "WBB", [2018], [], {})
        P.capture_pages(paths, out=tmp_path, fetcher_factory=lambda: site)
    assert sorted(site.asked) == sorted(site.pages)


def test_only_football_season_statistics_start_in_2014(tmp_path):
    stats = {f"teams/{year}/season_to_date_stats": year for year in (2013, 2014)}
    rankings = "rankings?academic_year=2013&division=11&sport_code=MFB"
    ranked = _LIST.replace("=2026", "=2013").replace("=1.0", "=11.0").replace("MBB", "MFB")
    P._store(P.page_file(tmp_path, rankings), f'<a href="/{ranked}">Scoring</a>')
    P._store(P.page_file(tmp_path, ranked), '<a href="/teams/5">a team of 2013</a>')
    for sport, years in (("MFB", [2014]), ("MBB", [2013, 2014])):
        paths = P.team_page_paths(tmp_path, sport, [2013, 2014], [], stats)
        assert [p for p in paths if "season_to_date" in p] == [f"teams/{y}/season_to_date_stats" for y in years]


def test_schedule_pages_give_schools_and_season_stats_with_their_year(tmp_path):
    for sport, team, season in (("MBB", 13, "1999-00"), ("MBB", 14, "2025-26"), ("WBB", 15, "2025-26")):
        html = f'<a href="/teams/history/{sport}/{team - 10}">h</a><a href="/teams/{team}/season_to_date_stats">s</a>'
        select = f'<option selected="selected" value="{team}">{season}</option>'
        (tmp_path / f"{team}.html").write_text(f'<option value="9">2026-27</option>{select}{html}')
    stats = {f"teams/{team}/season_to_date_stats": year for team, year in ((9, 2027), (13, 2000), (14, 2026))}
    assert P._schedule_links(tmp_path, "MBB") == (["3", "4"], stats)


def _player(player_id: int, *career: int) -> str:
    """A player's page; *career* lists the id of every season on it, as copied from players/9323683 (2026-12-21)."""
    rows = "".join(
        f'<td nowrap>\n   <a href="/players/{i}">20{24 - n}-{25 - n}</a>\n </td><td> <a href="/teams/7">USC </a></td>'
        for n, i in enumerate(career)
    )
    return _page(f"players/{player_id}", f"{rows}</table>")


def test_one_page_a_career_and_the_newest_season_first(tmp_path, monkeypatch):
    monkeypatch.setattr(P, "_OUTAGE", 1)
    players = {"players/1": 2024, "players/2": 2024, "players/11": 2025, "players/21": 2026, "players/22": 2026}
    assert P.player_page_paths(tmp_path, players) == ["players/21", "players/22"]
    P._store(P.page_file(tmp_path, "players/21"), _player(21, 21, 11, 1))
    assert P.player_page_paths(tmp_path, players) == ["players/22"]  # 1 and 11 may still be this one's
    P._store(P.page_file(tmp_path, "players/22"), "")  # the site has no page of this one
    assert P.player_page_paths(tmp_path, players) == ["players/2"]
    P._store(P.page_file(tmp_path, "players/2"), _player(2, 2))
    assert P.player_page_paths(tmp_path, players) == []


def test_a_few_players_the_site_never_serves_do_not_hold_up_the_older_seasons(tmp_path):
    new = {f"players/{i}": 2026 for i in range(100, 110)}
    assert P.player_page_paths(tmp_path, {**new, "players/1": 2025}) == list(new)
    P._store(P.page_file(tmp_path, "players/100"), _player(100, 100))
    assert P.player_page_paths(tmp_path, {**new, "players/1": 2025}) == [*list(new)[1:], "players/1"]
    football = {f"players/{i}": 2026 for i in range(1000, 3000)}  # 20 of 2,000 are 1%, one less is not
    for path in list(football)[20:]:
        P._store(P.page_file(tmp_path, path), "")
    assert P.player_page_paths(tmp_path, {**football, "players/1": 2025}) == list(football)[:20]
    P._store(P.page_file(tmp_path, list(football)[19]), "")
    assert P.player_page_paths(tmp_path, {**football, "players/1": 2025}) == [*list(football)[:19], "players/1"]


def test_only_the_career_table_names_the_seasons_of_a_career(tmp_path):
    page = _player(21, 21).replace("</table>", '</table><a href="/players/11">2024-25</a>', 1)
    assert "/players/11" in page
    P._store(P.page_file(tmp_path, "players/21"), page)
    assert P.player_page_paths(tmp_path, {"players/21": 2026, "players/11": 2025}) == ["players/11"]


def test_a_bad_player_id_reaches_no_file(tmp_path):
    outside = tmp_path / "x.html.gz"
    outside.write_bytes(b"not gzip")  # read as a damaged page, it would be deleted
    (tmp_path / "out/pages/stats.ncaa.org/players").mkdir(parents=True)
    path = "players/../../../../x"
    assert P.page_file(tmp_path / "out", path).resolve() == outside
    with pytest.raises(ValueError, match="no page kind"):
        P.player_page_paths(tmp_path / "out", {path: 2026})
    assert outside.exists()


def test_a_career_that_came_with_an_older_season_is_not_asked_for_again(tmp_path):
    players = {"players/21": 2026, "players/11": 2025}  # 21 failed, then 11 brought the same career
    P._store(P.page_file(tmp_path, "players/11"), _player(11, 21, 11))
    assert P.player_page_paths(tmp_path, players) == []


def test_second_ids_of_stored_careers_do_not_hold_up_the_older_seasons(tmp_path):
    second = {f"players/{i}": 2026 for i in range(100, 110)}  # the season's other page has all ten careers
    P._store(P.page_file(tmp_path, "players/200"), _player(200, *range(100, 110)))
    assert P.player_page_paths(tmp_path, {**second, "players/200": 2026, "players/1": 2025}) == ["players/1"]


@pytest.mark.parametrize("games", [{"games_played": [3, 3, 1, 2, 0]}, {"gp": ["3", "3", "1", "2", "0"]}])
def test_players_come_from_the_rosters_of_the_sports_own_teams(tmp_path, games):
    # Team 99 is not one of the sport's; player 7 had no game.
    rows = {"team_id": [13, 13, 13, 99, 13], "player_id": [5, 5, None, 6, 7], **games}
    pl.DataFrame(rows).write_parquet(tmp_path / "2026.parquet")
    assert P._roster_players(tmp_path, [2026], ["13"]) == {"players/5": 2026}
    with pytest.raises(SystemExit, match="2025.parquet"):  # not "nothing left to do"
        P._roster_players(tmp_path, [2025, 2026], ["13"])
    with pytest.raises(SystemExit, match="no players"):
        P._roster_players(tmp_path, [2026], ["14"])


#: A page of every kind, and the same page of another season, sport, division, period, list, school, team or category.
_SAMPLES = [
    *{**_season(), **_teams()},
    *(_RANKINGS.replace(a, b) for a, b in (("2026", "2012"), ("division=1", "division=2"), ("MBB", "WBB"))),
    *(_LIST.replace(a, b) for a, b in (("=2026", "=2002"), ("=1.0", "=2.0"), ("=166", "=165"), ("=168", "=1288"))),
    *("teams/history/WBB/657", "teams/history/MBB/404", "teams/coaches_summary/MBB/404", _LIST.replace("MBB", "WBB")),
    *(f"people/44632?sport_code={sport}" for sport in ("WBB", "MBA", "MFB")),
    *(path.replace("605989", "62686") for path in (_STATS, _PASSING)),
    *("players/9323683", "players/9040723"),
    *("teams/609992", "teams/45147", "teams/609992/roster", "teams/45147/roster"),
    *(
        _TEAM_LIST,
        *(_TEAM_LIST.replace(a, b) for a, b in (("2026", "2002"), ("=-1", "=828"), ("n=2", "n=3"), ("MBB", "WBB"))),
    ),
]


@pytest.mark.parametrize("path", _SAMPLES)
def test_only_a_large_page_of_its_own_kind_is_stored(tmp_path, path):
    def stores(page: str) -> bool:
        return P.capture_pages([path], out=tmp_path, fetcher_factory=lambda: _Site({path: page}))["captured"] == 1

    for other in _SAMPLES:
        # nothing on these pages names the id asked for; and a team's first page may show any category
        same = _kind(other) == _kind(path) and path.startswith(("reports/", "selection_rankings/", "people/"))
        assert other == path or same or other.startswith(f"{path}?") or not stores(_page(other)), other
    assert "<table" not in _page(path) or not stores(re.sub("<(table|th)[^>]*>(Rank</th>)?", "", _page(path)))
    assert not stores(_page(path).replace(_FILLER, ""))
    assert not P.page_file(tmp_path, path).exists()
    assert stores(_page(path))


def _coach_page(*tabs: str) -> str:
    """A coach of several sports, copied from people/12690 (2026-12-22): every tab but the shown one is a link."""
    card = '<div class="card-header"> Head Coaching Positions</div>\n  <div class="card-body">\n         \n         '
    table = '\n    <table id="coach_history_data_table" class="mytbl dataTable"><td>Baseball | Football |</td>'
    return f"<html>{_FILLER}{card}{chr(10).join(f'{tab}{chr(10)}          | ' for tab in tabs[:-1])}{tabs[-1]}{table}</html>"


def _tab(code: str, name: str) -> str:
    return f'<a href="/people/12690?sport_code={code}">{name}</a>'


def _stores(tmp_path, path: str, page: str) -> bool:
    return P.capture_pages([path], out=tmp_path, fetcher_factory=lambda: _Site({path: page}))["captured"] == 1


_MEN, _WOMEN, _ALL = "Men&#39;s Basketball", "Women&#39;s Basketball", '<a href="/people/12690">All</a>'


@pytest.mark.parametrize(
    ("code", "tabs"),
    [
        ("MBB", (_tab("MFB", "Football"), _MEN, _tab("WBB", _WOMEN), _tab("MBA", "Baseball"), _ALL)),
        ("MBB", (_MEN, _tab("MBA", "Baseball"), _ALL)),
        ("MBA", (_tab("MBB", _MEN), "Baseball", _ALL)),
        ("MFB", ("Football", _tab("MBB", _MEN), _ALL)),
        ("WBB", (_tab("MBB", _MEN), _WOMEN, _ALL)),
    ],
)
def test_a_coach_page_is_stored_unless_it_has_a_tab_for_the_sport_asked_for(tmp_path, code, tabs):
    page = _coach_page(*tabs)
    assert _stores(tmp_path, f"people/12690?sport_code={code}", page)
    for sport in ("MBB", "WBB", "MBA", "MFB"):
        stored = _stores(tmp_path / sport, f"people/12690?sport_code={sport}", page)
        assert stored != (f"sport_code={sport}" in page), sport


def test_a_coach_without_the_sport_asked_for_is_stored(tmp_path):
    """The lists of men's basketball coaches link to people/19882, whose page holds one baseball season (2026-12-22)."""
    path = "people/19882?sport_code=MBB"
    assert "Baseball Head Coaching Positions" in _page(path)
    assert _stores(tmp_path, path, _page(path))


def test_an_older_streak_list_is_stored_though_its_table_has_no_id(tmp_path):
    """Copied from the 2008-09 winning streaks of men's basketball (2026-12-22)."""
    path = (
        "rankings/national_ranking?academic_year=2009.0&division=1.0&ranking_period=29.0&sport_code=MBB&stat_seq=194.0"
    )
    page = _page(path).replace('<table id="rankings_table">', '<table width="100%" class="mytbl">')
    assert "rankings_table" not in page
    assert _stores(tmp_path, path, page)


def test_a_coach_page_of_all_sports_together_is_refused(tmp_path):
    page = _coach_page(_tab("MBB", _MEN), _tab("MBA", "Baseball"), "All")
    for sport in ("MBB", "MBA"):  # the two the coach has a tab for
        assert not _stores(tmp_path, f"people/12690?sport_code={sport}", page), sport


def test_two_failures_in_a_row_halt_the_run_and_close_the_browser(tmp_path):
    paths = [f"teams/history/MBB/{i}" for i in range(5)]
    site = _Site(dict.fromkeys(paths, AssetFetchError("denied")))
    with pytest.raises(SystemExit, match="BAN-SUSPECT"):
        P.capture_pages(paths, out=tmp_path, fetcher_factory=lambda: site)
    assert len(site.asked) == 2 and site.closed == 1


def _in_order(tmp_path, monkeypatch, answers: str) -> _Site:
    """Capture one page per letter, in order: ``w`` is a whole page, ``f`` a denied one, ``5`` an HTTP 502."""
    monkeypatch.setattr(P.random, "shuffle", lambda paths: None)
    errors = {"f": AssetFetchError("denied"), "5": _PageServerError("HTTP 502")}
    paths = [f"teams/history/MBB/{i}" for i in range(len(answers))]
    site = _Site({path: errors.get(a) or _page(path) for path, a in zip(paths, answers)})
    try:
        P.capture_pages(paths, out=tmp_path, fetcher_factory=lambda: site)
    finally:
        stored = [P.page_file(tmp_path, path).exists() for path in paths[: len(site.asked)]]
        assert stored == [a == "w" for a in answers[: len(site.asked)]]  # an error page is never stored as "none"
    return site


def test_failures_apart_from_each_other_do_not_halt(tmp_path, monkeypatch):
    assert len(_in_order(tmp_path, monkeypatch, "fwf5f" + "5" * 6 + "w" + "5" * 9 + "w").asked) == 22


@pytest.mark.parametrize("answers", ["5" * 10, "f5" * 5])
def test_ten_pages_in_a_row_without_one_halt_the_run(tmp_path, monkeypatch, answers):
    with pytest.raises(SystemExit, match="OUTAGE"):
        _in_order(tmp_path, monkeypatch, answers + "w")


@pytest.mark.parametrize("path", [_RANKINGS, _INDEX_2026, _TEAM_LIST, "teams/610077", "teams/610077/roster"])
def test_an_index_page_is_never_remembered_as_missing(tmp_path, path):
    assert P.capture_pages([path], out=tmp_path, fetcher_factory=lambda: _Site({}))["failed"] == 1
    assert P.stored_page(tmp_path, path) is None


_SCOREBOARD = '<div class="card-body application contests/livestream_scoreboards p-0">'  # teams/247704, 2026-12-22


def test_the_scoreboard_in_place_of_a_teams_statistics_means_it_has_none(tmp_path):
    site = _Site({_STATS: f"<html>{_FILLER}{_SCOREBOARD}</html>"})
    counts = P.capture_pages([_STATS], out=tmp_path, fetcher_factory=lambda: site)
    assert (counts["unavailable"], counts["failed"], P.stored_page(tmp_path, _STATS)) == (1, 0, "")
    assert P.capture_pages([_STATS], out=tmp_path, fetcher_factory=lambda: site)["skipped"] == 1


@pytest.mark.parametrize(
    ("path", "page"),
    [
        ("teams/history/MBB/657", f"<html>{_FILLER}{_SCOREBOARD}</html>"),
        ("people/44632?sport_code=MBB", f"<html>{_FILLER}{_SCOREBOARD}</html>"),
        (_PASSING, f"<html>{_FILLER}{_SCOREBOARD}</html>"),  # the team's own page linked to it
        (_STATS, f"<html>{_FILLER}{_SCOREBOARD}"),
        (_STATS, f"<html>{_SCOREBOARD}</html>"),
        (_STATS, f'<html>{_FILLER}<a href="/contests/livestream_scoreboards">Scoreboard</a></html>'),
    ],
)
def test_any_other_scoreboard_answer_is_a_failure(tmp_path, path, page):
    counts = P.capture_pages([path], out=tmp_path, fetcher_factory=lambda: _Site({path: page}))
    assert (counts["unavailable"], counts["failed"], P.stored_page(tmp_path, path)) == (0, 1, None)


@pytest.mark.parametrize("answer", ["scoreboard", "404"])
def test_an_outage_leaves_no_page_recorded_as_missing(tmp_path, monkeypatch, answer):
    monkeypatch.setattr(P.random, "shuffle", lambda items: None)
    kind = "teams/{}/season_to_date_stats" if answer == "scoreboard" else "people/{}?sport_code=MBB"
    paths = [kind.format(i) for i in range(20)]
    pages = dict.fromkeys(paths, f"<html>{_FILLER}{_SCOREBOARD}</html>") if answer == "scoreboard" else {}
    pages[paths[2]] = _page(
        paths[2]
    )  # the site works until here: the two before it are missing, the rest is the outage
    with pytest.raises(SystemExit, match="OUTAGE.*'captured': 1, 'skipped': 0, 'unavailable': 2, 'failed': 0"):
        P.capture_pages(paths, out=tmp_path, fetcher_factory=lambda: _Site(pages))
    stored = [P.stored_page(tmp_path, path) for path in paths]
    assert stored == ["", "", pages[paths[2]], *[None] * 17]


def test_a_missing_page_never_replaces_the_page_another_process_stored(tmp_path, monkeypatch):
    monkeypatch.setattr(P.random, "shuffle", lambda items: None)
    site = _Site({_STATS: f"<html>{_FILLER}{_SCOREBOARD}</html>", _LIST: _page(_LIST)})

    def fetch_html(path: str, *, force: bool = False) -> str:
        if path == _LIST:  # by now the first page waits to be recorded as missing
            P._store(P.page_file(tmp_path, _STATS), _page(_STATS))
        return _Site.fetch_html(site, path, force=force)

    monkeypatch.setattr(site, "fetch_html", fetch_html)
    counts = P.capture_pages([_STATS, _LIST], out=tmp_path, fetcher_factory=lambda: site)
    assert counts == {"captured": 1, "skipped": 1, "unavailable": 0, "failed": 0}
    assert P.stored_page(tmp_path, _STATS) == _page(_STATS)


def test_missing_pages_are_not_recorded_when_the_session_fails_after_them(tmp_path, monkeypatch):
    monkeypatch.setattr(P.random, "shuffle", lambda items: None)
    paths = [f"people/{i}?sport_code=MBB" for i in range(3)]
    site = _Site({path: "cut off" for path in paths[1:]})
    with pytest.raises(SystemExit, match="BAN-SUSPECT.*'unavailable': 0"):
        P.capture_pages(paths, out=tmp_path, fetcher_factory=lambda: site)
    assert P.stored_page(tmp_path, paths[0]) is None


def test_missing_pages_are_recorded_when_the_page_limit_ends_the_run(tmp_path, monkeypatch):
    monkeypatch.setattr(P.random, "shuffle", lambda items: None)
    paths = [f"people/{i}?sport_code=MBB" for i in range(3)]
    P.capture_pages(paths, out=tmp_path, fetcher_factory=lambda: _Site({}), max_pages=2)
    assert [P.stored_page(tmp_path, path) for path in paths] == ["", "", None]


def test_a_page_another_process_stored_meanwhile_is_not_fetched_again(tmp_path):
    paths = [f"teams/history/MBB/{i}" for i in range(3)]
    site = _Site({path: _page(path) for path in paths})

    def other_process_first():
        P._store(P.page_file(tmp_path, paths[1]), _page(paths[1]))
        return site

    counts = P.capture_pages(paths, out=tmp_path, fetcher_factory=other_process_first)
    assert counts == {"captured": 2, "skipped": 1, "unavailable": 0, "failed": 0} and paths[1] not in site.asked


@pytest.mark.parametrize("damage", [lambda good: b"", lambda good: good[:-9], lambda good: b"x" + good])
def test_a_damaged_file_is_dropped_and_fetched_again(tmp_path, damage):
    file = P.page_file(tmp_path, _RANKINGS)
    P._store(file, _page(_RANKINGS))
    file.write_bytes(damage(file.read_bytes()))
    assert P.stored_page(tmp_path, _RANKINGS) is None and not file.exists()
    file.touch()  # a zero-byte file nobody reads is fetched again too
    assert P.capture_pages([_RANKINGS], out=tmp_path, fetcher_factory=lambda: _Site(_season()))["captured"] == 1


@pytest.mark.parametrize("path", [_RANKINGS.replace("2026", "2012"), _FBS])
def test_a_rankings_page_of_another_year_or_division_is_refused(tmp_path, path):
    site = _Site({path: _page(_RANKINGS)})
    assert P.capture_pages([path], out=tmp_path, fetcher_factory=lambda: site)["failed"] == 1


def test_a_passing_read_error_does_not_delete_a_good_file(tmp_path, monkeypatch):
    P._store(P.page_file(tmp_path, _RANKINGS), _page(_RANKINGS))
    with monkeypatch.context() as patch:
        patch.setattr(P.gzip, "open", lambda file: (_ for _ in ()).throw(OSError("too many open files")))
        with pytest.raises(OSError, match="too many"):
            P.stored_page(tmp_path, _RANKINGS)
    assert P.stored_page(tmp_path, _RANKINGS)


def test_processes_share_no_temporary_file_and_leave_each_others_folder(tmp_path, monkeypatch):
    replaced = []
    monkeypatch.setattr(P.os, "replace", lambda tmp, file: replaced.append(tmp.name))
    for pid in (1, 2):
        monkeypatch.setattr(P.os, "getpid", lambda pid=pid: pid)
        P._store(P.page_file(tmp_path, _RANKINGS), "x")
    assert len(set(replaced)) == 2
    cached = cached_path("teams/history/MBB/1", cache_dir=tmp_path)
    cached.parent.mkdir(parents=True)
    cached.touch()
    _drop_cached(SimpleNamespace(config=SimpleNamespace(cache_dir=tmp_path)), "teams/history/MBB/1")
    assert not cached.exists() and cached.parent.exists()


def test_an_unknown_path_is_refused_before_anything_is_fetched(tmp_path):
    with pytest.raises(ValueError, match="no page kind"):
        P.capture_pages(["contests/1/box_score"], out=tmp_path, fetcher_factory=lambda: pytest.fail("opened"))


@pytest.fixture
def cli(tmp_path, monkeypatch):
    """``(site, args)``: the command line over one season's site."""
    html = tmp_path / "html" / "2026"
    html.mkdir(parents=True)
    (html / "609469.html").write_text('<a href="/teams/history/MBB/657">h</a><a href="/teams/history/WBB/9">w</a>')
    site = _Site(_season())
    monkeypatch.setattr(P, "_vendor_fetcher", lambda *a, **k: site.opened.append(k) or site)
    monkeypatch.setattr(P, "ncaa_academic_year", lambda sport: 2027)
    args = ["--sport", "MBB", "--out", str(tmp_path / "mbb"), "--schedule-html", str(tmp_path / "html")]
    return site, [*args, "--years", "2026", "--vendor", "v", "--vendor-root", str(tmp_path)]


def test_the_cli_follows_links_within_its_page_limit(cli, capsys):
    site, args = cli
    P._main([*args, "--max-pages", "3"])
    assert len(site.asked) == 3
    P._main(args)
    assert sorted(site.asked) == sorted(site.pages)
    assert capsys.readouterr().out.rstrip().endswith("sport=MBB orgs=1 remaining=0")


def test_the_cli_captures_the_team_set(cli, capsys, tmp_path):
    site, args = cli
    site.pages = _teams()
    page = tmp_path / "html" / "2026" / "609469.html"
    select = '<option selected="selected" value="605989">2025-26</option>'
    page.write_text(f'{page.read_text()}{select}<a href="/{_STATS}">Team Statistics</a>')
    P._main([*args, "--set", "teams"])
    assert sorted(site.asked) == sorted(site.pages)
    assert capsys.readouterr().out.rstrip().endswith("sport=MBB orgs=1 remaining=0")


def test_the_cli_captures_a_division_from_the_sites_own_team_list(cli, capsys, tmp_path):
    site, args = cli
    site.pages = _division()
    args = [a for a in args if a not in ("--schedule-html", str(tmp_path / "html"))]
    P._main([*args, "--set", "division", "--division", "2"])
    assert sorted(site.asked) == sorted(site.pages)
    assert capsys.readouterr().out.rstrip().endswith("remaining=0")


def test_the_cli_takes_a_running_season_only_when_told_to(cli, monkeypatch, tmp_path):
    site, args = cli
    monkeypatch.setattr(P, "ncaa_academic_year", lambda sport: 2026)
    with pytest.raises(SystemExit):
        P._main(args)
    assert not site.asked
    P._main([*args, "--in-season"])
    assert sorted(site.asked) == sorted(site.pages)
    assert not (tmp_path / "mbb" / "pages").exists()  # the finished season will start from nothing
    assert (tmp_path / "mbb" / "in_season" / "2026" / "mbb" / "pages").is_dir()
    with pytest.raises(SystemExit):
        P._main([*args, "--in-season", "--years", "2025-2026"])
    monkeypatch.setattr(P, "ncaa_academic_year", lambda sport: 2027)
    P._main([*args, "--in-season"])
    assert (tmp_path / "mbb" / "pages").is_dir()  # once finished the flag changes nothing


def _roster(team: str, *rows: tuple[str, int]) -> str:
    """A roster page with a row per ``(games played, player)``, laid out as the site does."""
    body = "".join(
        f'<tr>\n <td>{games}</td>\n <td>0</td><td data-order="x"><a class="skipMask" href="/players/{player}">P</a></td></tr>'
        for games, player in rows
    )
    return _page(f"{team}/roster", f"<table><tbody>{body}</tbody></table>")


def test_the_cli_captures_a_divisions_careers_from_its_roster_pages(cli, capsys, tmp_path):
    site, args = cli
    args = [a for a in args if a not in ("--schedule-html", str(tmp_path / "html"))]
    conference, team = _TEAM_LIST.replace("=-1", "=828"), "teams/610077"
    menu = '<a href="javascript:changeConference(828);">CCAA</a>'
    site.pages = {
        _TEAM_LIST: _page(_TEAM_LIST, menu),
        conference: _page(conference, menu),
        f"{team}/roster": _roster(team, ("", 1), ("0", 2), ("12", 3), ("1", 4)),  # 1 and 2 never played
        "players/3": _player(3, 3),
        "players/4": _player(4, 4),
    }
    P._main([*args, "--set", "players", "--division", "2"])  # the team list and roster are fetched as well
    assert sorted(site.asked) == sorted(site.pages)
    assert capsys.readouterr().out.rstrip().endswith("remaining=0")


def test_a_page_another_process_stores_during_the_listing_still_leads_on(cli, capsys, monkeypatch):
    """Stored after it was read for links and before it was looked up, the history's coach must not be forgotten."""
    site, args = cli
    history, summary, coach = "teams/history/MBB/657", "teams/coaches_summary/MBB/657", "people/44632?sport_code=MBB"
    site.pages = _teams() | {summary: _page(summary)}  # only the history leads to the coach
    del site.pages["people/7?sport_code=MBB"]
    read, out = P.stored_page, args[args.index("--out") + 1]

    def racing(folder, path):
        page = read(folder, path)
        if path == history and page is None:
            for stored in (p for p in site.pages if not p.startswith("people/")):
                P._store(P.page_file(out, stored), site.pages[stored])
        return page

    monkeypatch.setattr(P, "stored_page", racing)
    P._main([*args, "--set", "teams"])
    assert coach in site.asked
    assert capsys.readouterr().out.rstrip().endswith("remaining=0")


def test_every_year_and_a_team_only_a_national_list_names(tmp_path):
    older = _TEAM_LIST.replace("2026", "2025")
    rankings = _RANKINGS.replace("division=1", "division=2")
    P._store(P.page_file(tmp_path, _TEAM_LIST), _page(_TEAM_LIST))
    P._store(P.page_file(tmp_path, older), _page(older).replace("610077", "590001"))
    P._store(P.page_file(tmp_path, rankings), f'<a href="/{_LIST.replace("=1.0", "=2.0")}">Scoring</a>')
    P._store(P.page_file(tmp_path, _LIST.replace("=1.0", "=2.0")), '<a href="/teams/5">only here</a>')
    paths = P.division_page_paths(tmp_path, "MBB", [2025, 2026], 2)
    assert {f"teams/{t}{page}" for t in (610077, 590001, 5) for page in ("", "/roster", "/season_to_date_stats")} <= {
        *paths
    }
    assert "teams/5/roster" in P.division_player_paths(tmp_path, "MBB", [2025, 2026], 2)  # its players count too


def test_a_conference_may_list_no_team_but_a_division_may_not(tmp_path):
    for path, stored in ((_TEAM_LIST.replace("=-1", "=828"), True), (_TEAM_LIST, False)):
        assert _stores(tmp_path, path, _page(path).replace('<a href="/teams/610077">AUM</a>', "")) is stored


def test_a_roster_that_cannot_be_fetched_keeps_the_careers_unfinished(tmp_path):
    P._store(P.page_file(tmp_path, _TEAM_LIST), _page(_TEAM_LIST))
    assert P.division_player_paths(tmp_path, "MBB", [2026], 2) == ["teams/610077/roster"]


@pytest.mark.parametrize(
    "extra",
    [
        ["--set", "division"],
        ["--set", "players", "--division", "0"],
        ["--division", "2"],
        ["--set", "teams", "--division", "2"],
    ],
)
def test_the_cli_refuses_half_a_division_request(cli, extra):
    with pytest.raises(SystemExit):  # the other sets would silently capture Division I
        P._main([*cli[1], *extra])
    assert not cli[0].asked


def test_the_cli_needs_schedule_pages_for_the_other_sets(cli, capsys):
    with pytest.raises(SystemExit):
        P._main([a for a in cli[1] if a != "--schedule-html" and not a.endswith("/html")])
    assert "--schedule-html" in capsys.readouterr().err


def test_the_cli_captures_one_page_a_player(cli, capsys, tmp_path, monkeypatch):
    monkeypatch.setattr(P, "_OUTAGE", 1)
    site, args = cli
    page = tmp_path / "html" / "2026" / "609469.html"
    page.write_text(f'{page.read_text()}<option value="1">2024-25</option><option value="2">2025-26</option>')
    for year, team, ids in ((2025, "1", ["11", "12"]), (2026, "2", ["21"])):
        pl.DataFrame({"team_id": [team] * len(ids), "player_id": ids, "gp": ["1"] * len(ids)}).write_parquet(
            tmp_path / f"{year}.parquet"
        )
    site.pages = {"players/21": _player(21, 21, 11), "players/12": _player(12, 12)}
    P._main([*args, "--set", "players", "--rosters", str(tmp_path), "--years", "2025-2026"])
    assert site.asked == ["players/21", "players/12"]  # 11 is on the page of 21
    assert capsys.readouterr().out.rstrip().endswith("sport=MBB orgs=1 remaining=0")


def test_the_cli_needs_rosters_for_the_player_set(cli):
    with pytest.raises(SystemExit):
        P._main([*cli[1], "--set", "players"])


def test_one_process_of_several_gets_every_page_the_others_lead_to(cli):
    site, args = cli  # the pages found later are nobody's share, so a process that owned none would leave them
    P._main([*args, "--shard", "1/4"])
    assert site.opened[0] == {"shard_i": 1, "shard_n": 4}  # each process starts on a proxy of its own
    assert sorted(site.asked) == sorted(site.pages)


def test_the_cli_stops_at_a_page_that_always_fails(cli, capsys):
    site, args = cli
    site.pages["teams/history/MBB/657"] = AssetFetchError("denied")
    P._main(args)
    assert capsys.readouterr().out.rstrip().endswith("remaining=1")


def test_the_cli_refuses_a_running_season(cli):
    with pytest.raises(SystemExit):
        P._main([*cli[1], "--years", "2025-2027"])
    assert not cli[0].asked
