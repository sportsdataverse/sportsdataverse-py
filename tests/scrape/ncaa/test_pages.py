"""Team-history, coach, report and NET/RPI pages: what is stored, what is refused, and how new paths are found."""

from __future__ import annotations

import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.mbb.mbb_ncaa_fetch import _PageServerError
from sportsdataverse.scrape.ncaa import pages as P

_NIT = "selection_rankings/nitty_gritties"
_INDEX_2026 = "selection_rankings/season_divisions/18703/nitty_gritties"  # MBB 2025-26 in the bundled id table
_RANKINGS = "rankings?academic_year=2026&division=1&sport_code=MBB"
_FILLER = "<!-- site chrome -->" * 600
#: One line copied from a real page of each kind (2026-12-21): what tells the kinds apart. The team sheet's is
#: rebuilt from its id: four real sheets passed live that day, none was kept.
_REAL = {
    "teams/history/": '<table  id="team_history_data_table"  class="mytbl dataTable" >',
    "teams/coaches_summary/": '<table  id="coaches_summary_data_table"  class="mytbl dataTable" >',
    "rankings?academic_year=2026&": '<option value="2026.0" selected >2025-26</option>',
    "rankings?academic_year=2012&": '<option value="2012.0" selected >2011-12</option>',
    "reports/": '<table width="100%" class="mytable" align="center" id="stat_grid">',
    "selection_rankings/season_divisions/": "<th>Thru Games</th>",
    "team_sheet": '<div id="team_sheet_609469">',
    f"{_NIT}/": '<table id="selection_rankings_nitty_gritty_data_table" class="display dataTable">',
}


def _page(path: str, links: str = "") -> str:
    line = next(line for part, line in _REAL.items() if part in path)
    return f"<html>{_FILLER}{line}{links}</html>"


class _Site:
    """A fetcher over a dict; a value that is an exception is raised, a missing path is a 404."""

    def __init__(self, pages: dict) -> None:
        self.pages, self.asked, self.closed = pages, [], 0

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


def test_a_missing_page_is_remembered_and_a_cut_off_one_is_not_stored(tmp_path):
    whole = _page("teams/history/MBB/1")
    site = _Site({"teams/history/MBB/1": whole[:-7], "teams/history/MBB/2": NoDataError("HTTP 404")})
    counts = P.capture_pages(list(site.pages), out=tmp_path, fetcher_factory=lambda: site)
    assert counts == {"captured": 0, "skipped": 0, "unavailable": 1, "failed": 1}
    assert P.stored_page(tmp_path, "teams/history/MBB/1") is None
    assert P.stored_page(tmp_path, "teams/history/MBB/2") == ""


@pytest.mark.parametrize("bad", ["small", "other"])
def test_a_page_of_another_kind_is_refused(tmp_path, bad):
    path = "teams/history/MBB/1"
    page = {"small": _page(path).replace(_FILLER, ""), "other": _page("teams/coaches_summary/MBB/1")}[bad]
    counts = P.capture_pages([path], out=tmp_path, fetcher_factory=lambda: _Site({path: page}))
    assert counts["failed"] == 1 and not P.page_file(tmp_path, path).exists()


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
    assert len(_in_order(tmp_path, monkeypatch, "fwf5f" + "5" * 9 + "w").asked) == 15


def test_ten_server_errors_in_a_row_halt_the_run(tmp_path, monkeypatch):
    with pytest.raises(SystemExit, match="OUTAGE"):
        _in_order(tmp_path, monkeypatch, "5" * 10 + "w")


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


def test_a_rankings_page_of_another_year_is_refused(tmp_path):
    path = _RANKINGS.replace("2026", "2012")
    site = _Site({path: _page(_RANKINGS)})  # the site falls back to its newest year
    assert P.capture_pages([path], out=tmp_path, fetcher_factory=lambda: site)["failed"] == 1
    site.pages[path] = _page(path)
    assert P.capture_pages([path], out=tmp_path, fetcher_factory=lambda: site)["captured"] == 1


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
    monkeypatch.setattr(P, "_vendor_fetcher", lambda *a, **k: site)
    monkeypatch.setattr(P, "_in_progress", lambda year: year >= 2027)
    args = ["--sport", "MBB", "--out", str(tmp_path / "mbb"), "--schedule-html", str(tmp_path / "html")]
    return site, [*args, "--years", "2026", "--vendor", "v", "--vendor-root", str(tmp_path)]


def test_the_cli_follows_links_within_its_page_limit(cli, capsys):
    site, args = cli
    P._main([*args, "--max-pages", "3"])
    assert len(site.asked) == 3
    P._main(args)
    assert sorted(site.asked) == sorted(site.pages)
    assert capsys.readouterr().out.rstrip().endswith("sport=MBB orgs=1 remaining=0")


def test_one_process_of_several_gets_every_page_the_others_lead_to(cli):
    site, args = cli  # the pages found later are nobody's share, so a process that owned none would leave them
    P._main([*args, "--shard", "1/4"])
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
