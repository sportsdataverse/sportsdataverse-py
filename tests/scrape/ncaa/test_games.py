"""Every game page of a season: which games and tabs are asked for, and what is stored, refused or remembered."""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path

import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError, NotAvailableYetError
from sportsdataverse.mbb.mbb_ncaa_fetch import _PageServerError
from sportsdataverse.scrape.ncaa import games as G
from sportsdataverse.scrape.ncaa.bundle import is_captured, read_bundle
from sportsdataverse.scrape.ncaa.pages import page_file, stored_page

_ID = 18503  # softball D-I 2024-25 in the bundled id table
_INDEX = f"season_divisions/{_ID}/scoreboards"
_FILLER = "<!-- site chrome -->" * 600
_TABS = ("box_score", "team_stats", "individual_stats", "situational_stats", "play_by_play")
_NOT_POSTED = NotAvailableYetError("stats.ncaa.org has nothing at that address yet: 'Box score not available'")


def _tab(contest_id: str, tab: str, tabs: tuple = _TABS) -> str:
    """A game page as the site sends it (contest 122878, 2026-12-22): a link to every tab but the one shown."""
    links = "".join(f'<td><a href="/contests/{contest_id}/{t}">T</a></td>' for t in tabs if t != tab)
    return f"<html>{_FILLER}{links}</html>\n"


def _game(contest_id: str, tabs: tuple = _TABS) -> dict:
    return {f"contests/{contest_id}/{tab}": _tab(contest_id, tab, tabs) for tab in tabs}


def _board(day: str, *contest_ids: str, season_id: int = _ID) -> str:
    """A scoreboard's own lines (season 18503, 2026-12-22): season picker, date range, date shown, game links."""
    links = "".join(f'<a href="/contests/{c}/box_score">Box Score</a>' for c in contest_ids)
    return (
        f'<html>{_FILLER}<select name="season_division_id_select">'
        f'<option selected="selected" value="{season_id}">D-I</option></select><script>$("#game_date").val(\'{day}\');'
        f" minDate: '02/06/2025',\n maxDate: '02/08/2025'</script>{links}</html>"
    )


class _Site:
    """A fetcher over a dict; a value that is an exception is raised, a missing path is a 404."""

    def __init__(self, pages: dict) -> None:
        self.pages, self.asked, self.opened, self.closed = pages, [], 0, 0

    def __call__(self) -> _Site:
        self.opened += 1
        return self

    def fetch_html(self, path: str, *, force: bool = False) -> str:
        assert force  # the fetcher's own cache must not answer
        self.asked.append(path)
        page = self.pages.get(path, NoDataError("HTTP 404"))
        if isinstance(page, Exception):
            raise page
        return page

    def __exit__(self, *exc: object) -> None:
        self.closed += 1


@pytest.fixture(autouse=True)
def shuffled(monkeypatch) -> list:
    """Keeps the order given, and records that it would have been shuffled."""
    lists: list = []
    monkeypatch.setattr(G.random, "shuffle", lists.append)
    return lists


@pytest.fixture
def running(monkeypatch, tmp_path):
    """Call it with a day: season 2025 is running, today is that day, and what is on disk was stored the day before."""

    def on(today: date) -> None:
        file = page_file(G.in_season_dir(tmp_path / "softball", 2025), _INDEX)
        if file.exists():
            os.utime(file, (0, 0))

        class Day(date):
            @classmethod
            def today(cls) -> date:
                return today

            @classmethod
            def fromtimestamp(cls, stamp: float) -> date:
                return today if stamp else date(1970, 1, 1)

        monkeypatch.setattr(G, "date", Day)
        monkeypatch.setattr(G, "ncaa_academic_year", lambda sport, season=None: 2025)

    return on


def _no_pages(*contest_ids: str, answer: Exception = _NOT_POSTED) -> dict:
    return {f"contests/{c}/{tab}": answer for c in contest_ids for tab in ("box_score", "play_by_play")}


def _capture(site: _Site, ids: list, out, **kwargs) -> dict:
    return G.capture_games(ids, 2025, out=out / "softball", fetcher_factory=site, **kwargs)


def _stored(out, contest_id: str) -> dict:
    return read_bundle(out / "softball" / "raw" / "2025" / f"{contest_id}.json.gz")


def _season_site() -> _Site:
    pages = {_INDEX: _board("02/08/2025", "3")}
    days = (("02/06/2025", ("1", "2")), ("02/07/2025", ()), ("02/08/2025", ("3", "2")))  # game 2 was resumed
    for day, ids in days:
        month, dom, year = day.split("/")
        pages[G._scoreboard_path(_ID, G._as_date(f"{year}-{month}-{dom}"))] = _board(day, *ids)
    for contest_id in "123":
        pages |= _game(contest_id)
    return _Site(pages)


def _run(monkeypatch, site: _Site, out, *extra: str) -> None:
    monkeypatch.setattr(G, "_vendor_fetcher", lambda *a, **k: site())
    argv = ["--sport", "softball", "--season", "2025", "--out", str(out / "softball"), "--vendor", "v"]
    G._main([*argv, "--vendor-root", "r", *extra])


def test_a_season_is_found_from_its_scoreboards_and_captured_once(tmp_path, monkeypatch, capsys):
    site = _season_site()
    _run(monkeypatch, site, tmp_path)
    assert sorted(site.asked) == sorted(site.pages)  # each page once, also the game two days list
    assert "season=2025 games=3 boards_left=0 remaining=0" in capsys.readouterr().out
    bundle = _stored(tmp_path, "2")
    assert (bundle["league"], bundle["season"], tuple(bundle["pages"])) == ("softball", "2025", _TABS)
    assert bundle["pages"]["team_stats"] == site.pages["contests/2/team_stats"]
    assert bundle["urls"]["team_stats"] == "https://stats.ncaa.org/contests/2/team_stats"
    opened = site.opened
    _run(monkeypatch, site, tmp_path)
    assert site.opened == opened == site.closed  # nothing left, so no browser


@pytest.mark.parametrize(
    "wrong", [_board("02/08/2025", "3"), _board("02/06/2025", "7", season_id=18504)], ids=["day", "division"]
)
def test_a_day_that_did_not_load_keeps_the_season_open(tmp_path, monkeypatch, capsys, wrong):
    """The site answers a day it cannot show with another day; that day's games would be missed for good."""
    site = _season_site()
    path = next(p for p in site.pages if "02%2F06%2F2025" in p)
    right, site.pages[path] = site.pages[path], wrong
    _run(monkeypatch, site, tmp_path)
    assert "games=2 boards_left=1 remaining=1" in capsys.readouterr().out
    site.pages[path] = right
    _run(monkeypatch, site, tmp_path)
    assert "games=3 boards_left=0 remaining=0" in capsys.readouterr().out


def test_a_season_whose_first_scoreboard_is_missing_is_not_done(tmp_path, monkeypatch, capsys):
    _run(monkeypatch, _Site({}), tmp_path)
    assert "games=0 boards_left=1 remaining=1" in capsys.readouterr().out
    assert stored_page(tmp_path / "softball", _INDEX) is None


def test_days_that_never_load_do_not_keep_the_other_days_games_back(tmp_path, monkeypatch, capsys):
    site = _season_site()
    for path in [p for p in site.pages if "02%2F07%2F2025" in p or "02%2F08%2F2025" in p]:
        site.pages[path] = AssetFetchError("denied")  # two in a row halt the scoreboards
    _run(monkeypatch, site, tmp_path)
    assert "games=3 boards_left=2 remaining=2" in capsys.readouterr().out
    assert is_captured(tmp_path, "softball", "2025", "1")


def test_a_halted_run_still_says_what_is_left(tmp_path, monkeypatch, capsys):
    site = _season_site()
    site.pages |= {f"contests/{c}/box_score": AssetFetchError("denied") for c in "12"}
    with pytest.raises(SystemExit, match="BAN-SUSPECT"):
        _run(monkeypatch, site, tmp_path)
    assert "games=3 boards_left=0 remaining=3" in capsys.readouterr().out


def test_a_running_season_is_refused(tmp_path, monkeypatch):
    with pytest.raises(SystemExit):
        _run(monkeypatch, _Site({}), tmp_path, "--season", "2999")


def test_a_running_season_is_captured_up_to_two_weeks_ago_and_picked_up_later(tmp_path, monkeypatch, capsys, running):
    """Later days are left alone, and so is the game on the season's own page, which shows a day of its own choice."""

    site = _season_site()
    running(date(2025, 2, 21))
    _run(monkeypatch, site, tmp_path, "--in-season")
    assert "season=2025 games=2 boards_left=0 through=2025-02-07 remaining=0" in capsys.readouterr().out
    assert not [path for path in site.asked if "02%2F08%2F2025" in path or path.startswith("contests/3/")]
    running(date(2025, 2, 22))
    _run(monkeypatch, site, tmp_path, "--in-season")
    assert "season=2025 games=3 boards_left=0 through=2025-02-08 remaining=0" in capsys.readouterr().out
    assert sorted(site.asked) == sorted([*site.pages, _INDEX])  # the season's own page again, every other page once
    assert not (tmp_path / "softball" / "raw").exists()  # the finished season will start from nothing
    bundle = read_bundle(G.in_season_dir(tmp_path / "softball", 2025) / "raw" / "2025" / "1.json.gz")
    assert (bundle["league"], bundle["season"]) == ("softball", "2025")


def test_a_postseason_added_later_is_still_captured(tmp_path, monkeypatch, capsys, running):
    """The last day of the season is on its own page, and moves."""
    site = _season_site()
    whole = site.pages[_INDEX]
    site.pages[_INDEX] = whole.replace("maxDate: '02/08/2025'", "maxDate: '02/07/2025'")
    running(date(2025, 3, 1))
    _run(monkeypatch, site, tmp_path, "--in-season")
    assert "games=2 boards_left=0" in capsys.readouterr().out
    site.pages[_INDEX] = whole
    _run(monkeypatch, site, tmp_path, "--in-season")
    assert "games=2 boards_left=0" in capsys.readouterr().out  # the same day: several processes share the page
    running(date(2025, 3, 2))
    _run(monkeypatch, site, tmp_path, "--in-season")
    assert "games=3 boards_left=0" in capsys.readouterr().out


def test_a_first_page_that_cannot_be_renewed_is_kept(tmp_path, monkeypatch, capsys, running):
    """Without it no day is known: the new day would wait, and the run would count no games at all."""
    site = _season_site()
    running(date(2025, 2, 21))
    _run(monkeypatch, site, tmp_path, "--in-season")
    index, site.pages[_INDEX] = site.pages[_INDEX], AssetFetchError("denied")
    running(date(2025, 2, 22))
    _run(monkeypatch, site, tmp_path, "--in-season")
    assert "games=3 boards_left=0 through=2025-02-08 remaining=0" in capsys.readouterr().out
    site.pages[_INDEX], asked = index, site.asked.count(_INDEX)
    _run(monkeypatch, site, tmp_path, "--in-season")
    assert site.asked.count(_INDEX) == asked + 1  # kept with its age, so the next run tries again


def test_an_old_last_day_does_not_pass_for_the_end_of_the_season(tmp_path, monkeypatch, capsys, running):
    """Days may have been added since; the run is not finished until the page says so again."""
    site = _season_site()
    site.pages[_INDEX] = site.pages[_INDEX].replace("maxDate: '02/08/2025'", "maxDate: '02/07/2025'")
    running(date(2025, 3, 1))
    _run(monkeypatch, site, tmp_path, "--in-season")
    assert "games=2 boards_left=0 through=2025-02-15 remaining=0" in capsys.readouterr().out
    for answer in (AssetFetchError("denied"), _board("02/08/2025").replace("maxDate", "x")):
        site.pages[_INDEX] = answer
        running(date(2025, 3, 2))
        _run(monkeypatch, site, tmp_path, "--in-season")
        assert "games=2 boards_left=1 through=2025-02-16 remaining=1" in capsys.readouterr().out


def test_a_page_with_no_day_range_is_not_counted_as_a_missing_board(tmp_path, monkeypatch, capsys, running):
    """A season that has listed no day yet is the games=0 state, not an unfinished postseason."""
    site = _season_site()  # a whole page (keeps the minDate: marker) whose day range will not parse
    site.pages[_INDEX] = site.pages[_INDEX].replace("minDate: '02/06/2025',\n maxDate: '02/08/2025'", "minDate: ''")
    running(date(2025, 2, 21))
    _run(monkeypatch, site, tmp_path, "--in-season")
    out = capsys.readouterr().out
    assert "games=0 boards_left=0 through=2025-02-07 remaining=0" in out


def test_a_fall_sport_is_stored_under_its_academic_year_like_its_pages(tmp_path, monkeypatch):
    seen = []
    monkeypatch.setattr(G, "ncaa_academic_year", lambda sport, season=None: 2026)
    monkeypatch.setattr(G, "ncaa_season_division_id", lambda *a, **k: _ID)
    monkeypatch.setattr(G, "capture_games", lambda ids, season, out, **k: seen.append(out) or {})
    _run(monkeypatch, _season_site(), tmp_path, "--in-season")  # season 2025
    assert seen == [str(tmp_path / "softball" / "in_season" / "2026" / "softball")]


def test_a_running_season_without_a_settled_day_lists_no_games(tmp_path, monkeypatch, capsys, running):
    running(date(2025, 2, 10))
    _run(monkeypatch, _season_site(), tmp_path, "--in-season")
    assert "season=2025 games=0 boards_left=0 through=2025-01-27 remaining=0" in capsys.readouterr().out


def test_in_season_changes_nothing_for_a_finished_season(tmp_path, monkeypatch, capsys):
    _run(monkeypatch, _season_site(), tmp_path, "--in-season")
    assert "season=2025 games=3 boards_left=0 remaining=0" in capsys.readouterr().out


def test_max_games_stops_cleanly(tmp_path, monkeypatch, capsys):
    _run(monkeypatch, _season_site(), tmp_path, "--max-games", "1")
    assert "games=3 boards_left=0 remaining=2" in capsys.readouterr().out


def test_the_page_says_which_tabs_a_game_has(tmp_path):
    with_crew = (*_TABS, "officials")
    site = _Site({**_game("1", with_crew), **_game("2")})
    assert _capture(site, ["1", "2"], tmp_path)["captured"] == 2
    assert tuple(_stored(tmp_path, "1")["pages"]) == with_crew
    assert "contests/2/officials" not in site.asked


@pytest.mark.parametrize(
    "bad",
    [
        _tab("1", "team_stats")[:-9],  # cut off
        _tab("1", "box_score"),  # another tab of the game
        _tab("2", "team_stats"),  # another game
        "<html></html>",
        _tab("1", "team_stats").replace(_FILLER, ""),  # an error page in the site's frame
        NoDataError("HTTP 404"),  # the game's own page links to it
        AssetFetchError("denied"),
        _PageServerError("HTTP 500"),
    ],
)
def test_a_game_with_a_bad_tab_is_not_stored_and_is_asked_again(tmp_path, bad):
    site = _Site({**_game("1"), **_game("2")})
    good, site.pages["contests/1/team_stats"] = site.pages["contests/1/team_stats"], bad
    counts = _capture(site, ["1", "2"], tmp_path)
    assert (counts["captured"], counts["failed"]) == (1, 1)
    assert not is_captured(tmp_path, "softball", "2025", "1")
    site.pages["contests/1/team_stats"] = good
    assert _capture(site, ["1", "2"], tmp_path) == {"captured": 1, "skipped": 1, "unavailable": 0, "failed": 0}


def test_a_tab_the_site_says_it_has_not_is_stored_blank(tmp_path):
    site = _Site({**_game("1"), "contests/1/situational_stats": _NOT_POSTED})
    assert _capture(site, ["1"], tmp_path)["captured"] == 1
    pages = _stored(tmp_path, "1")["pages"]
    assert pages["situational_stats"] == "" and set(pages) == set(_TABS)
    assert site.asked.count("contests/1/situational_stats") == 2  # once more after the other games


@pytest.mark.parametrize("tab", ["box_score", "team_stats"])
def test_a_tab_that_was_only_out_for_a_moment_is_kept(tmp_path, tab):
    """The game's own page links to the tab, so one "not available" or 404 is not the last word."""
    site = _Site(_game("1"))
    fetch = site.fetch_html

    def out_once(path: str, *, force: bool = False) -> str:
        html = fetch(path, force=force)
        if path.endswith(tab) and site.asked.count(path) == 1:
            raise NoDataError("HTTP 404") if tab == "box_score" else _NOT_POSTED
        return html

    site.fetch_html = out_once
    assert _capture(site, ["1"], tmp_path)["captured"] == 1
    pages = _stored(tmp_path, "1")["pages"]
    assert set(pages) == set(_TABS) and all(pages.values())


def test_a_box_score_that_stays_a_404_though_the_game_links_to_it_is_not_stored_blank(tmp_path):
    site = _Site(_game("1"))
    del site.pages["contests/1/box_score"]
    assert _capture(site, ["1"], tmp_path)["failed"] == 1
    assert not is_captured(tmp_path, "softball", "2025", "1")


def test_a_game_with_plays_but_no_box_score_is_kept(tmp_path):
    site = _Site({**_game("1"), "contests/1/box_score": _NOT_POSTED})
    assert _capture(site, ["1"], tmp_path)["captured"] == 1
    pages = _stored(tmp_path, "1")["pages"]
    assert pages["box_score"] == "" and pages["play_by_play"] and set(pages) == set(_TABS)
    assert site.asked.count("contests/1/box_score") == 3


@pytest.mark.parametrize("answer", [_NOT_POSTED, NoDataError("Contest not found")])
def test_a_game_without_pages_is_remembered_once_the_site_is_shown_to_work(tmp_path, answer):
    site = _Site({**_no_pages("9", answer=answer), **_game("1")})
    assert _capture(site, ["9", "1"], tmp_path) == {"captured": 1, "skipped": 0, "unavailable": 1, "failed": 0}
    assert _stored(tmp_path, "9")["pages"] == {"box_score": "", "play_by_play": ""}


def test_games_without_pages_at_the_end_of_the_list_are_not_believed_in_an_outage(tmp_path):
    """The last few games left, and the site has none of its pages: none may be stored as blank."""
    site = _Site(_game("1"))
    _capture(site, ["1"], tmp_path)
    site.pages = _no_pages("1", "2", "3")
    with pytest.raises(SystemExit, match="OUTAGE"):
        _capture(site, ["1", "2", "3"], tmp_path)
    assert not is_captured(tmp_path, "softball", "2025", "2")
    site.pages |= _game("1")  # the site is back: a stored game loads again
    assert _capture(site, ["1", "2", "3"], tmp_path)["unavailable"] == 2


def test_a_season_with_only_games_without_pages_left_can_finish(tmp_path):
    rest = [str(n) for n in range(100, 125)]  # more than halt a run in an outage
    site = _Site({**_game("1"), **_no_pages(*rest)})
    _capture(site, ["1"], tmp_path)
    assert _capture(site, ["1", *rest], tmp_path) == {"captured": 0, "skipped": 1, "unavailable": 25, "failed": 0}


def _out_until(site: _Site, tabs: tuple, answers: int) -> None:
    """The site says "not available" for *tabs* until it was asked *answers* times for one of them."""
    fetch, asked = site.fetch_html, []

    def fetch_html(path: str, *, force: bool = False) -> str:
        html = fetch(path, force=force)
        if path.endswith(tabs):
            asked.append(path)
            if len(asked) <= answers:
                raise _NOT_POSTED
        return html

    site.fetch_html = fetch_html


@pytest.mark.parametrize("tabs", [_TABS, ("team_stats", "situational_stats")], ids=["whole site", "two tabs"])
@pytest.mark.parametrize("answers", [1, 5, 12, 18])
def test_what_a_short_outage_hid_is_not_stored_as_blank(tmp_path, tabs, answers):
    ids = [str(n) for n in range(1, 16)]
    site = _Site({path: page for i in ("0", *ids) for path, page in _game(i).items()})
    _capture(site, ["0"], tmp_path)
    _out_until(site, tabs, answers)
    for _ in range(3):  # a run may halt, and the next one resumes
        try:
            _capture(site, ["0", *ids], tmp_path)
        except SystemExit as halt:
            assert "OUTAGE" in str(halt)
    assert all(all(_stored(tmp_path, i)["pages"].values()) for i in ids)


def test_a_tab_that_stays_out_halts_the_run_and_stores_no_blank(tmp_path):
    ids = [str(n) for n in range(1, 16)]
    site = _Site({path: page for i in ("0", *ids) for path, page in _game(i).items()})
    _capture(site, ["0"], tmp_path)
    _out_until(site, ("team_stats",), 10**6)
    with pytest.raises(SystemExit, match="OUTAGE"):
        _capture(site, ["0", *ids], tmp_path)
    assert not any(is_captured(tmp_path, "softball", "2025", i) for i in ids)
    assert "contests/10/box_score" in site.asked and "contests/11/box_score" not in site.asked  # it stops early


def test_a_tab_that_is_out_when_a_season_starts_is_judged_by_another_season(tmp_path):
    ids = [str(n) for n in range(1, 16)]
    site = _Site({path: page for i in ("0", *ids) for path, page in _game(i).items()})
    G.capture_games(["0"], 2024, out=tmp_path / "softball", fetcher_factory=site)
    _out_until(site, ("team_stats",), 10**6)
    with pytest.raises(SystemExit, match="OUTAGE"):
        _capture(site, ids, tmp_path)
    assert not (tmp_path / "softball" / "raw" / "2025").exists()


def test_a_tab_only_one_stored_game_has_is_still_judged_by_that_game(tmp_path, monkeypatch):
    """Umpires in a season where one game of 61 has them: a sample of 50 may miss it."""
    monkeypatch.setattr(
        G.random, "sample", lambda files, k: sorted(files, key=lambda f: (f.name == "0.json.gz", f))[:k]
    )
    crew, ids = (*_TABS, "officials"), [str(n) for n in range(1, 61)]
    site = _Site({path: page for i in ids for path, page in _game(i).items()} | _game("0", crew) | _game("99", crew))
    _capture(site, ["0", *ids], tmp_path)
    _out_until(site, ("officials",), 10**6)
    with pytest.raises(SystemExit, match="OUTAGE"):
        _capture(site, ["99"], tmp_path)
    assert not is_captured(tmp_path, "softball", "2025", "99")


def test_two_refusals_in_a_row_while_asking_again_for_blanks_halt_the_run(tmp_path):
    ids = [str(n) for n in range(1, 6)]
    site = _Site({path: page for i in ("0", *ids) for path, page in _game(i).items()})
    _capture(site, ["0"], tmp_path)
    fetch = site.fetch_html

    def then_refuse(path: str, *, force: bool = False) -> str:
        html = fetch(path, force=force)
        if path.endswith("/team_stats") and "/0/" not in path:
            raise _NOT_POSTED if site.asked.count(path) == 1 else AssetFetchError("denied")
        return html

    site.fetch_html = then_refuse
    with pytest.raises(SystemExit, match="BAN-SUSPECT"):
        _capture(site, ids, tmp_path)
    assert [site.asked.count(f"contests/{i}/team_stats") for i in ids] == [2, 2, 1, 1, 1]


def test_a_tab_first_seen_blank_on_the_second_fetch_leaves_the_game_open(tmp_path):
    """The site comes back in the middle of a game: its team stats were asked for only once."""
    site = _Site({**_game("0"), **_game("1"), "contests/1/team_stats": _NOT_POSTED})
    _capture(site, ["0"], tmp_path)
    fetch = site.fetch_html

    def back_later(path: str, *, force: bool = False) -> str:
        html = fetch(path, force=force) if not path.endswith("1/team_stats") else ""
        if path in ("contests/1/box_score", "contests/1/play_by_play") and site.asked.count(path) == 1:
            raise _NOT_POSTED
        return html or fetch(path, force=force)

    site.fetch_html = back_later
    assert _capture(site, ["1"], tmp_path)["failed"] == 1
    assert not is_captured(tmp_path, "softball", "2025", "1")
    assert _capture(site, ["1"], tmp_path)["captured"] == 1  # blank twice, next to a game that has the tab


def test_a_tab_no_game_of_the_season_has_does_not_stop_it(tmp_path):
    ids = [str(n) for n in range(25)]
    site = _Site({path: page for i in ids for path, page in _game(i).items()})
    site.pages |= {f"contests/{i}/situational_stats": _NOT_POSTED for i in ids}
    assert _capture(site, ids, tmp_path)["captured"] == 25


def test_games_with_a_dead_link_do_not_keep_the_others_back(tmp_path):
    """A linked tab that is always a 404 is not the session's fault: the run goes on, the game stays open."""
    dead = [str(n) for n in range(1, 13)]
    site = _Site({path: page for i in ("0", *dead) for path, page in _game(i).items()})
    for i in dead:
        del site.pages[f"contests/{i}/team_stats"]
    site.pages |= _no_pages("99")
    _capture(site, ["0"], tmp_path)
    assert _capture(site, ["0", *dead, "99"], tmp_path) == {"captured": 0, "skipped": 1, "unavailable": 1, "failed": 12}
    assert sum(path.startswith("contests/0/") for path in site.asked) == len(_TABS) + 4  # two checks of the site


def test_a_server_that_only_fails_halts_the_run(tmp_path):
    ids = [str(n) for n in range(20)]
    site = _Site({f"contests/{i}/box_score": _PageServerError("HTTP 500") for i in ids})
    with pytest.raises(SystemExit, match="OUTAGE"):
        _capture(site, ids, tmp_path)
    assert len(site.asked) == 10


@pytest.mark.parametrize("damage", [b"", b"garbage", None])
def test_a_damaged_file_is_not_what_the_site_is_judged_by(tmp_path, monkeypatch, damage):
    monkeypatch.setattr(G.random, "sample", lambda items, n: sorted(items))
    site = _Site({**_game("1"), **_game("2"), **_no_pages("9")})
    _capture(site, ["1", "2"], tmp_path)
    file = tmp_path / "softball" / "raw" / "2025" / "1.json.gz"
    file.write_bytes(file.read_bytes()[:-20] if damage is None else damage)
    assert _capture(site, ["1", "2", "9"], tmp_path)["unavailable"] == 1


def test_a_day_another_process_stored_meanwhile_counts_as_open(tmp_path, monkeypatch, capsys):
    """This run knows no game of the first day; it must not call the season finished."""
    site = _season_site()
    path = next(p for p in site.pages if "02%2F06%2F2025" in p)
    right, site.pages[path] = site.pages[path], AssetFetchError("denied")
    fetch = site.fetch_html

    def racing(asked: str, *, force: bool = False) -> str:
        if asked.startswith("contests/"):
            G.capture_pages([path], out=tmp_path / "softball", fetcher_factory=_Site({path: right}))
        return fetch(asked, force=force)

    site.fetch_html = racing
    _run(monkeypatch, site, tmp_path)
    assert "games=3 boards_left=0 remaining=1" in capsys.readouterr().out


def test_games_are_taken_in_random_order(tmp_path, shuffled):
    """Two bad games would otherwise halt every run at the same place."""
    _capture(_Site({**_game("1"), **_game("2")}), ["1", "2"], tmp_path)
    assert shuffled == [["1", "2"]]


def test_an_outage_halts_and_remembers_nothing(tmp_path):
    ids = [str(i) for i in range(20)]
    site = _Site({f"contests/{i}/{tab}": _NOT_POSTED for i in ids for tab in _TABS})
    with pytest.raises(SystemExit, match="OUTAGE"):
        _capture(site, ids, tmp_path)
    assert not any(is_captured(tmp_path, "softball", "2025", i) for i in ids)
    assert site.closed == 1


def test_two_refused_games_in_a_row_halt_the_run_and_drop_the_games_said_to_have_none(tmp_path):
    site = _Site(
        {**_no_pages("9"), "contests/1/box_score": AssetFetchError("x"), "contests/2/box_score": AssetFetchError("x")}
    )
    with pytest.raises(SystemExit, match="BAN-SUSPECT"):
        _capture(site, ["9", "1", "2", "3"], tmp_path)
    assert not is_captured(tmp_path, "softball", "2025", "9")
    assert "contests/3/box_score" not in site.asked


def test_a_game_another_process_stored_meanwhile_is_not_overwritten(tmp_path):
    site = _Site({**_game("1"), **_game("2")})
    fetch = site.fetch_html

    def racing(path: str, *, force: bool = False) -> str:
        if path == "contests/1/play_by_play":  # the other process finishes both games just before this one
            for contest_id in "12":
                G.write_bundle(tmp_path, "softball", "2025", contest_id, dict.fromkeys(_TABS, "theirs"), {}, "t")
        return fetch(path, force=force)

    site.fetch_html = racing
    assert _capture(site, ["1", "2"], tmp_path)["skipped"] == 2
    assert _stored(tmp_path, "1")["pages"] == dict.fromkeys(_TABS, "theirs")
    assert not any(path.startswith("contests/2/") for path in site.asked)


def test_more_pages_replace_fewer_of_another_process_and_never_the_other_way(tmp_path):
    bundles = G._SeasonBundles(tmp_path.resolve() / "softball", "2025")
    none, some, full = ({"box_score": a, "team_stats": b} for a, b in (("", ""), ("page", ""), ("page", "page")))
    counts = dict.fromkeys(("captured", "skipped", "unavailable"), 0)
    for pages in (none, some, full, some, none, full):
        G._store_game(bundles, "1", pages, counts)
    assert _stored(tmp_path, "1")["pages"] == full
    assert counts == {"captured": 2, "skipped": 3, "unavailable": 1}


def test_real_bundle_round_trip_uses_the_callers_sport_directory(tmp_path):
    source = Path(__file__).resolve().parents[2] / "fixtures/ncaa/wbb_raw/wbb/raw/2015/385627.json.gz"
    capture = read_bundle(source)
    out = tmp_path / "nested" / "raw repo" / "wbb"
    counts = dict.fromkeys(("captured", "skipped", "unavailable"), 0)
    G._store_game(G._SeasonBundles(out, "2015"), "385627", capture["pages"], counts)
    stored = read_bundle(out / "raw/2015/385627.json.gz")
    for key in ("league", "season", "contest_id", "pages"):
        assert stored[key] == capture[key]
    assert counts["captured"] == 1
    site = _Site({})
    assert G.capture_games(["385627"], 2015, out=out, fetcher_factory=site)["skipped"] == 1
    assert site.opened == 0


def test_stored_pages_distinguish_missing_tabs_from_damaged_capture(tmp_path):
    import gzip
    import json

    source = Path(__file__).resolve().parents[2] / "fixtures/ncaa/wbb_raw/wbb/raw/2015/385627.json.gz"
    file = tmp_path / source.name
    bundle = read_bundle(source)
    assert G._stored_pages(file) is None
    assert G._stored_pages(source) == bundle["pages"]
    # An incomplete but readable contest is still useful.
    del bundle["pages"]["individual_stats"]
    file.write_bytes(gzip.compress(json.dumps(bundle).encode()))
    assert G._stored_pages(file) == bundle["pages"]
    for damaged in (bundle["pages"], {**bundle, "pages": list(bundle["pages"])}, {**bundle, "pages": bundle}):
        file.write_bytes(gzip.compress(json.dumps(damaged).encode()))
        assert G._stored_pages(file) is None
