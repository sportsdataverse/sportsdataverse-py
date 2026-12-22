"""Every game page of a season: which games and tabs are asked for, and what is stored, refused or remembered."""

from __future__ import annotations

import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError, NotAvailableYetError
from sportsdataverse.mbb.mbb_ncaa_fetch import _PageServerError
from sportsdataverse.scrape.ncaa import games as G
from sportsdataverse.scrape.ncaa.bundle import is_captured, read_bundle
from sportsdataverse.scrape.ncaa.pages import stored_page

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


def _board(day: str, *contest_ids: str, first: str = "02/06/2025", last: str = "02/08/2025") -> str:
    """A scoreboard's own lines (season 18503, 2026-12-22): season picker, date range, date shown, game links."""
    links = "".join(f'<a href="/contests/{c}/box_score">Box Score</a>' for c in contest_ids)
    return (
        f'<html>{_FILLER}<select name="season_division_id_select"><option selected="selected" value="{_ID}">D-I</option>'
        f"<script>$(\"#game_date\").val('{day}'); minDate: '{first}',\n maxDate: '{last}'</script>{links}</html>"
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
def _in_order(monkeypatch):
    monkeypatch.setattr(G.random, "shuffle", lambda items: None)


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


def test_a_day_that_did_not_load_keeps_the_season_open(tmp_path, monkeypatch, capsys):
    """The site answers a day it cannot show with another day; that day's games would be missed for good."""
    site = _season_site()
    path = next(p for p in site.pages if "02%2F06%2F2025" in p)
    right, site.pages[path] = site.pages[path], _board("02/08/2025", "3")
    _run(monkeypatch, site, tmp_path)
    assert "games=2 boards_left=1 remaining=1" in capsys.readouterr().out
    site.pages[path] = right
    _run(monkeypatch, site, tmp_path)
    assert "games=3 boards_left=0 remaining=0" in capsys.readouterr().out


def test_a_season_whose_first_scoreboard_is_missing_is_not_done(tmp_path, monkeypatch, capsys):
    _run(monkeypatch, _Site({}), tmp_path)
    assert "games=0 boards_left=1 remaining=1" in capsys.readouterr().out
    assert stored_page(tmp_path / "softball", _INDEX) is None


def test_a_running_season_is_refused(tmp_path, monkeypatch):
    with pytest.raises(SystemExit):
        _run(monkeypatch, _Site({}), tmp_path, "--season", "2999")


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
    assert pages["situational_stats"] == "" and tuple(pages) == _TABS


def test_a_game_with_plays_but_no_box_score_is_kept(tmp_path):
    site = _Site({**_game("1"), "contests/1/box_score": _NOT_POSTED})
    assert _capture(site, ["1"], tmp_path)["captured"] == 1
    pages = _stored(tmp_path, "1")["pages"]
    assert pages["box_score"] == "" and pages["play_by_play"] and set(pages) == set(_TABS)
    assert site.asked.count("contests/1/box_score") == 1


@pytest.mark.parametrize("answer", [_NOT_POSTED, NoDataError("Contest not found")])
def test_a_game_without_pages_is_remembered_once_the_site_is_shown_to_work(tmp_path, answer):
    none = {f"contests/9/{tab}": answer for tab in ("box_score", "play_by_play")}
    site = _Site({**none, **_game("1")})
    assert _capture(site, ["9", "1"], tmp_path) == {"captured": 1, "skipped": 0, "unavailable": 1, "failed": 0}
    assert _stored(tmp_path, "9")["pages"] == {"box_score": "", "play_by_play": ""}


def test_an_outage_halts_and_remembers_nothing(tmp_path):
    ids = [str(i) for i in range(20)]
    site = _Site({f"contests/{i}/{tab}": _NOT_POSTED for i in ids for tab in _TABS})
    with pytest.raises(SystemExit, match="OUTAGE"):
        _capture(site, ids, tmp_path)
    assert not any(is_captured(tmp_path, "softball", "2025", i) for i in ids)
    assert site.closed == 1


def test_two_refused_games_in_a_row_halt_the_run_and_drop_the_games_said_to_have_none(tmp_path):
    none = {f"contests/9/{tab}": _NOT_POSTED for tab in ("box_score", "play_by_play")}
    site = _Site({**none, "contests/1/box_score": AssetFetchError("x"), "contests/2/box_score": AssetFetchError("x")})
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
                G.write_bundle(tmp_path, "softball", "2025", contest_id, {"box_score": "theirs"}, {}, "t")
        return fetch(path, force=force)

    site.fetch_html = racing
    assert _capture(site, ["1", "2"], tmp_path)["skipped"] == 2
    assert _stored(tmp_path, "1")["pages"] == {"box_score": "theirs"}
    assert not any(path.startswith("contests/2/") for path in site.asked)
