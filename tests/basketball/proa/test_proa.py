"""ProA (BARMER 2. Basketball Bundesliga) wrappers over real saved answers, no network.

``site`` stands in for the three hosts at ``download``, so the runtime's own requests, checks and parsers all run.
"""

from __future__ import annotations

import copy
import json
import re
import warnings
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List

import polars as pl
import pytest

from sportsdataverse.basketball import proa
from sportsdataverse.basketball.proa import proa_parsers as P
from sportsdataverse.basketball.proa import proa_runtime as R
from sportsdataverse.errors import AssetFetchError, NoDataError

FIXTURES = Path(__file__).parents[2] / "fixtures" / "proa"
#: game id -> (season, league, home score, away score, periods)
GAMES = {
    90000: (2025, "BBL-Pokal", 79, 77, 4),
    101089: (2015, "ProA", 73, 71, 4),
    102766: (2017, "ProA", 125, 130, 6),
    105891: (2020, "ProA", 131, 125, 6),
    107444: (2021, "ProA", 93, 93, 4),
    2003393: (2026, "ProA", 110, 109, 6),
    2005820: (2027, "ProA", 91, 87, 4),
}
GAME_WRAPPERS = ("game", "periods", "box_players", "box_teams", "pbp", "shots")
FROM_SHOTS = pl.col("ft_made") + 2 * pl.col("fg2_made") + 3 * pl.col("fg3_made")


def _text(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


class Site:
    """The league's three hosts; ``pages`` holds the answers a test changes, ``sent`` every request."""

    def __init__(self) -> None:
        self.sent: List[Dict[str, Any]] = []
        self.pages: Dict[str, Any] = {}

    def answer(self, url: str, params: Any, data: Any) -> Any:
        path = url.split(".de", 1)[1]
        last = path.strip("/").split("/")[-1]
        if path == "/socket.io/" and data is None and "sid" in params:
            page = self.pages.get("history", None) or _text(f"history_{params['game']}.txt")
            return page.pop(0) if isinstance(page, list) else page
        if path in self.pages:
            return self.pages[path]
        if path == "/socket.io/":
            return "ok" if data else '0{"sid":"abc","upgrades":["websocket"],"pingInterval":25000}'
        if path.startswith("/init/"):
            return _text(f"init_{last}.json")
        if path.startswith("/lt/info/"):
            return _text(f"info_{last}.json")
        season = int(data["season"][-4:])
        names = {"spielplan": f"schedule_{season}", "tabelle-proa": f"standings_{season}"}
        kind = "player" if "spieler" in path else "team"
        return _text(f"{names.get(last, f'{kind}_{last}_{season}')}.html")

    def download(self, url: str, params: Any = None, data: Any = None, **kwargs: Any) -> Any:
        self.sent.append({"url": url, "params": dict(params or {}), "data": data, **kwargs})
        body = self.answer(url, params, data)
        status, text = (body, "") if isinstance(body, int) else (200, body)
        return SimpleNamespace(status_code=status, url=url, content=text.encode("utf-8"), headers={})


@pytest.fixture
def site(monkeypatch: pytest.MonkeyPatch) -> Site:
    fake = Site()
    monkeypatch.setattr(R, "download", fake.download)
    return fake


def _raw(game_id: int) -> Dict[str, Any]:
    return {
        "game_id": game_id,
        "init": json.loads(_text(f"init_{game_id}.json")),
        "info": json.loads(_text(f"info_{game_id}.json")),
        "history": P.packets(_text(f"history_{game_id}.txt"), game_id),
    }


# --------------------------------------------------------------------------------------------- the games
@pytest.mark.parametrize("game_id", sorted(GAMES))
def test_the_points_of_the_plays_are_the_box_score(game_id):
    raw = _raw(game_id)
    plays, players, teams = P.parse_proa_pbp(raw), P.parse_proa_box_players(raw), P.parse_proa_box_teams(raw)
    game = P.parse_proa_game(raw).row(0, named=True)
    assert teams["points"].to_list() == [game["home_score"], game["away_score"]]
    for frame in (plays.filter(pl.col("side").is_not_null()), players):
        assert dict(frame.group_by("team_id").agg(pl.col("points").sum()).rows()) == dict(
            teams.select("team_id", "points").rows()
        )
    scored = plays.filter(pl.col("points") > 0)
    assert scored["player_id"].null_count() == 0
    by_player = dict(scored.group_by("player_id").agg(pl.col("points").sum()).rows())
    assert by_player == {p: n for p, n in players.select("player_id", "points").rows() if n}


@pytest.mark.parametrize("game_id", sorted(GAMES))
def test_the_plays_give_the_other_box_columns_too(game_id):
    raw = _raw(game_id)
    plays = P.parse_proa_pbp(raw).filter(pl.col("player_id").is_not_null())
    event = pl.col("event")
    counted = plays.group_by("player_id").agg(
        fg3_made=(event == "three_made").sum(),
        fg2_att=event.is_in(["two_made", "two_missed"]).sum(),
        ft_att=event.is_in(["free_throw_made", "free_throw_missed"]).sum(),
        steals=(event == "steal").sum(),
        blocks=(event == "block").sum(),
        turnovers=((event == "turnover") | ((event == "foul") & pl.col("qualifier").eq_missing("offensive"))).sum(),
        fouls=(event == "foul").sum(),
        reb_tot=event.is_in(["rebound_defensive", "rebound_offensive"]).sum(),
    )
    columns = [c for c in counted.columns if c != "player_id"]
    box = P.parse_proa_box_players(raw).select("player_id", *columns)
    both = box.join(counted, on="player_id", how="left", suffix="_plays").fill_null(0)
    for c in columns:
        assert both[c].to_list() == both[f"{c}_plays"].to_list(), c


@pytest.mark.parametrize("game_id", sorted(GAMES))
def test_game_header(game_id):
    row = P.parse_proa_game(_raw(game_id)).row(0, named=True)
    assert (row["season"], row["league"], row["home_score"], row["away_score"], row["periods"]) == GAMES[game_id]
    assert row["home_team_id"] and row["away_team_id"] and row["home_coach"] and row["date"]


def test_the_newest_game_has_venue_and_officials():
    row = P.parse_proa_game(_raw(2005820)).row(0, named=True)
    assert (row["home_team"], row["away_team"]) == ("GIESSEN 46ers", "Artland Dragons")
    assert (row["date"], row["round"]) == (date(2026, 9, 25), "Hauptrunde")
    assert row["venue"] and row["city"] and row["capacity"] and len(row["officials"].split("; ")) >= 3
    old = P.parse_proa_game(_raw(101089)).row(0, named=True)
    assert old["venue"] is None and old["officials"] is None


def test_the_sites_own_period_error_is_a_warning_and_is_kept():
    with pytest.warns(UserWarning, match=r"period scores add up to \(110, 107\), its team box score to \(110, 109\)"):
        periods = P.parse_proa_periods(_raw(2003393))
    assert periods.height == 6 and periods["away_points"].sum() == 107
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        for game_id in set(GAMES) - {2003393}:
            P.parse_proa_periods(_raw(game_id))


def test_the_sites_own_running_score_is_kept():
    """Game 105891: three scoring plays carry a running score that is not the sum of the points so far."""
    wrong = {}
    for game_id in GAMES:
        plays = P.parse_proa_pbp(_raw(game_id)).with_columns(
            home=pl.when(pl.col("side") == "home").then("points").otherwise(0).cum_sum(),
            away=pl.when(pl.col("side") == "away").then("points").otherwise(0).cum_sum(),
        )
        off = (pl.col("home") != pl.col("home_score")) | (pl.col("away") != pl.col("away_score"))
        wrong[game_id] = plays.filter(off & (pl.col("points") > 0)).height
    assert {g: n for g, n in wrong.items() if n} == {105891: 3}


def test_clock_and_period_marks():
    plays = P.parse_proa_pbp(_raw(102766))
    starts = plays.filter(pl.col("event") == "period_start").group_by("period").agg(pl.col("seconds_left").max())
    assert dict(starts.rows()) == {1: 600, 2: 600, 3: 600, 4: 600, 5: 300, 6: 300}
    assert plays["event"].to_list().count("game_end") == 1
    assert plays["seq"].to_list() == list(range(1, plays.height + 1))
    row = plays.filter(pl.col("event") == "substitution").row(0, named=True)
    assert row["player_id"] and row["related_player_id"] and row["points"] == 0


def test_player_seconds_that_do_not_fill_the_game_are_a_warning():
    raw = _raw(2005820)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        for game_id in GAMES:
            P.parse_proa_box_players(_raw(game_id))
    next(x for x in raw["history"] if x[0] == 4)[24] += 5  # as in game 108932
    with pytest.warns(UserWarning, match="seconds add up to .*12005.*, not to 12000 a team"):
        P.parse_proa_box_players(raw)


def test_the_box_score_eras():
    old, new = P.parse_proa_box_players(_raw(101089)), P.parse_proa_box_players(_raw(2005820))
    assert old["reb_def"].null_count() == old.height and old["reb_tot"].sum() > 0
    assert (new["reb_def"] + new["reb_off"]).to_list() == new["reb_tot"].to_list()
    by_team = new.group_by("team_id").agg(pl.col("seconds").sum(), pl.col("starter").sum())
    assert by_team["seconds"].to_list() == [12000, 12000] and by_team["starter"].to_list() == [5, 5]


@pytest.mark.parametrize("game_id", sorted(GAMES))
def test_shots_lie_where_their_value_says(game_id):
    width = 470 if game_id == 102766 else 280
    raw = _raw(game_id)
    shots, box = P.parse_proa_shots(raw), P.parse_proa_box_teams(raw)
    assert shots.height == box["fg_att"].sum() and shots["made"].sum() == box["fg_made"].sum()
    assert shots["canvas_width"].unique().to_list() == [width] and shots["x"].null_count() == 0
    scale = 15 / width
    far = shots.with_columns(m=((pl.col("x") * scale - 7.5) ** 2 + (pl.col("y") * scale - 1.575) ** 2).sqrt())
    threes, twos = (far.filter(pl.col("shot_value") == n)["m"] for n in (3, 2))
    assert (threes > 6.3).mean() > 0.95 and (twos < 7.2).mean() > 0.95
    blocked = shots.filter("blocked")
    # 2003393: the site marks no shot as blocked for one of the five blocks (period 2, 04:37)
    unmarked = 1 if game_id == 2003393 else 0
    assert blocked["made"].sum() == 0 and blocked.height == box["blocks"].sum() - unmarked


# --------------------------------------------------------------------------------------------- the pages
#: season -> stage -> (games listed, games with an id)
SCHEDULES = {
    2015: {"regular": (240, 240), "playoffs": (24, 24)},
    2020: {"regular": (272, 232)},  # stopped in March 2020
    2021: {"regular": (203, 203), "playoffs": (23, 23)},
    2024: {"regular": (306, 306), "playoffs": (27, 27), "cup": (23, 23)},
    2027: {"regular": (306, 135), "cup": (16, 9)},
}


@pytest.mark.parametrize("season", sorted(SCHEDULES))
def test_schedule(site, season):
    games = proa.proa_schedule(season=season)
    got = games.group_by("stage").agg(pl.len(), pl.col("game_id").count().alias("ids"))
    assert {s: (n, ids) for s, n, ids in got.rows()} == SCHEDULES[season]
    assert games["season"].unique().to_list() == [season]
    assert games["game_id"].drop_nulls().is_unique().all()
    assert site.sent[0]["data"] == {"season": f"{season - 1}/{season}"}


@pytest.mark.parametrize("game_id", [101089, 105891, 107444, 2005820])
def test_schedule_and_game_agree(site, game_id):
    game = P.parse_proa_game(_raw(game_id)).row(0, named=True)
    listed = proa.proa_schedule(season=game["season"]).filter(pl.col("game_id") == game_id).row(0, named=True)
    for c in ("home_team_id", "away_team_id", "home_score", "away_score", "date"):
        assert listed[c] == game[c], c


def test_standings(site):
    now = proa.proa_standings(season=2027)
    assert now.height == 18 and now["rank"].to_list() == list(range(1, 19))
    assert (now["points_for"] - now["points_against"]).to_list() == now["point_diff"].to_list()
    assert now["points_for"].sum() == now["points_against"].sum()
    old = proa.proa_standings(season=2021)
    assert set(old["table"]) == {"Hauptrunde", "PlayOffs Gruppe 1", "PlayOffs Gruppe 2", "PlayOffs Finale"}
    assert old.filter(pl.col("table") == "Hauptrunde").height == 15


def test_team_page(site):
    roster = proa.proa_roster(team_id=421, season=2027)
    carter = roster.filter(pl.col("player_id") == 2004461).row(0, named=True)
    assert (carter["last_name"], carter["birth_date"], carter["height_cm"]) == ("Carter", date(1992, 5, 7), 193)
    assert set(roster["role"]) == {"player", "staff"} and roster["player_id"].is_unique().all()
    totals = proa.proa_team_players(team_id=421, season=2027)
    assert totals.height == 13 and totals.filter(pl.col("points") != FROM_SHOTS).height == 0
    assert totals["round"].unique().to_list() == ["Hauptrunde"]
    old = proa.proa_team_players(team_id=421, season=2015)
    assert old["reb_def"].null_count() == old.height and old["reb_tot"].null_count() == 0


def test_team_page_with_rows_of_nobody(site):
    """As on 25 of the site's 219 pages: an empty roster line, and season totals that do not link the player."""
    text = _text("team_421_2027.html")
    roster, totals = proa.proa_roster(421, 2027), proa.proa_team_players(421, 2027)
    body = text.index(">", text.index("<tbody", text.index('id="kader"'))) + 1
    names = re.findall(r'<a href="/teams/kader/spieler/\d+">(#\d+ [^<]+)</a>', text[text.index('id="stats"') :])

    def page(first="", last="", link="/teams/kader/spieler/"):
        """The page with one more roster line. The site's empty ones have a height, a weight and a position too."""
        cells = ["1", first, last, "", "", "", "2,05 m", "95 kg", "PF", "", f'<a href="{link}"></a>']
        return text[:body] + "<tr>" + "".join(f"<td>{cell}</td>" for cell in cells) + "</tr>" + text[body:]

    def unlinked(source, *new):
        for old, name in zip(names, new, strict=False):
            source = re.sub(rf'/spieler/\d+">{re.escape(old)}<', f'/spieler/">{name}<', source)
        return source

    path = "/teams/kader/421/"
    site.pages[path] = unlinked(page(), "#", "# Test Person")
    assert proa.proa_roster(421, 2027).equals(roster)
    odd, keys = proa.proa_team_players(421, 2027), ["player_id", "player_name", "jersey"]
    assert odd.head(2).select(keys).rows() == [(None, None, None), (None, "Test Person", None)]
    assert odd.drop(keys).equals(totals.drop(keys)) and odd.slice(2).equals(totals.slice(2))

    site.pages[path] = page(link="/teams/kader/spieler/7")  # an id without a name is somebody
    assert proa.proa_roster(421, 2027).filter(player_id=7).select("last_name", "height_cm").rows() == [(None, 205)]
    for row in ({"first": "Test"}, {"last": "Person"}, {"link": "/teams/"}):
        site.pages[path] = page(**row)
        with pytest.raises(AssetFetchError, match="roster row without its player link"):
            proa.proa_roster(421, 2027)
    changed = (
        unlinked(text, names[0]),  # with its number
        unlinked(text, names[0][4:]),  # without the "#"
        re.sub(rf"<a [^>]+>{re.escape(names[0])}", f"<a># {names[0][4:]}", text),  # without any link
        text.replace(f">{names[0]}<", "><"),  # without a name
    )
    for source in changed:
        assert source != text
        site.pages[path] = source
        with pytest.raises(AssetFetchError, match="stats row without its player"):
            proa.proa_team_players(421, 2027)

    # the whole page like that: its layout has changed
    site.pages[path] = unlinked(text, *(f"# {name}" for name in names))
    with pytest.raises(AssetFetchError, match="without a link to any player"):
        proa.proa_team_players(421, 2027)
    end = text.index("</tbody>", body)
    site.pages[path] = page()[: body + len(page()) - len(text)] + text[end:]
    with pytest.raises(AssetFetchError, match="a roster of empty lines only"):
        proa.proa_roster(421, 2027)


def test_the_saved_rosters_hold_no_full_birth_date_of_a_minor(site):
    for season in (2015, 2027):
        born = proa.proa_roster(team_id=421, season=season)["birth_date"]
        assert {(d.month, d.day) for d in born if d > date(2008, 12, 26)} <= {(1, 1)}


@pytest.mark.parametrize("blank", ["00000000", "19000000", "19920500"])
def test_a_placeholder_date_is_null(site, blank):
    site.pages["/teams/kader/421/"] = _text("team_421_2027.html").replace("19920507", blank)
    roster = proa.proa_roster(team_id=421, season=2027)
    assert roster.filter(pl.col("player_id") == 2004461)["birth_date"].to_list() == [None]
    site.pages["/spielplan/"] = _text("schedule_2027.html").replace("25.09.2026", "00.00.0000")
    assert proa.proa_schedule(season=2027)["date"].null_count() > 0


def test_awarded_and_unplayed_games_can_be_missing(site):
    """2020-21: 15 teams, 210 pairings, 203 listed; the standings count 204 games and give every team 30."""
    table = proa.proa_standings(season=2021).filter(pl.col("table") == "Hauptrunde")
    listed = proa.proa_schedule(season=2021).filter(pl.col("stage") == "regular")
    assert (listed.height, table["wins"].sum(), table["losses"].sum()) == (203, 204, 204)
    assert table["games"].unique().to_list() == [30]


def test_no_contact_details_are_read_or_saved(site):
    raw = json.dumps(proa.proa_roster(team_id=421, season=2027, return_parsed=False), ensure_ascii=False)
    for text in (raw, _text("team_421_2027.html"), _text("team_421_2015.html")):
        assert "@" not in text and "Tel:" not in text and "Fax:" not in text


def test_player_page(site):
    profile = proa.proa_player(player_id=57676, season=2026).row(0, named=True)
    assert (profile["last_name"], profile["birth_date"], profile["height_cm"]) == ("Benzing", date(1989, 1, 25), 210)
    assert len(profile["career"].split("; ")) == 9
    log = proa.proa_player_games(player_id=57676, season=2026)
    assert dict(log.group_by("round_code").len().rows()) == {None: 1, "HR": 34, "PO": 8}
    assert log.filter(pl.col("points") != FROM_SHOTS).height == 0


# --------------------------------------------------------------------------------------------- the runtime
def test_one_game_is_six_requests(site):
    raw = proa.proa_pbp(game_id=2005820, return_parsed=False)
    socket = f"{R.LIVE}/socket.io/"
    urls = [s["url"] for s in site.sent]
    assert urls == [f"{R.LIVE}/init/2005820", f"{R.API}/lt/info/2005820", *[socket] * 4]
    assert [s["data"] for s in site.sent[2:]] == [None, b"40", b'42["history","2005820"]', None]
    assert all(s["session"] is R.SESSION for s in site.sent) and R.SESSION.interval == 2.0
    assert P.parse_proa_pbp(raw).equals(proa.proa_pbp(game_id=2005820))


def test_an_old_game_without_a_whistle_is_over_at_the_end_of_its_last_period():
    """A few games up to 2017-18 are like that: their last mark is a period's end (1), not the game's (2)."""
    raw = copy.deepcopy(_raw(2005820))
    next(x for x in raw["history"] if x[0] == 3 and x[4] == 2)[4] = 1
    P.check_game(raw)
    for days in (0, 1):  # tonight's game, or already yesterday's in the user's time zone
        tonight = copy.deepcopy(raw)
        tonight["info"]["date"] = f"{date.today() - timedelta(days=days):%d.%m.%Y}"
        with pytest.raises(P._NotParsed, match="not finished"):
            P.check_game(tonight)
    for kind in (0, 1):  # a score or a play of an overtime whose end is missing: the last mark is the fourth quarter's
        overtime = copy.deepcopy(raw)
        [x for x in overtime["history"] if x[0] == kind][-1][2] = 5
        with pytest.raises(P._NotParsed, match="not finished"):
            P.check_game(overtime)
    tied = copy.deepcopy(raw)
    home, away = (next(x for x in tied["history"] if x[0] == 2 and x[2] == n) for n in (1, 2))
    away[3:12] = home[3:12]
    [x for x in tied["history"] if x[0] == 0][-1][5] = [x for x in tied["history"] if x[0] == 0][-1][4]
    with pytest.raises(P._NotParsed, match="not finished"):
        P.check_game(tied)


def _packets(rows: List[Any]) -> str:
    return "\x1e".join(f'42["2005820",{json.dumps(r)}]' for r in rows)


def test_plays_sent_again_after_the_whistle_are_left_out(site):
    """In 45 games of 2015-16 the last plays, or all, come once more under new ids, up to a second whistle."""
    alone = proa.proa_pbp(game_id=2005820, return_parsed=False)
    rows = P.packets(_text("history_2005820.txt"), 2005820)
    plays = [r for r in rows if r[0] in (1, 3)]
    again = [[r[0], r[1] + 10**6, *r[2:]] for r in plays[-200:]]
    whistle = next(i for i, r in enumerate(rows) if r[0] == 3 and r[4] == 2)
    site.pages["history"] = _packets([*rows[: whistle + 1], *again, *rows[whistle + 1 :]])
    assert proa.proa_pbp(game_id=2005820, return_parsed=False) == alone
    # the second copy has the right scores of the periods
    wrong = [*rows[:whistle], [*rows[whistle][:5], 0, 0]]
    site.pages["history"] = _packets([*wrong, *again, *rows[whistle + 1 :]])
    assert proa.proa_pbp(game_id=2005820, return_parsed=False) == alone
    # the second copy ends its last period twice, as a period and as the game
    twice = [x for r in again for x in ([[*r[:4], 1, *r[5:]], r] if r[0] == 3 and r[4] == 2 else [r])]
    site.pages["history"] = _packets([*wrong, *twice, *rows[whistle + 1 :]])
    assert proa.proa_pbp(game_id=2005820, return_parsed=False) == alone
    # a wrong score after the whistle does not replace a right one
    site.pages["history"] = _packets([*rows[: whistle + 1], [3, 10**8, 4, 0, 2, 0, 0], *rows[whistle + 1 :]])
    assert proa.proa_pbp(game_id=2005820, return_parsed=False) == alone
    # a play after the whistle that is not a copy
    foul = next(r for r in rows if r[0] == 1 and r[9] == 5)
    late = [1, 10**7, *foul[2:7], 999, *foul[8:]]
    site.pages["history"] = _packets([*rows[: whistle + 1], late, *again, *rows[whistle + 1 :]])
    with pytest.raises(AssetFetchError, match="1 plays after the first that are not a copy"):
        proa.proa_pbp(game_id=2005820)
    # a first whistle in the middle of the game: the plays up to it are not the whole game
    site.pages["history"] = _packets([*rows[: whistle - 50], [3, 1, 4, 0, 2, 0, 0], *rows[whistle - 50 :]])
    with pytest.raises(AssetFetchError, match="2 final whistles"):
        proa.proa_pbp(game_id=2005820)


def test_only_a_whole_first_copy_is_taken():
    whistle, basket = [3, 9, 4, 0, 2, 0, 0], [1, 1, 4, 1, 7, 0, 0, 5, 5, 3, 0, 0, 0, 1, 0, 0, 0, 0]
    away = [1, 2, 4, 2, *basket[4:]]
    box = [[2, 1, team, 0, 0, 0, 1, 1, 0, 0, 0, 0, *[0] * 9] for team in (1, 2)]
    once = [basket, whistle, away]
    assert P.first_copy(once) == once  # one whistle: as sent
    again = [[1, 3, *basket[2:]], [3, 8, *whistle[2:]]]
    with pytest.raises(P._NotParsed, match=r"\(2, 0\) points up to the first"):  # the away team's are missing
        P.first_copy([basket, whistle, *again, *box])
    with pytest.raises(P._NotParsed, match="unknown history row"):
        P.first_copy([[3, 1]])


@pytest.mark.parametrize("at, value", [(2, 3), (3, 12), (4, 0)])
def test_without_a_whistle_only_the_end_of_the_last_period_counts(at, value):
    raw = copy.deepcopy(_raw(2005820))
    mark = next(x for x in raw["history"] if x[0] == 3 and x[4] == 2)
    mark[2], mark[4] = 5, 1  # after overtime
    P.check_game(raw)
    mark[at] = value
    with pytest.raises(P._NotParsed, match="not finished"):
        P.check_game(raw)


def test_no_date_no_marks_or_two_whistles_are_not_a_finished_game():
    undated, bare, two = (copy.deepcopy(_raw(2005820)) for _ in range(3))
    next(x for x in undated["history"] if x[0] == 3 and x[4] == 2)[4] = 1
    undated["info"]["date"] = "N.N."
    bare["history"] = [x for x in bare["history"] if x[0] != 3]
    two["history"].append([3, 10**9, 4, 0, 2, 0, 0])
    for raw in (undated, bare, two):
        with pytest.raises(P._NotParsed, match="not finished"):
            P.check_game(raw)


def test_a_period_mark_id_that_comes_twice_is_refused():
    raw = copy.deepcopy(_raw(2005820))
    marks = [x for x in raw["history"] if x[0] == 3]
    marks[0][1] = marks[1][1]
    with pytest.raises(P._NotParsed, match="period mark ids"):
        P.check_game(raw)


def test_a_game_with_many_plays_sent_twice_is_refused():
    """In one game of 2014-15 a third of the plays come twice under new ids, without a second whistle."""
    raw = copy.deepcopy(_raw(2005820))
    plays = [x for x in raw["history"] if x[0] == 1]
    shots, others = ([x for x in plays if (x[9] in P.POINTS) == shot] for shot in (True, False))
    # rebounds, fouls and the like of one player look alike while the clock stands still, and so can two free throws
    raw["history"] += [[1, x[1] + 10**6, *x[2:]] for x in [*others, *shots[: len(shots) // 25]]]
    P.check_game(raw)
    raw["history"] += [[1, x[1] + 10**7, *x[2:]] for x in shots[: len(shots) // 10]]
    with pytest.raises(P._NotParsed, match="come twice under new ids"):
        P.check_game(raw)


def test_a_period_that_ends_twice_has_its_last_score():
    raw = copy.deepcopy(_raw(2005820))
    want = P.parse_proa_periods(raw)
    at = next(i for i, x in enumerate(raw["history"]) if x[0] == 3 and x[4] == 1)
    raw["history"].insert(at, [3, 10**7, *raw["history"][at][2:5], 0, 0])
    P.check_game(raw)
    assert P.parse_proa_periods(raw).equals(want)


@pytest.mark.parametrize("change", [("2", 3, None), ("8", 1, [])])
def test_a_value_of_an_unknown_form_is_refused(site, change):
    rows = P.packets(_text("history_2005820.txt"), 2005820)
    kind, at, value = int(change[0]), change[1], change[2]
    rows.append([8, 1])
    next(r for r in rows if r[0] == kind)[at] = value
    site.pages["history"] = _packets(rows)
    with pytest.raises(AssetFetchError, match="unknown form"):
        proa.proa_pbp(game_id=2005820)


def test_a_turnover_of_no_team_is_kept():
    raw = copy.deepcopy(_raw(2005820))
    play = next(x for x in raw["history"] if x[0] == 1)
    play[3:6], play[9:11] = [0, 0, 0], [15, 18]  # as in 1 to 3 games of most seasons
    P.check_game(raw)
    row = proa.parse_proa_pbp(raw).filter(pl.col("play_id") == play[1]).to_dicts()[0]
    assert (row["event"], row["qualifier"], row["side"], row["team_id"], row["points"]) == (
        "turnover",
        "shot_clock",
        None,
        None,
        0,
    )


def test_a_period_mark_can_have_the_id_of_a_play():
    raw = copy.deepcopy(_raw(2005820))
    next(x for x in raw["history"] if x[0] == 3)[1] = next(x[1] for x in raw["history"] if x[0] == 1)
    P.check_game(raw)


def test_player_lists_of_2014_15_are_accepted():
    raw = copy.deepcopy(_raw(2005820))
    raw["history"][5:5] = [[8, 1, *range(11)], [8, 2, *range(9)], [8, 7]]
    P.check_game(raw)


def test_the_updates_of_a_live_game_are_not_part_of_the_history(site):
    """While a game is played, the server sends its updates to every visitor, in the middle of the history asked for."""
    alone = proa.proa_pbp(game_id=2005820, return_parsed=False)
    body = _text("history_2005820.txt")
    live = [
        '42["2005955",[8,8151296]]',
        '42["2005955",[1,10841853,1,1,2004481,0,2,24,0,9,11,0,0,0,0,0,0,0]]',
        '42["2005955",[20]]',
        "42[2005955,[4,8151306,2,2003184,1,9,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]]",  # 33 games of 2022-23
    ]
    first, rest = body.split("\x1e", 1)
    site.pages["history"] = "\x1e".join([live[0], first, *live[1:], rest, live[1]])
    assert proa.proa_pbp(game_id=2005820, return_parsed=False) == alone
    # each update can also be an answer of its own, more often than a history is read
    site.pages["history"] = ["40\x1e" + live[0], *live * 2, body]
    assert proa.proa_pbp(game_id=2005820, return_parsed=False) == alone
    # an id in another spelling could be the game asked for, so it is refused, not left out
    for event in ("2005820", '"02005820"'):
        with pytest.raises(P._NotParsed, match="not of game 2005820"):
            P.packets(f"42[{event},[20]]", 2005820)


@pytest.mark.parametrize("short", GAME_WRAPPERS)
def test_game_wrappers(site, short):
    frame = getattr(proa, f"proa_{short}")(game_id="2005820")
    assert frame.schema == pl.Schema(P.SPECS[short]) and frame["game_id"].unique().to_list() == [2005820]
    pandas = getattr(proa, f"proa_{short}")(game_id=2005820, return_as_pandas=True)
    assert list(pandas.columns) == frame.columns and len(pandas) == frame.height


@pytest.mark.parametrize("short", sorted(P.SPECS))
@pytest.mark.parametrize("raw", [{}, None, [], "x", {"init": None}])
def test_a_malformed_record_is_a_typed_empty_frame(short, raw):
    parse = getattr(P, f"parse_proa_{short}")
    assert parse(raw).schema == pl.Schema(P.SPECS[short]) and parse(raw).height == 0
    assert parse(raw, columns=["not_there"]).columns[-1] == "not_there"
    assert list(parse(raw, return_as_pandas=True).columns) == list(P.SPECS[short])


def _drop(raw: Dict[str, Any], gone: Any) -> None:
    raw["history"] = [r for r in raw["history"] if not gone(r)]


def _shot(raw: Dict[str, Any], made: bool, team: int = 0) -> List[Any]:
    """A field goal."""
    plays = [x for x in raw["history"] if x[0] == 1 and P.POINTS.get(x[9], 0) > 1 and team in (0, x[3])]
    return next(x for x in plays if (x[13] == 1) == made)


def _others(raw: Dict[str, Any]) -> List[Any]:
    """The plays of a team that are not shots."""
    return [x for x in raw["history"] if x[0] == 1 and x[9] not in P.POINTS and x[3] in (1, 2)]


def _lose_a_free_throw(raw: Dict[str, Any]) -> None:
    line = next(x for x in raw["history"] if x[0] == 4 and x[7])
    line[7] -= 1


@pytest.mark.parametrize(
    "pick, at, value, lost",
    [
        (lambda r: _others(r)[0], 9, None, "kind"),
        (lambda r: _shot(r, made=False), 9, None, "kind"),
        (lambda r: _others(r)[0], 3, 44, "team"),
        (lambda r: _shot(r, made=False), 3, 0, "team"),
        (lambda r: _shot(r, made=False), 3, None, "team"),
        (lambda r: next(x for x in r["history"] if x[0] == 1 and x[9] == 2 and x[13] != 1), 3, 0, "team"),
    ],
)
def test_a_game_keeps_its_one_broken_play_with_that_field_empty(pick, at, value, lost):
    raw = copy.deepcopy(_raw(2005820))
    before = P.parse_proa_pbp(raw)
    play = pick(raw)
    play[at] = value
    P.check_game(raw)
    with pytest.warns(UserWarning, match=f"play {play[1]} has no valid {lost} at the site"):
        after = P.parse_proa_pbp(raw)
    empty = {"kind": ["event", "qualifier"], "team": ["side", "team_id"]}[lost]
    row = after.row(by_predicate=pl.col("play_id") == play[1], named=True)
    assert [row[c] for c in empty] == [None, None] and row["points"] == 0
    assert after.drop(empty).equals(before.drop(empty))
    assert after.filter(pl.col("play_id") != play[1]).equals(before.filter(pl.col("play_id") != play[1]))
    whole = P.parse_proa_shots(_raw(2005820))
    with warnings.catch_warnings(record=True) as told:
        warnings.simplefilter("always")
        shots = P.parse_proa_shots(raw)
    named = [w for w in told if f"play {play[1]} has no valid {lost} at the site" in str(w.message)]
    assert len(named) == (lost == "kind" or play[1] in whole["play_id"])
    if play[1] in whole["play_id"]:  # a miss of no team stays a shot, one without a kind cannot
        assert shots.height == whole.height - (lost == "kind")
        assert shots.filter(pl.col("play_id") == play[1])["side"].to_list() == [None] * (lost == "team")


@pytest.mark.parametrize("team", [0, None])
def test_a_play_of_no_team_that_is_no_shot_is_not_broken(team, recwarn):
    raw = copy.deepcopy(_raw(2005820))
    for play in _others(raw)[:2]:
        play[3] = team
    P.check_game(raw)
    P.parse_proa_pbp(raw)
    assert not [w for w in recwarn if "at the site" in str(w.message)]


@pytest.mark.parametrize(
    "change, match",
    [
        (lambda r: _drop(r, lambda x: x[0] == 3 and x[4] == 2), "not finished"),
        (lambda r: r["history"].insert(5, [8, 3, 77, 78]), "players of no team"),
        (lambda r: r["history"].append([8, next(x[1] for x in r["history"] if x[0] == 4)]), "took back"),
        (lambda r: _shot(r, made=True).__setitem__(3, 0), "a made shot of no team"),
        (lambda r: _shot(r, made=True).__setitem__(3, 44), "a made shot of no team"),
        (lambda r: _shot(r, made=True).__setitem__(9, None), "the plays add up to"),
        (lambda r: _shot(r, made=True, team=1).__setitem__(9, None), "the plays add up to"),
        (lambda r: _shot(r, made=True, team=2).__setitem__(9, None), "the plays add up to"),
        (lambda r: _others(r)[0].__setitem__(3, []), "its team is no number"),
        (lambda r: _shot(r, made=False).__setitem__(slice(3, 10, 6), [44, None]), "1 broken plays"),
        (lambda r: _shot(r, made=False).__setitem__(slice(3, 10, 6), [0, None]), "1 broken plays"),
        (lambda r: [x.__setitem__(9, None) for x in _others(r)[:2]], "2 broken plays"),
        (lambda r: (_others(r)[0].__setitem__(9, None), _lose_a_free_throw(r)), "the players' points add up to"),
        (lambda r: _drop(r, lambda x: x[0] == 2 and x[2] == 1), "no box score"),
        (lambda r: _drop(r, lambda x: x[0] == 4), "no box score"),
        (lambda r: _drop(r, lambda x: x[0] == 0), "last score None"),
        (lambda r: [x for x in r["history"] if x[0] == 0][-1].__setitem__(4, 90), r"last score \(90, 87\) is not"),
        (lambda r: r["info"].__setitem__("date", "31.02.2026"), "impossible date"),
        (lambda r: r["history"].append(next(x for x in r["history"] if x[0] == 1)), "play ids that come twice"),
        (lambda r: r["history"].append(next(x for x in r["history"] if x[0] == 4)), "player ids that come twice"),
        (lambda r: r["history"].append(next(x for x in r["history"] if x[0] == 2)), "a team's twice"),
        (lambda r: _drop(r, lambda x: True), "no live data"),
        (lambda r: r["history"].insert(5, [5, 77]), "unknown history row"),
        (lambda r: r["history"].insert(5, [1, 2, 3]), "unknown history row"),
        (lambda r: next(x for x in r["history"] if x[0] == 1).__setitem__(9, 99), "unknown play"),
        (lambda r: r["info"].__setitem__("season", "2025/2026"), "no single season"),
        (lambda r: r["init"]["teamB"].__setitem__("id", "421"), "no two teams"),
        (lambda r: r["init"].__setitem__("player", {}), "not in the game's own list"),
    ],
)
def test_a_game_that_is_not_whole_is_refused(change, match):
    P.check_game(_raw(2005820))
    raw = copy.deepcopy(_raw(2005820))
    change(raw)
    with pytest.raises(P._NotParsed, match=match) as err:
        P.check_game(raw)
    assert err.value.empty == (match == "no live data")


@pytest.mark.parametrize(
    "path, body, error, match",
    [
        ("/init/2005820", 404, NoDataError, "404"),
        ("/init/2005820", 403, AssetFetchError, "403"),
        ("/init/2005820", "<html>", AssetFetchError, "not JSON"),
        ("/socket.io/", 400, AssetFetchError, "not the history asked for"),
        ("/socket.io/", "<html>", AssetFetchError, "no socket.io handshake"),
        ("history", "\x1e".join(['42["2005820",[20]]'] * 7), NoDataError, "no live data"),
        ("history", '42["2005820",[20]]', AssetFetchError, "no end marks after 3 reads"),
        ("history", "2", AssetFetchError, "no end marks after 3 reads"),
        ("history", "\x1e".join(['42["90000",[20]]'] * 7), AssetFetchError, "no end marks after 10 reads"),
        ("history", '42["news",[20]]', AssetFetchError, "not of game 2005820"),
        ("history", "41", AssetFetchError, "unknown socket.io packet"),
    ],
)
def test_failed_game_answers(site, path, body, error, match):
    site.pages[path] = body
    with pytest.raises(error, match=match):
        proa.proa_game(game_id=2005820)


def test_a_page_for_something_else_is_refused(site):
    site.pages["/spielplan/"] = _text("schedule_2027.html")
    with pytest.raises(AssetFetchError, match="not 2023/2024"):
        proa.proa_schedule(season=2024)
    with pytest.raises(NoDataError, match="no season 2029/2030"):
        proa.proa_schedule(season=2030)
    site.pages["/spielplan/"] = "<html></html>"
    with pytest.raises(AssetFetchError, match="no season selector"):
        proa.proa_schedule(season=2027)
    site.pages["/teams/kader/999/"] = _text("team_421_2027.html")
    with pytest.raises(AssetFetchError, match="not the page of team 999"):
        proa.proa_roster(team_id=999, season=2027)
    site.pages["/teams/kader/spieler/1/"] = _text("player_57676_2026.html")
    with pytest.raises(AssetFetchError, match="not the page of player 1"):
        proa.proa_player(player_id=1, season=2026)


@pytest.mark.parametrize(
    "kind, old, new, match",
    [
        ("schedule", "Spieltag 1<", "Relegation 1<", "unknown kind of round"),
        ("schedule", "Ergebnis", "Resultat", "without"),
        ("schedule", "--:--", "tba", "unknown result"),
        ("standings", "DIFF.", "Quote", "unknown standings columns"),
    ],
)
def test_layout_drift_is_refused(kind, old, new, match):
    page = _text(f"{kind}_2027.html")
    assert old in page
    with pytest.raises(P._NotParsed, match=match):
        P.record_for(kind, page.replace(old, new), season=2027)


def test_an_unknown_player_has_no_data(site):
    page = _text("player_57676_2026.html")
    site.pages["/teams/kader/spieler/1/"] = page.replace("Vorname:", "").replace("/57676", "/")
    with pytest.raises(NoDataError, match="no player"):
        proa.proa_player(player_id=1, season=2026)


@pytest.mark.parametrize(
    "path, name, old, new, call",
    [
        ("/spielplan/", "schedule_2027", "25.09.2026", "31.02.2026", lambda: proa.proa_schedule(season=2027)),
        ("/teams/kader/421/", "team_421_2027", "19920507", "19920231", lambda: proa.proa_roster(421, 2027)),
    ],
)
def test_an_impossible_date_is_refused(site, path, name, old, new, call):
    page = _text(f"{name}.html")
    assert old in page
    site.pages[path] = page.replace(old, new)
    with pytest.raises(AssetFetchError, match="impossible date"):
        call()


@pytest.mark.parametrize("game_id", sorted(set(GAMES) - {105891}))  # there the box score has one more for each team
def test_the_passers_are_the_box_score_assists(game_id):
    """The site also credits a pass on a made free throw."""
    raw = _raw(game_id)
    passed = P.parse_proa_pbp(raw).filter((pl.col("points") > 0) & pl.col("related_player_id").is_not_null())
    teams = P.parse_proa_box_teams(raw)
    assert dict(passed.group_by("team_id").len().rows()) == dict(teams.select("team_id", "assists").rows())


def test_bad_arguments(site):
    for bad in ("abc", True, 1.5, -3):
        with pytest.raises(ValueError, match="must be an integer"):
            R._get(f"{R.SITE}/spielplan/", data={"season": bad})
    with pytest.raises(NoDataError, match="first season is 2014-15"):
        proa.proa_schedule(season=2014)
    with pytest.raises(TypeError, match="unsupported argument"):
        R._get(f"{R.SITE}/spielplan/", data={"season": 2027, "round": "ALL"})
    with pytest.raises(ValueError, match="not a ProA route"):
        R._get(f"{R.SITE}/news/")
    assert site.sent == []


def test_requests_name_the_client():
    assert R.SESSION.headers["User-Agent"] == "sportsdataverse-py"
