"""Hungarian NB I/A reader (``hunbasket``): the committed pages of ``tests/fixtures/hunbasket`` (see its README)."""

from __future__ import annotations

import gzip
import json
import re
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List

import polars as pl
import pytest
import yaml

import sportsdataverse.basketball.hunbasket as hb
from sportsdataverse.basketball.hunbasket import hunbasket_parsers as P
from sportsdataverse.basketball.hunbasket import hunbasket_runtime as R
from sportsdataverse.errors import AssetFetchError, NoDataError

FIX = Path(__file__).parents[2] / "fixtures" / "hunbasket"
#: Every fixture game with plays.
PLAYED = [
    "x1718_hun_960",
    "x1718_hun_ply_34",
    "x2122_whun_1441",
    "x2425_hun_76482",
    "x2425_whun_plya_117841",
    "x2526_hun_122723",
    "x2526_hun_122743",
    "x2526_hun_122809",
    "x2526_hun_122863",
    "x2526_hun_122887",
    "x2526_hun_123073",
    "x2526_hun_123077",
    "x2526_hun_ply_134707",
    "x2627_hun_134935",
]
#: Fixture games with a shot chart -> (attempts, dunks the chart leaves out).
CHARTED = {
    "x2122_whun_1441": (130, 0),
    "x2425_hun_76482": (133, 0),
    "x2425_whun_plya_117841": (134, 0),
    "x2526_hun_122723": (152, 6),
    "x2526_hun_122863": (122, 3),
    "x2526_hun_123077": (124, 3),
    "x2526_hun_ply_134707": (120, 2),
}


def _text(name: str) -> str:
    return gzip.decompress((FIX / f"{name}.gz").read_bytes()).decode("utf-8")


def _args(key: str) -> Dict[str, Any]:
    return {"season": 2000 + int(key[3:5]), "game_code": key[6:]}


class Site:
    """Stands in for ``download``: serves the fixtures by address and keeps what was asked for."""

    def __init__(self) -> None:
        self.asked: List[str] = []
        # the stage list of 2026-27 is no fixture: last season's under the new year stands in for it
        stages = _text("stages_x2526_hun.html").replace("2025/2026", "2026/2027").replace("x2526", "x2627")
        self.pages: Dict[str, str] = {"/menetrend/ferfi/x2627/hun": stages}
        self.status = 200

    def __call__(self, url: str, *, data: Any = None, **kwargs: Any) -> Any:
        assert kwargs["session"] is R.SESSION and kwargs["retry_statuses"] is R.RETRY_STATUSES
        path = url.removeprefix(R.HOST)
        self.asked.append(path)
        if data is not None:
            assert path == "/ajax/film.php" and data["f"] == "getShootchart"
            name = f"shots_{data['year']}_{data['gamecode']}.json"
            text = self.pages.get(path) or (_text(name) if (FIX / f"{name}.gz").exists() else "[]")
        else:
            text = self.pages.get(path) or _text(self._file(path))
        # bytes only: the site names no charset, so ``.text`` would be read as Latin-1
        return SimpleNamespace(status_code=self.status, content=text.encode("utf-8"), url=url)

    @staticmethod
    def _file(path: str) -> str:
        page, *rest = path.strip("/").split("/")
        if page in ("merkozes", "merkozes-esemenylista"):
            return f"{'game' if page == 'merkozes' else 'events'}_{rest[0]}_{rest[2]}.html"
        if page in ("csapat", "jatekos"):
            return f"{'team' if page == 'csapat' else 'player'}_{rest[0]}_{rest[2]}.html"
        name = {"menetrend": "stages", "menetrend-teljes": "schedule", "tabella": "standings"}[page]
        return f"{name}_{rest[1]}_{rest[2]}.html"


@pytest.fixture
def site(monkeypatch):
    fake = Site()
    monkeypatch.setattr(R, "download", fake)
    return fake


# ------------------------------------------------------------------------------ plays against the box score
@pytest.mark.parametrize("key", PLAYED)
def test_points_of_the_plays_equal_the_box_score(site, key):
    plays, box, teams = (f(**_args(key)) for f in (hb.hunbasket_pbp, hb.hunbasket_box_players, hb.hunbasket_box_teams))
    made = plays.group_by("side").agg(pl.col("points").sum()).drop_nulls()
    assert dict(made.iter_rows()) == dict(teams.select("side", "points").iter_rows())

    scored = plays.filter(pl.col("points") > 0).group_by("player_id").agg(pl.col("points").sum())
    boxed = box.filter(pl.col("points") > 0).select("player_id", "points")
    differ = set(scored.iter_rows()) ^ set(boxed.iter_rows())
    # the site files one player under two ids in this game: A73796 in the plays, A100313 in the box score
    assert differ == ({("A73796", 12), ("A100313", 12)} if key == "x1718_hun_960" else set())


@pytest.mark.parametrize("key", [k for k in PLAYED if k != "x1718_hun_960"])
def test_every_player_line_agrees_with_the_plays(site, key):
    plays, box = hb.hunbasket_pbp(**_args(key)), hb.hunbasket_box_players(**_args(key))
    n = Counter(plays.select("player_id", "event_type").iter_rows())
    for r in box.filter(~pl.col("is_team")).iter_rows(named=True):

        def count(*kinds: str) -> int:
            return sum(n[r["player_id"], k] for k in kinds)

        assert count("made_2pt") == r["close_made"] + r["mid_made"]
        assert (count("made_3pt"), count("made_ft"), count("made_ft", "missed_ft")) == (
            r["fg3_made"],
            r["ft_made"],
            r["ft_att"],
        )
        assert (count("rebound_off"), count("rebound_def")) == (r["reb_off"], r["reb_def"])
        assert (count("assist"), count("turnover")) == (r["assists"], r["turnovers"])
        assert (count("steal"), count("block")) == (r["steals"], r["blocks"])
        assert count("foul_drawn") == r["fouls_drawn"]
        tries = count("made_2pt", "missed_2pt", "made_3pt", "missed_3pt")
        if key.startswith("x1718"):  # that season a blocked shot is logged as ``blocked`` alone
            tries += count("blocked")
        assert tries == r["close_att"] + r["mid_att"] + r["fg3_att"]


@pytest.mark.parametrize("key", PLAYED)
def test_the_running_score_moves_by_the_points_of_each_play(site, key):
    score = (0, 0)
    for r in hb.hunbasket_pbp(**_args(key)).iter_rows(named=True):
        side = {"home": (r["points"], 0), "away": (0, r["points"])}.get(r["side"], (0, 0))
        score = (score[0] + side[0], score[1] + side[1])
        assert (r["home_score"], r["away_score"]) == score, r["play_no"]


def test_double_overtime(site):
    args = _args("x2526_hun_122723")
    assert hb.hunbasket_game(**args)["overtimes"].item() == 2
    periods, plays = hb.hunbasket_periods(**args), hb.hunbasket_pbp(**args)
    assert periods.select("home_points", "away_points").rows() == [
        (28, 10),
        (16, 24),
        (17, 17),
        (14, 24),
        (5, 5),
        (7, 12),
    ]
    by_period = plays.filter(pl.col("side").is_not_null()).pivot(
        "side", index="period", values="points", aggregate_function="sum"
    )
    assert by_period.sort("period").select("home", "away").rows() == periods.select("home_points", "away_points").rows()
    ends = plays.filter(pl.col("event_type").is_in(["period_end", "game_end"]))
    assert ends["event_type"].to_list() == ["period_end"] * 6 + ["game_end"]
    assert ends["period"].to_list() == [1, 2, 3, 4, 5, 6, 6]
    timed = plays.filter(pl.col("clock").is_not_null())
    length = pl.when(pl.col("period") <= 4).then(600).otherwise(300)
    assert timed.filter(pl.col("seconds_elapsed") + pl.col("seconds_left") != length).is_empty()
    assert plays["play_no"].to_list() == list(range(1, plays.height + 1))


def test_a_substitution_names_who_comes_in_and_who_goes_out(site):
    subs = hb.hunbasket_pbp(**_args("x2627_hun_134935")).filter(pl.col("event_type") == "substitution")
    assert subs.height > 20 and subs["player_id"].null_count() == subs["player_out_id"].null_count() == 0
    on = {
        s: set(g["player_id"])
        for (s,), g in hb.hunbasket_box_players(**_args("x2627_hun_134935")).filter(pl.col("starter")).group_by("side")
    }
    assert {len(v) for v in on.values()} == {5}
    for r in subs.iter_rows(named=True):
        assert r["player_out_id"] in on[r["side"]] and r["player_id"] not in on[r["side"]], r["play_no"]
        on[r["side"]] ^= {r["player_out_id"], r["player_id"]}


# ------------------------------------------------------------------------------------------ shots
@pytest.mark.parametrize("key", sorted(CHARTED))
def test_shots(site, key):
    shots, teams = hb.hunbasket_shots(**_args(key)), hb.hunbasket_box_teams(**_args(key))
    attempts, no_spot = CHARTED[key]
    assert (shots.height, shots["x"].null_count(), shots["y"].null_count()) == (attempts, no_spot, no_spot)
    assert attempts == teams.select(pl.sum_horizontal("close_att", "mid_att", "fg3_att")).sum().item()
    assert set(shots.filter(pl.col("x").is_null())["shot_type"]) <= {"dunk"}
    # home shoots at the left basket in every period, away at the right one
    side = shots.drop_nulls("x").group_by("side").agg(pl.col("x").mean())
    where = dict(side.iter_rows())
    assert where["home"] < 40 and where["away"] > 60
    # a three is farther from the basket than a two
    feet = shots.drop_nulls("x").with_columns(
        d=(
            ((pl.when(pl.col("side") == "home").then("x").otherwise(100 - pl.col("x")) - 5.6) * 0.28) ** 2
            + ((pl.col("y") - 50) * 0.15) ** 2
        ).sqrt()
    )
    far = dict(feet.group_by("shot_value").agg(pl.col("d").median()).iter_rows())
    assert far[2] < 4.5 < far[3]


def test_shots_of_one_second_keep_their_own_player(site):
    shots = hb.hunbasket_shots(**_args("x2425_whun_plya_117841"))
    assert shots.filter(pl.col("player_id") != pl.col("chart_player_id")).is_empty()


def test_two_misses_in_the_other_order_keep_their_own_place(site):
    shots = {r["play_no"]: r for r in hb.hunbasket_shots(**_args("x2526_hun_123077")).to_dicts()}
    assert [(shots[n]["player_id"], shots[n]["x"], shots[n]["y"]) for n in (119, 121)] == [
        ("A55090", 9.0, 60.0),
        ("A65252", 11.0, 59.0),
    ]


def test_a_chart_that_repeats_its_shots_reads_like_one_that_does_not(site):
    once = hb.hunbasket_shots(**_args("x2526_hun_123077"))
    site.pages["/ajax/film.php"] = json.dumps(json.loads(_text("shots_x2526_hun_123077.json")) * 4)
    assert hb.hunbasket_shots(**_args("x2526_hun_123077")).equals(once)


def test_a_chart_of_another_game_is_refused(site):
    site.pages["/ajax/film.php"] = _text("shots_x2122_whun_1441.json")
    with pytest.raises(AssetFetchError, match="does not match the plays"):
        hb.hunbasket_shots(**_args("x2526_hun_122723"))
    site.pages["/ajax/film.php"] = "<html>"
    with pytest.raises(AssetFetchError, match="not JSON"):
        hb.hunbasket_shots(**_args("x2526_hun_122723"))


def test_a_game_without_a_chart_or_plays_has_no_data(site):
    with pytest.raises(NoDataError, match="no shot chart"):
        hb.hunbasket_shots(**_args("x2627_hun_134935"))
    for wrapper in (hb.hunbasket_pbp, hb.hunbasket_shots):
        with pytest.raises(NoDataError, match="no plays"):
            wrapper(**_args("x0809_hun_632"))


# ------------------------------------------------------------------------------------ box score and header
def test_box_score_of_the_first_season_and_the_team_row(site):
    old = hb.hunbasket_box_teams(**_args("x0809_hun_632"))
    assert old["points"].to_list() == [101, 76] and set(old["off_rtg"]) == {0.0}
    args = _args("x2627_hun_134911")
    box, teams = hb.hunbasket_box_players(**args), hb.hunbasket_box_teams(**args)
    assert box.filter(pl.col("is_team")).height == 2
    assert box.filter(pl.col("is_team") != pl.col("player_id").is_null()).is_empty()
    assert box.group_by("side").agg(pl.col("starter").sum())["starter"].to_list() == [5, 5]
    summed = box.group_by("side").agg(pl.col("points", "reb_tot", "turnovers", "fouls", "assists").sum())
    assert set(summed.iter_rows()) == set(teams.select(summed.columns).iter_rows())


def test_game_header(site):
    row = hb.hunbasket_game(**_args("x2526_hun_ply_134707")).row(0, named=True)
    assert (row["stage"], row["game_no"], row["home_score"], row["away_score"]) == ("hun_ply", 134707, 82, 113)
    assert row["round"] and row["date"].year == 2026 and row["venue"] and row["referees"].count(";") == 2
    page, n = re.subn(
        r"2026\. 05\. 27", "-0001. 11. 30", _text("game_x2526_hun_ply_134707.html")
    )  # a day the site lacks
    assert n > 0
    site.pages["/merkozes/x2526/hun_ply/hun_ply_134707"] = page
    assert hb.hunbasket_game(**_args("x2526_hun_ply_134707"))["date"].to_list() == [None]


# ------------------------------------------------------------------------- season, clubs and players
def test_the_whole_season_reads_each_league_stage_once(site):
    # stand-ins with their own stage codes for the two stages that are not fixtures
    ply = _text("schedule_x2526_hun_ply.html")
    for stage in ("hun", "hun_plo"):
        page = ply.replace("/x2526/hun_ply/hun_ply_", f"/x2526/{stage}/{stage}_")
        site.pages[f"/menetrend-teljes/ferfi/x2526/{stage}"] = page
    games = hb.hunbasket_schedule(season=2026)
    assert Counter(games["stage"]) == {"hun": 40, "hun_ply": 40, "hun_plo": 40}
    assert games["game_code"].n_unique() == games.height
    assert sorted(site.asked) == sorted(
        ["/menetrend/ferfi/x2526/hun"] + [f"/menetrend-teljes/ferfi/x2526/{s}" for s in ("hun", "hun_plo", "hun_ply")]
    )


def test_a_second_phase_repeats_regular_season_games_which_count_once(site):
    games = hb.hunbasket_schedule(season=2013, league="whun")
    assert Counter(games["stage"]) == {"whun": 90, "whun_2phu": 32, "whun_2phl": 30, "whun_ply": 15, "whun_plya": 9}
    assert games["game_code"].n_unique() == games.height
    again = hb.hunbasket_schedule(season=2013, league="whun", stage="whun_2phl")
    repeats = again.filter(pl.col("game_code").str.contains(r"^whun_\d+$"))
    assert (again.height, repeats.height, repeats["date"].null_count()) == (60, 30, 30)
    # only games of the second phases themselves lack a date
    assert Counter(games.filter(pl.col("date").is_null())["stage"]) == {"whun_2phu": 13, "whun_2phl": 11}
    assert games["date"].drop_nulls().dt.year().is_between(2012, 2013).all()
    # the row with the date is kept, whichever stage the site lists first
    menu = _text("stages_x1213_whun.html")
    first = re.search(r'<option[^>]*value="whun"[^>]*>.*?</option>', menu, re.S)[0]
    site.pages["/menetrend/noi/x1213/whun"] = menu.replace(first, "").replace("</select>", first + "</select>")
    turned = hb.hunbasket_schedule(season=2013, league="whun")
    assert turned["stage"][0] != "whun" and turned.sort("game_code").equals(games.sort("game_code"))


@pytest.mark.parametrize("what", ["score", "date"])
def test_a_repeated_game_that_differs_is_refused(site, what):
    page = _text("schedule_x1213_whun_2phl.html")
    if what == "score":
        page, n = re.subn(r'(whun_789"[^>]*>\s*)72', r"\g<1>74", page)
    else:  # a day it did not have, and not the one in the other list
        page, n = page.replace("-0001. 11. 30.", "2012. 11. 30."), page.count("-0001. 11. 30.")
    assert n > 0
    site.pages["/menetrend-teljes/noi/x1213/whun_2phl"] = page
    with pytest.raises(AssetFetchError, match=r"whun_\d+ differs from the one in whun"):
        hb.hunbasket_schedule(season=2013, league="whun")


def test_a_playoff_game_can_have_a_regular_season_number(site):
    games = hb.hunbasket_schedule(season=2010, stage="hun_ply")
    assert Counter(c.rsplit("_", 1)[0] for c in games["game_code"]) == {"hun": 12, "hun_ply": 4}
    assert set(games["stage"]) == {"hun_ply"} and games["date"].null_count() == 0
    season = hb.hunbasket_schedule(season=2010)
    assert Counter(season["stage"]) == {"hun": 182, "hun_ply": 16, "hun_plya": 10}
    assert season["game_code"].n_unique() == season.height == 208


def test_schedule_with_games_to_come(site):
    games = hb.hunbasket_schedule(season=2027, stage="hun")
    assert (games.height, games["home_team_id"].n_unique()) == (182, 14)
    assert dict(games["status"].value_counts().iter_rows()) == {"final": 92, "scheduled": 90}
    assert games.filter((pl.col("status") == "final") != pl.col("home_score").is_not_null()).is_empty()
    assert games["date"].null_count() == 0


def test_a_score_is_final_only_when_the_game_can_be_over(site, monkeypatch):
    monkeypatch.setattr(P, "_today", lambda: "2026-05-27")  # the day of the last game
    games = hb.hunbasket_schedule(season=2026, stage="hun_ply")
    live = games.filter(pl.col("status") == "in_progress")
    assert 0 < live.height < games.height and live["home_score"].null_count() == 0
    assert set(live["date"].cast(pl.String)) == {"2026-05-27"}
    monkeypatch.undo()
    page = _text("schedule_x2526_hun_ply.html")
    level, n = re.subn(r"\b(\d+)(\s*[–-]\s*)\d+(\s*</a>)", r"\1\2\1\3", page)
    assert n > 0
    rec = P.record_for("schedule", level, {"season": 2026, "league": "hun", "stage": "hun_ply"})["schedule"]
    tied = [r for r in rec if r["home_score"] == r["away_score"]]
    assert tied and {r["status"] for r in tied} == {"in_progress"}


def test_a_schedule_cell_with_other_words_is_not_called_scheduled(site):
    page = _text("schedule_x2627_hun.html")
    site.pages["/menetrend-teljes/ferfi/x2627/hun"] = page.replace("Előzetes", "Elhalasztva", 1)
    games = hb.hunbasket_schedule(season=2027, stage="hun")
    assert dict(games["status"].value_counts().iter_rows()) == {"final": 92, "scheduled": 89, "Elhalasztva": 1}


def test_accented_names_survive(site):
    assert "NHSZ-Szolnoki Olajbányász" in set(hb.hunbasket_standings(season=2026)["team"])


def test_one_stage_the_site_lists_twice_is_reported(site):
    with pytest.warns(UserWarning, match="2 groups under 'whun'"):
        games = hb.hunbasket_schedule(season=2014, league="whun", stage="whun")
    assert games.height == 32


def test_a_stage_the_site_lists_twice_is_reported(site):
    stages = hb.hunbasket_stages(season=2014, league="whun")
    assert dict(stages.filter(pl.col("is_league")).select("stage", "groups").iter_rows()) == {
        "whun": 2,
        "whun_ply": 1,
        "whun_plya": 1,
    }
    assert set(stages.filter(~pl.col("is_league"))["stage"]) == {"whun_cup", "wmel", "wmel_ply"}
    for stage in ("whun_ply", "whun_plya"):
        page = _text("schedule_x1314_whun.html").replace("/x1314/whun/whun_", f"/x1314/{stage}/{stage}_")
        site.pages[f"/menetrend-teljes/noi/x1314/{stage}"] = page
    with pytest.warns(UserWarning, match="lists 2 groups under 'whun'"):
        games = hb.hunbasket_schedule(season=2014, league="whun")
    assert games.filter(pl.col("stage") == "whun").height == 32


def test_standings_balance(site):
    table = hb.hunbasket_standings(season=2026)
    assert table["rank"].to_list() == list(range(1, 15)) and set(table["games"]) == {26}
    assert table["points_for"].sum() == table["points_against"].sum()
    assert table["wins"].sum() == table["losses"].sum() == 182
    assert table["streak"].str.contains(r"^[WL]\d+$").all()


def test_roster_and_player(site):
    roster = hb.hunbasket_roster(season=2027, team_id=9003)
    assert roster.height == 14 and roster["player_id"].n_unique() == 14 and roster["height_cm"].min() > 170
    assert hb.hunbasket_roster(season=2009, team_id=9003)["height_cm"].null_count() == 18  # not filled in back then
    page = re.sub(r">\s*1996\s*</td>", ">-000</td>", _text("team_x2627_9003.html"), count=1)  # a year the site lacks
    site.pages["/csapat/x2627/hun/9003/-"] = page
    assert (
        hb.hunbasket_roster(season=2027, team_id=9003)["birth_year"].null_count()
        == roster["birth_year"].null_count() + 1
    )
    bio = hb.hunbasket_player(season=2018, player_id="A53266").row(0, named=True)
    assert (bio["birth_year"], bio["height_cm"], bio["team_id"], bio["nationality"]) == (1995, 195, 9002, "HUN")
    career = hb.hunbasket_player_career(season=2018, player_id="A53266")
    regular = career.filter(pl.col("part") == "regular")
    assert (regular.height, regular["games"].sum(), regular["points"].sum()) == (13, 259, 4385)
    assert set(career["part"]) <= {"regular", "second_phase", "playoff", "cup"}
    made = pl.col("fg2_made") * 2 + pl.col("fg3_made") * 3 + pl.col("ft_made")
    assert career.filter(made != pl.col("points")).is_empty()


def test_a_player_page_without_a_club_or_a_career(site):
    """The site links such a player to ``/csapat/x1718/hun//``, and has no career tabs for one without statistics."""
    path, args = "/jatekos/x1718/hun/A53266/-", {"season": 2018, "player_id": "A53266"}
    page, career = _text("player_x1718_A53266.html"), hb.hunbasket_player_career(**args)
    no_club, n = re.subn(r'(player-header-team">\s*<a href="[^"]*/hun/)[^"]*" title="[^"]*"', r'\1/" title=""', page)
    no_club, m = re.subn(r"<strong>1995</strong>", "<strong>-000</strong>", no_club)
    assert (n, m) == (1, 1)
    site.pages[path] = no_club
    bio = hb.hunbasket_player(**args).row(0, named=True)
    assert (bio["team_id"], bio["team"], bio["birth_year"], bio["height_cm"]) == (None, None, None, 195)
    assert hb.hunbasket_player_career(**args).equals(career)
    tabs, table = page.index('<div class="player-tabs">'), page.index("<table")
    # an empty tab box below the season's tables, or no table at all, also with the career's first heading in a headline
    news = "<h3>Szezon előtti interjú</h3></body></html>"
    empty = page[:tabs] + '<div class="player-tabs"></div>'
    for body in (empty + "</body></html>", page[:table] + "</body></html>", empty + news, page[:table] + news):
        site.pages[path] = body
        assert hb.hunbasket_player(**args).height == 1
        assert hb.hunbasket_player_career(**args).is_empty()
    # a page that is cut off, one without the tab box, and one whose tabs have other ids
    for body in (page[:table], page[:tabs], page[:tabs] + "</body></html>", page.replace('id="tab-', 'id="')):
        site.pages[path] = body
        with pytest.raises(AssetFetchError, match="career tabs changed"):
            hb.hunbasket_player_career(**args)
    # a career in another form is a changed page, not a player without a career
    other = re.sub(r"<(/?)(?:table|tr|td|th)\b", r"<\1div", page.replace("player-tabs", "x").replace('"tab-', '"x-'))
    for body in (other, other.replace("Szezon", "Idény"), re.sub("season-col|mode-sum", "y", other)):
        site.pages[path] = body
        with pytest.raises(AssetFetchError, match="career tabs changed"):
            hb.hunbasket_player_career(**args)
    row = re.search(r"<td>\s*2017/2018.*?</tr>", page, re.S)[0]
    site.pages[path] = page.replace(row, re.sub(r"(/hun/|x1718-)9002", r"\1", row))
    with pytest.raises(AssetFetchError, match="no club id"):  # a career row always has its club
        hb.hunbasket_player_career(**args)


# ------------------------------------------------------------------------------------- wrong answers
def test_the_site_answers_an_unknown_season_with_the_current_one(site):
    page = _text("schedule_x2627_hun.html")
    site.pages["/menetrend-teljes/ferfi/x2526/hun"] = page
    with pytest.raises(NoDataError, match="2025/2026.*answered 2026/2027"):
        hb.hunbasket_schedule(season=2026, stage="hun")
    with pytest.raises(NoDataError, match="first season"):
        hb.hunbasket_schedule(season=2008)
    assert len(site.asked) == 1


def test_an_unknown_game_or_club_has_no_data(site):
    with pytest.raises(NoDataError, match="no page for game hun_999999 in stage hun"):
        hb.hunbasket_game(season=2026, game_code="hun_999999")
    with pytest.raises(NoDataError, match="roster is empty"):
        hb.hunbasket_roster(season=2026, team_id=99999)


def test_a_page_of_another_game_stage_or_player_is_refused(site):
    site.pages["/merkozes/x2526/hun/hun_1"] = _text("game_x2526_hun_122723.html")
    site.pages["/merkozes-esemenylista/x2526/hun/hun_1"] = _text("events_x2526_hun_122723.html")
    for wrapper in (hb.hunbasket_game, hb.hunbasket_pbp):
        with pytest.raises(AssetFetchError, match="hun_1\\b"):
            wrapper(season=2026, game_code="hun_1")
    with pytest.raises(NoDataError, match="no table"):
        hb.hunbasket_standings(season=2026, stage="hun_ply")
    site.pages["/tabella/ferfi/x2526/hun_plo"] = _text("standings_x2526_hun.html")
    with pytest.raises(AssetFetchError, match="of stage"):
        hb.hunbasket_standings(season=2026, stage="hun_plo")
    site.pages["/jatekos/x2526/hun/A1/-"] = _text("player_x2627_A441088.html")
    with pytest.raises(NoDataError, match="no page"):
        hb.hunbasket_player(season=2026, player_id="A1")


def test_an_unfinished_game_is_refused(site):
    path, page = "/merkozes/x2627/hun/hun_134911", _text("game_x2627_hun_134911.html")
    site.pages[path], n = re.subn(r"112(\D+?)71", r"0\g<1>0", page, count=1)
    assert n == 1
    with pytest.raises(AssetFetchError, match="not finished"):
        hb.hunbasket_game(**_args("x2627_hun_134911"))
    # two minutes to go, with a score that adds up
    site.pages[path], n = re.subn(r"(>112</td>\s*<td>)200<", r"\g<1>190<", page)
    assert n == 1
    with pytest.raises(AssetFetchError, match="190 of 200 minutes"):
        hb.hunbasket_game(**_args("x2627_hun_134911"))
    site.pages[path] = re.sub(r"112(\D+?)71", r"110\g<1>71", page, count=1)
    with pytest.raises(AssetFetchError, match="the final score is 110"):
        hb.hunbasket_game(**_args("x2627_hun_134911"))
    events = _text("events_x2627_hun_134935.html")
    assert events.count("Negyed vége") == 4
    head, tail = events.rsplit("Negyed vége", 1)
    site.pages["/merkozes-esemenylista/x2627/hun/hun_134935"] = head + "10. perc" + tail
    path, page = "/merkozes/x2627/hun/hun_134935", _text("game_x2627_hun_134935.html")
    site.pages[path] = page.replace("<td>200</td>", "<td>190</td>")
    with pytest.raises(AssetFetchError, match="190 of 200 minutes"):
        hb.hunbasket_pbp(**_args("x2627_hun_134935"))


def test_plays_without_the_end_mark_are_checked_against_the_match_page(site):
    plays = hb.hunbasket_pbp(**_args("x2526_hun_122809"))
    assert site.asked == ["/merkozes-esemenylista/x2526/hun/hun_122809", "/merkozes/x2526/hun/hun_122809"]
    last = plays.row(-1, named=True)
    assert (last["event_type"], last["home_score"], last["away_score"]) == ("game_end", 84, 71)
    site.pages["/merkozes/x2526/hun/hun_122809"] = _text("game_x2526_hun_999999.html").replace("999999", "122809")
    with pytest.raises(AssetFetchError, match="lack the end mark, and"):
        hb.hunbasket_pbp(**_args("x2526_hun_122809"))


def test_a_clock_that_runs_on_gets_the_real_period(site):
    # one overtime; the site prints the third quarter as Q2 / 10:00-20:00, the fourth as Q3 and the overtime as Q4
    args = _args("x2526_hun_123073")
    plays, periods = hb.hunbasket_pbp(**args), hb.hunbasket_periods(**args)
    assert plays.filter(pl.col("event_type") == "period_end")["period"].to_list() == [1, 2, 3, 4, 5]
    points = plays.filter(pl.col("points") > 0).group_by("period", "side").agg(pl.col("points").sum())
    want = {(r["period"], s): r[f"{s}_points"] for r in periods.to_dicts() for s in ("home", "away")}
    assert {(p, s): n for p, s, n in points.iter_rows()} == want
    assert plays.filter(~pl.col("seconds_left").is_between(0, 600)).is_empty()


def test_a_play_typed_in_late_gets_its_own_period(site):
    # printed Q3 / 44:21, counted back from the start of the third quarter: 4:21 of the first
    late = hb.hunbasket_pbp(**_args("x2526_hun_122743")).filter(pl.col("play_no") == 244).row(0, named=True)
    assert (late["event_type"], late["period"], late["clock"]) == ("made_ft", 1, "04:21")
    # printed Q3 / 59:25 to 59:36, and the period scores say the third quarter is right: only the clock is unknown
    odd = hb.hunbasket_pbp(**_args("x2526_hun_122863"))
    odd = odd.filter(pl.col("clock").is_null() & pl.col("team_id").is_not_null())
    assert (odd.height, set(odd["period"])) == (5, {3})


def test_a_second_before_the_game_is_no_clock():
    # Q1 / 59:48 would be 12 seconds before the start
    plays = [
        {"site_period": 1, "site_clock": c, "event_type": "foul_drawn", "points": 0, "side": "home"} for c in (60, 3588)
    ]
    assert P._set_time(plays, []) == []
    assert [(p["period"], p["clock"], p["seconds_left"]) for p in plays] == [(1, "01:00", 540), (None, None, None)]


def test_a_mid_range_shot_is_its_own_type(site):
    page = _text("events_x2526_hun_122743.html").replace("sikeres közeli", "sikeres középtávoli", 1)
    site.pages["/merkozes-esemenylista/x2526/hun/hun_122743"] = page
    shot = hb.hunbasket_pbp(**_args("x2526_hun_122743")).filter(pl.col("shot_type") == "mid_range").to_dicts()
    assert [(s["event_type"], s["made"], s["points"]) for s in shot] == [("made_2pt", True, 2)]


def test_a_period_that_contradicts_the_site_is_null_with_a_warning(site):
    page = _text("events_x2526_hun_122723.html")
    assert page.count("(28-10") == 1
    site.pages["/merkozes-esemenylista/x2526/hun/hun_122723"] = page.replace("(28-10", "(27-10")
    for read in (hb.hunbasket_pbp, hb.hunbasket_shots):
        with pytest.warns(UserWarning, match=r"period\(s\) \[1\]"):
            rows = read(**_args("x2526_hun_122723"))
        assert rows["period"].null_count() > 0 and set(rows["period"].drop_nulls()) == {2, 3, 4, 5, 6}
        unsure = rows.filter(pl.col("period").is_null())
        assert unsure.select("clock", "seconds_elapsed", "seconds_left").null_count().row(0) == (unsure.height,) * 3


def test_a_stand_in_id_becomes_the_id_of_the_box_score(site):
    args = _args("x2526_hun_122887")
    box, plays, shots = hb.hunbasket_box_players(**args), hb.hunbasket_pbp(**args), hb.hunbasket_shots(**args)
    assert "SPIv-3" in _text("events_x2526_hun_122887.html")
    assert set(plays["player_id"].drop_nulls()) <= set(box["player_id"].drop_nulls())
    his = plays.filter(pl.col("player_name") == "Avery Jr. Marchelus Leonard")
    assert set(his["player_id"]) == {"A783459"}
    assert (shots.height, shots["x"].null_count()) == (133, 0)


def test_the_id_of_nobody_is_null():
    items = [P._dom(f'<div><img src="/img/profile/{i}.png"></div>') for i in ("0", "SPIv-3", "A53266")]
    assert [P._player_id(i) for i in items] == [None, "SPIv-3", "A53266"]


def test_period_scores_that_do_not_add_up_are_null_and_the_box_score_stays(site):
    args = {"season": 2026, "game_code": "hun_ply_134269"}
    assert hb.hunbasket_game(**args).select("home_score", "away_score").row(0) == (73, 84)
    assert hb.hunbasket_box_teams(**args)["points"].to_list() == [73, 84]
    with pytest.warns(UserWarning, match="period scores"):
        periods = hb.hunbasket_periods(**args)
    assert (periods.height, periods["home_points"].null_count(), periods["away_points"].null_count()) == (4, 4, 4)


def test_a_listed_stage_that_does_not_answer_is_not_skipped(site):
    ply = _text("schedule_x2526_hun_ply.html")
    site.pages["/menetrend-teljes/ferfi/x2526/hun"] = ply.replace("/x2526/hun_ply/hun_ply_", "/x2526/hun/hun_")
    site.pages["/menetrend-teljes/ferfi/x2526/hun_plo"] = _text("schedule_x2627_hun.html")  # another season's page
    with pytest.raises(AssetFetchError, match="lists this stage"):
        hb.hunbasket_schedule(season=2026)


def test_layout_drift_is_refused(site):
    page = _text("game_x2526_hun_122723.html")
    site.pages["/merkozes/x2526/hun/hun_122723"] = page.replace("O.RTG", "ORTG")
    with pytest.raises(AssetFetchError, match="header changed"):
        hb.hunbasket_box_players(**_args("x2526_hun_122723"))
    # two stat groups that change places keep the same S K % labels
    site.pages["/merkozes/x2526/hun/hun_122723"] = page.replace(">Közeli<", ">Távoli<")
    with pytest.raises(AssetFetchError, match="header changed"):
        hb.hunbasket_box_players(**_args("x2526_hun_122723"))
    site.pages["/merkozes/x2526/hun/hun_122723"] = page.replace("<td>*</td>", "<td></td>", 1)
    with pytest.warns(UserWarning, match=r"marks \[4, 5\] starters"):
        hb.hunbasket_box_players(**_args("x2526_hun_122723"))
    # the clubs of the header and of the box scores lose their ids together
    site.pages["/merkozes/x2526/hun/hun_122723"] = page.replace("/csapat/", "/klub/").replace("/logo/", "/cimer/")
    with pytest.raises(AssetFetchError, match="no club id"):
        hb.hunbasket_game(**_args("x2526_hun_122723"))
    chart = json.loads(_text("shots_x2526_hun_122723.json"))
    site.pages["/ajax/film.php"] = json.dumps([{**r, "x": "12 m"} for r in chart])
    with pytest.raises(AssetFetchError, match="chart coordinate is '12 m'"):
        hb.hunbasket_shots(**_args("x2526_hun_122723"))
    table = _text("standings_x2526_hun.html")
    site.pages["/tabella/ferfi/x2526/hun"] = table.replace("DOB", "KAP")
    with pytest.raises(AssetFetchError, match="header changed"):
        hb.hunbasket_standings(season=2026)
    # one game link more than the table shows
    page = _text("schedule_x2526_hun_ply.html")
    site.pages["/menetrend-teljes/ferfi/x2526/hun_ply"] = page + '<a href="/merkozes/x2526/hun_ply/hun_ply_1">x</a>'
    with pytest.raises(AssetFetchError, match="40 schedule rows for 41"):
        hb.hunbasket_schedule(season=2026, stage="hun_ply")
    page = _text("player_x1718_A53266.html")
    site.pages["/jatekos/x1718/hun/A53266/-"] = page.replace('id="tab-playoff"', 'id="tab-rajatszas"')
    with pytest.raises(AssetFetchError, match="career tabs changed"):
        hb.hunbasket_player_career(season=2018, player_id="A53266")
    for old, new, what in ((">2 pontos<", ">Dobás<", "career table header"), ("195 cm", "6 ft 5", "height is")):
        assert old in page
        site.pages["/jatekos/x1718/hun/A53266/-"] = page.replace(old, new)
        with pytest.raises(AssetFetchError, match=what):
            hb.hunbasket_player(season=2018, player_id="A53266")


def test_plays_that_miss_the_final_score_warn(site):
    page = _text("events_x2526_hun_122723.html")
    site.pages["/merkozes-esemenylista/x2526/hun/hun_122723"] = page.replace("sikeres hárompontos", "valami", 1)
    with pytest.warns(UserWarning, match="is null there"), pytest.warns(UserWarning, match="do not add up"):
        plays = hb.hunbasket_pbp(**_args("x2526_hun_122723"))
    assert "valami" in set(plays.filter(pl.col("event_type") == "other")["event_text"])


@pytest.mark.parametrize("status, error", [(403, AssetFetchError), (429, AssetFetchError), (500, AssetFetchError)])
def test_a_refusal_is_an_error(site, status, error):
    site.status = status
    with pytest.raises(error, match=str(status)):
        hb.hunbasket_standings(season=2026)
    assert len(site.asked) == 1


def test_an_answer_without_content_is_an_empty_frame(site):
    site.status = 204
    for call in (
        lambda: hb.hunbasket_standings(season=2026),
        lambda: hb.hunbasket_game(**_args("x2526_hun_122723")),
        lambda: hb.hunbasket_pbp(**_args("x2526_hun_122723")),
        lambda: hb.hunbasket_player(season=2018, player_id="A53266"),
    ):
        assert call().is_empty()
    assert len(site.asked) == 4


def test_a_season_out_of_range_asks_nothing(site):
    for season in (R.LAST_SEASON + 1, "x2526"):
        with pytest.raises(ValueError):
            hb.hunbasket_schedule(season=season)
    with pytest.raises(NoDataError, match="2008-09"):
        hb.hunbasket_schedule(season=R.FIRST_SEASON - 1)
    assert site.asked == []


def test_bad_arguments_send_nothing(site):
    for call in (
        lambda: hb.hunbasket_schedule(season=26),
        lambda: hb.hunbasket_schedule(season=2026, league="aba"),
        lambda: hb.hunbasket_schedule(season=2026, stage="whun_ply"),
        lambda: hb.hunbasket_game(season=2026, game_code="123069"),
        lambda: hb.hunbasket_player(season=2026, player_id="53266"),
        lambda: hb.hunbasket_roster(season=2026, team_id="x"),
    ):
        with pytest.raises(ValueError):
            call()
    assert site.asked == []


# ------------------------------------------------------------------------------------------ frames
@pytest.mark.parametrize("name", sorted(P.SPECS))
def test_an_empty_answer_is_a_typed_empty_frame(name):
    parse = getattr(hb, f"parse_hunbasket_{name}")
    for raw in ({}, None, [], {name: None}):
        assert parse(raw).schema == pl.Schema(P.SPECS[name]) and parse(raw).is_empty()
    assert list(parse({}, return_as_pandas=True).columns) == list(P.SPECS[name])


@pytest.mark.parametrize("name", sorted(P.SPECS))
def test_the_documented_schema_is_the_parsed_one(name):
    path = Path(__file__).parents[3] / "tools" / "codegen" / "schemas" / "native" / "hunbasket" / f"{name}.yaml"
    documented = {c["name"]: c["type"] for c in yaml.safe_load(path.read_text(encoding="utf-8"))["columns"]}
    words = {"Int64": "integer", "Float64": "numeric", "Boolean": "logical", "String": "character", "Date": "date"}
    assert documented == {c: words[str(t)] for c, t in P.SPECS[name].items()}


def test_ids_have_one_dtype():
    for name, spec in P.SPECS.items():
        for column, dtype in spec.items():
            if column.endswith("team_id") or column in ("game_no", "season"):
                assert dtype is pl.Int64, (name, column)
            elif column in ("game_code", "player_id", "player_out_id", "chart_player_id", "stage"):
                assert dtype is pl.Utf8, (name, column)


def test_the_record_is_json_and_carries_the_request(site):
    raw = hb.hunbasket_game(season=2026, game_code="hun_122723", return_parsed=False)
    assert json.loads(json.dumps(raw)) == raw
    assert raw["_request"] == {"kind": "match", "season": 2026, "league": "hun", "game_code": "hun_122723"}
    assert hb.parse_hunbasket_box_players(raw).height > 20
    assert len(site.asked) == 1


def test_requests_name_the_client():
    assert R.SESSION.headers["User-Agent"] == "sportsdataverse-py"
