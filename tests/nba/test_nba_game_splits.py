"""BB-D31: nba_game_splits on real ESPN captures of all four leagues.

Fixtures: tests/fixtures/espn/summary_*.json and tests/fixtures/espn/basketball_pbp/*.json.gz
(provenance in tests/fixtures/espn/basketball_pbp/README.md). The box score of each capture is
the oracle: counted possessions against the box estimate, the split families against the totals,
and the counted shots, free throws, turnovers, steals, assists and rebounds against the box.
"""

from __future__ import annotations

import copy
import gzip
import importlib
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba import nba_game_page as gp
from sportsdataverse.nba import nba_game_splits as gs

ESPN = Path(__file__).resolve().parents[1] / "fixtures" / "espn"
BB = ESPN / "basketball_pbp"

#: Complete games: (league, fixture). Pros first.
GAMES = [
    ("nba", "summary_nba.json"),
    ("nba", "nba_401766458.json.gz"),
    ("nba", "nba_401704638.json.gz"),
    ("nba", "nba_400829116.json.gz"),
    ("nba", "nba_401910002.json.gz"),  # a missed "Heave Jump Shot" the box does not count as an FGA
    ("wnba", "summary_wnba.json"),
    ("wnba", "wnba_400927398.json.gz"),
    ("mbb", "summary_mbb.json"),
    ("mbb", "mbb_401812161.json.gz"),
    ("mbb", "mbb_401856600.json.gz"),
    ("mbb", "mbb_401830342.json.gz"),
    ("mbb", "mbb_401573407.json.gz"),  # a "Three Point Jumper" that put two on the score; the box has the two
    ("wbb", "summary_wbb.json"),
    ("wbb", "wbb_401364640.json.gz"),
    ("wbb", "wbb_400509734.json.gz"),
]
#: Counted / box-estimate possessions. The box estimate (FGA - ORB + TOV + 0.44 FTA) runs high in
#: the pros (0.945-1.007 here, mean 0.977) and low in college, where 0.44 undercounts the
#: one-and-one trips and the box's rebounds include team rebounds (0.989-1.049 here).
#: Captures whose plays miss an event the box has, so the per-event counts cannot equal the box:
#: 401704638's plays carry one made free throw fewer than the box (README: they sum to 104-139
#: against an official 104-140), 401364640's one field goal (and its assist) fewer.
SHORT_PLAYS = {"nba_401704638.json.gz", "wbb_401364640.json.gz"}
RATIO = {"nba": (0.93, 1.02), "wnba": (0.93, 1.02), "mbb": (0.97, 1.06), "wbb": (0.97, 1.06)}


class _Resp:
    def __init__(self, payload: dict) -> None:
        self._p = payload

    def json(self) -> dict:
        return self._p


def _raw(name: str) -> dict:
    if name.endswith(".gz"):
        with gzip.open(BB / name, "rt", encoding="utf-8") as f:
            return json.load(f)
    return json.loads((ESPN / name).read_text(encoding="utf-8"))


def _frames(monkeypatch: pytest.MonkeyPatch, lg: str, name: str, plays: int | None = None) -> dict:
    """``game_page_frames`` on the fixture, offline (served as the HTTP body), cut to its first ``plays`` plays."""
    raw = _raw(name)
    raw["plays"] = raw["plays"][:plays]
    mod = importlib.import_module(f"sportsdataverse.{lg}.{lg}_pbp")
    monkeypatch.setattr(mod, "download", lambda url, **kwargs: _Resp(copy.deepcopy(raw)))
    final = getattr(mod, f"espn_{lg}_pbp")(game_id=int(raw["header"]["id"]), return_parsed=False)
    return gp.game_page_frames(final, league=lg)


def _box_tov(lg: str) -> str:
    return "total_turnovers" if lg in ("nba", "wnba") else "turnovers"


@pytest.mark.parametrize(("lg", "name"), GAMES)
def test_counted_possessions_track_the_box_estimate(monkeypatch: pytest.MonkeyPatch, lg: str, name: str) -> None:
    f = _frames(monkeypatch, lg, name)
    splits = f["team_game_splits"].join(
        f["team_game_rates"].select(pl.col("team_id").cast(pl.Int32), pl.col("possessions").alias("box")), on="team_id"
    )
    assert splits.height == 2
    lo, hi = RATIO[lg]
    for counted, box in splits.select("possessions", "box").iter_rows():
        assert lo <= counted / box <= hi, (counted, box)
    # possessions alternate, so the two teams differ by at most one a period
    a, b = splits["possessions"].to_list()
    assert abs(a - b) <= f["periods"]


@pytest.mark.parametrize(("lg", "name"), GAMES)
def test_splits_add_up_and_match_the_box(monkeypatch: pytest.MonkeyPatch, lg: str, name: str) -> None:
    f = _frames(monkeypatch, lg, name)
    box = f["team_box"].select(
        pl.col("team_id").cast(pl.Int32),
        "team_score",
        "field_goals_attempted",
        "field_goals_made",
        "three_point_field_goals_attempted",
        "free_throws_attempted",
        "free_throws_made",
        pl.col(_box_tov(lg)).alias("box_tov"),
        pl.col("steals").alias("opp_steals"),
        pl.col("team_id").cast(pl.Int32).alias("_me"),
        pl.col("opponent_team_id").cast(pl.Int32).alias("_opp"),
    )
    steals = box.select(pl.col("_opp").alias("team_id"), "opp_steals")
    rows = f["team_game_splits"].join(box.drop("opp_steals"), on="team_id").join(steals, on="team_id")
    assert rows.height == 2
    for r in rows.iter_rows(named=True):
        poss_pts = r["points"] - r["non_possession_points"]
        for a, b in (("transition", "half_court"), ("second_chance", "first_chance")):
            assert r[f"{a}_poss"] + r[f"{b}_poss"] == r["possessions"]
            assert r[f"{a}_pts"] + r[f"{b}_pts"] == poss_pts
        assert r["points"] == r["team_score"]
        assert r["rim_fga"] + r["mid_fga"] + r["fg2_unlocated_fga"] + r["fg3_fga"] == r["fga"]
        assert r["corner3_fga"] + r["above_break3_fga"] + r["fg3_unlocated_fga"] == r["fg3_fga"]
        assert r["live_tov"] + r["dead_tov"] == r["tov"] == r["box_tov"]
        assert r["live_tov"] == r["opp_steals"]  # a live turnover is the opponent's steal
        assert r["fg3_fga"] == r["three_point_field_goals_attempted"]
        assert r["fta"] == r["free_throws_attempted"]
        if name not in SHORT_PLAYS:
            assert r["ftm"] == r["free_throws_made"]
            assert r["fga"] == r["field_goals_attempted"] and r["fgm"] == r["field_goals_made"]
        assert 0 <= r["transition_poss"] <= r["possessions"]
        assert r["ppp"] == pytest.approx(r["points"] / r["possessions"])


#: Older feeds that name the stealer another way ("Stolen by X", "X lost ball turnover Y") or type a play as
#: another event (NBA 400278282: "makes two point shot" typed "Offensive Rebound"; WNBA 320913006, most of the game)
OLDER = [
    ("nba", "nba_260424014.json.gz"),
    ("nba", "nba_400278282.json.gz"),
    ("nba", "nba_400578573.json.gz"),
    ("wnba", "wnba_320913006.json.gz"),
]


@pytest.mark.parametrize(("lg", "name"), OLDER)
def test_older_feeds_match_the_box(monkeypatch: pytest.MonkeyPatch, lg: str, name: str) -> None:
    f = _frames(monkeypatch, lg, name)
    box = f["team_box"].select(
        pl.col("team_id").cast(pl.Int32),
        pl.col("opponent_team_id").cast(pl.Int32).alias("opp"),
        *("field_goals_made", "field_goals_attempted", "steals"),
    )
    j = f["team_game_splits"].join(box, on="team_id").join(box.select(team_id="opp", opp_steals="steals"), on="team_id")
    assert j.height == 2
    assert j["live_tov"].to_list() == j["opp_steals"].to_list()
    assert j["fgm"].to_list() == j["field_goals_made"].to_list()
    assert j["fga"].to_list() == j["field_goals_attempted"].to_list()
    players = f["player_game_splits"].join(
        f["player_box"].select(pl.col("athlete_id").cast(pl.Int32), pl.col("rebounds").fill_null(0).alias("box")),
        on="athlete_id",
    )
    off = players.filter(pl.col("rebounds") != pl.col("box")).select("athlete_id", "rebounds", "box").rows()
    assert off == ([(4016, 5, 6)] if name == "nba_400278282.json.gz" else [])  # ESPN sent five of Thabeet's six


def test_a_rebound_typed_as_a_shot_is_the_players_rebound(monkeypatch: pytest.MonkeyPatch) -> None:
    """MBB 320140036 types five rebounds as shots ("Hank Thorns Defensive Rebound." as "Three Point Jump Shot")."""
    f = _frames(monkeypatch, "mbb", "mbb_320140036.json.gz")
    box = f["player_box"].select(pl.col("athlete_id").cast(pl.Int32), "athlete_display_name", box="rebounds")
    j = f["player_game_splits"].join(box, on="athlete_id")
    players = ["Amric Fields", "Hank Thorns", "Wes Eikmeier", "Will Bell"]
    j = j.filter(pl.col("athlete_display_name").is_in(players)).sort("athlete_display_name")
    assert j.select("rebounds", "box").rows() == [(4, 4), (2, 2), (5, 5), (8, 8)]


def test_a_college_steal_row_typed_as_a_turnover_makes_the_turnover_live(monkeypatch: pytest.MonkeyPatch) -> None:
    """WBB through 2013 types "X Steal." as "Lost Ball Turnover": no turnover itself, and the one beside it is live."""
    raw = _raw("wbb_310630130.json.gz")
    steals = sum(str(p.get("text")).endswith(" Steal.") for p in raw["plays"])
    f = _frames(monkeypatch, "wbb", "wbb_310630130.json.gz")
    live = f["team_game_splits"]["live_tov"].sum()
    assert steals >= 5 and 0.9 * steals <= live <= steals, (live, steals)


def test_a_three_after_a_row_with_a_point_too_many_is_a_three(monkeypatch: pytest.MonkeyPatch) -> None:
    """WNBA 320922009: a first-quarter substitution row reads New York 5, the next one 4, then Mitchell's three makes 7.

    Her three takes the side's level up by two only, and the box score has all seven of the team's threes.
    """
    f = _frames(monkeypatch, "wnba", "wnba_320922009.json.gz")
    boxed = f["player_box"].select(
        pl.col("athlete_id").cast(pl.Int64), pl.col("three_point_field_goals_made").cast(pl.Int64).alias("box")
    )
    rows = f["player_game_splits"].with_columns(pl.col("athlete_id").cast(pl.Int64)).join(boxed, on="athlete_id")
    assert rows["fg3m"].sum() == boxed["box"].sum() > 0
    assert rows.filter(pl.col("fg3m") != pl.col("box")).height == 0


@pytest.mark.parametrize(("lg", "name"), GAMES)
def test_player_splits_match_the_box(monkeypatch: pytest.MonkeyPatch, lg: str, name: str) -> None:
    f = _frames(monkeypatch, lg, name)
    ps = f["player_game_splits"]
    box = f["player_box"].select(
        pl.col("athlete_id").cast(pl.Int32),
        *[
            pl.col(c).fill_null(0).alias(f"b_{c}")  # a did-not-play row has null counts
            for c in ("points", "field_goals_attempted", "assists", "turnovers", "rebounds")
        ],
    )
    j = ps.join(box, on="athlete_id", how="inner")
    assert j.height == f["player_box"].height == ps.height  # every counted player is a boxed one, once
    pairs = [("tov", "b_turnovers"), ("rebounds", "b_rebounds")]
    if name not in SHORT_PLAYS:
        pairs += [("points", "b_points"), ("fga", "b_field_goals_attempted"), ("assists", "b_assists")]
    for col, b in pairs:
        assert j.filter(pl.col(col) != pl.col(b)).height == 0, col
    # the minute share spreads each team's counted possessions over its five slots
    team = f["team_game_splits"].select("team_id", "possessions")
    per = ps.group_by("team_id").agg(pl.col("est_possessions").sum()).join(team, on="team_id")
    for est, poss in per.select("est_possessions", "possessions").iter_rows():
        assert est == pytest.approx(5 * poss)
    assert (ps["rim_assisted_fgm"] <= ps["rim_fgm"]).all() and (ps["fg3_assisted_fgm"] <= ps["fg3m"]).all()
    assert (ps["live_tov"] <= ps["tov"]).all()


def test_largest_lead_matches_the_box(monkeypatch: pytest.MonkeyPatch) -> None:
    checked = 0
    for lg, name in GAMES:
        f = _frames(monkeypatch, lg, name)
        if "largest_lead" not in f["team_box"].columns or name in SHORT_PLAYS:
            continue
        checked += 1
        box = dict(f["team_box"].select(pl.col("team_id").cast(pl.Int32), "largest_lead").iter_rows())
        for team, lead in f["team_game_splits"].select("team_id", "largest_lead").iter_rows():
            assert lead == int(box[team]), (name, team)
    assert checked >= 8


def test_a_live_game_counts_the_plays_so_far(monkeypatch: pytest.MonkeyPatch) -> None:
    f = _frames(monkeypatch, "mbb", "mbb_401920423_live.json.gz")
    ts = f["team_game_splits"]
    pbp = f["pbp"].with_columns(pl.col("home_score", "away_score").forward_fill())
    home, away = int(pbp["home_team_id"][0]), int(pbp["away_team_id"][0])
    score = {home: int(pbp["home_score"][-1]), away: int(pbp["away_score"][-1])}
    assert dict(ts.select("team_id", "points").iter_rows()) == score
    assert ts["possessions"].min() > 0
    assert f["player_game_splits"]["est_possessions"].drop_nulls().len() > 0


def test_before_tip_off_the_frames_are_empty_with_their_schema() -> None:
    empty = pl.DataFrame()
    assert gs.team_game_splits(empty).schema == pl.Schema(gs._TEAM_SPLITS_SCHEMA)
    assert gs.player_game_splits(empty).schema == pl.Schema(gs._PLAYER_SPLITS_SCHEMA)


def test_transition_needs_a_live_start_and_a_quick_first_shot(monkeypatch: pytest.MonkeyPatch) -> None:
    f = _frames(monkeypatch, "nba", "summary_nba.json")
    rows = gs._split_events(f["pbp"])
    poss = gs._possessions(rows, "nba", 4)
    trans = poss.filter(pl.col("transition"))
    assert trans.height > 0
    assert trans["start_type"].is_in(gs._LIVE_STARTS).all()
    assert ((trans["_start_clk"] - trans["_shot_clk"]) <= gs.TRANSITION_WINDOW_SECONDS["nba"]).all()
    assert poss.filter(pl.col("start_type") == "period_start")["transition"].not_().all()
    # 4 periods, so 4 period starts; the counted possessions partition every team row
    assert poss.filter(pl.col("start_type") == "period_start").height == 4


def test_only_a_heave_leaves_the_shot_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    """The heave match is a whole word: a missed shot by a shooter named "Heaven" stays an FGA."""
    raw = _raw("nba_401910002.json.gz")
    heave = next(p for p in raw["plays"] if p["type"]["text"] == "Heave Jump Shot")
    assert heave["text"] == "Mikal Bridges misses heave jump shot" and not heave["scoringPlay"]
    miss = next(p for p in raw["plays"] if p.get("shootingPlay") and not p["scoringPlay"] and "heave" not in p["text"])
    miss["text"] = "Heaven Smith " + miss["text"].split(" misses ", 1)[1].join(["misses ", ""])
    mod = importlib.import_module("sportsdataverse.nba.nba_pbp")
    monkeypatch.setattr(mod, "download", lambda url, **kwargs: _Resp(copy.deepcopy(raw)))
    f = gp.game_page_frames(mod.espn_nba_pbp(game_id=401910002, return_parsed=False), league="nba")
    box = dict(f["team_box"].select(pl.col("team_id").cast(pl.Int32), "field_goals_attempted").iter_rows())
    for team, fga in f["team_game_splits"].select("team_id", "fga").iter_rows():
        assert fga == box[team]


#: The seven college team-games where a stale score row (ESPN writes the pre-score total after a score and the
#: next row restores it) cost the offense points: (league, game, team, second_chance_pts). The expected points
#: are the raw-delta points plus what each stale possession lost (its made-shot points minus its raw score
#: changes, counted by hand from the plays in the comments); fixtures in tests/fixtures/stale_score/ (README).
STALE = [
    ("wbb", 401823988, 2272, 18),  # 188 free throw 31; 189 team rebound 30; 190 restores 31 (raw 0, events 1)
    ("wbb", 401724048, 269, 15),  # 17 free throw 7; 18 layup 6; 19 restores 7 (raw 2, events 3)
    ("mbb", 401714381, 28, 15),  # 124 free throw 34; 127 substitution 33; 129 restores 34 (raw 2, events 3)
    # 258 layup 42; 259 foul 40; 260 restores 42 (raw 0, events 2). 19, not 20, since #1430: the feed marks every
    # free throw non-shooting, and 2415's free throws (40-41, 113-116) now name their own possessions
    ("mbb", 401723745, 2428, 19),
    ("mbb", 401724356, 2230, 13),  # 258 free throw 44; 259 foul 42; 260 free throw 43; 261 restores 44
    ("mbb", 401724804, 221, 9),  # 244 free throw 39; 245 foul 37; 246 free throw 38; 247 restores 39
    ("mbb", 401725561, 202, 12),  # 159 jumper 32; 160 team rebound 30; 161 restores 32 (raw 0, events 2)
]
#: Games whose running score falls for another reason: the sides' scores swapped for a stretch (401829458 from
#: 9-21 to 21-9 at play 104, 401824858 from 5-10 to 10-5 at play 31), a free throw the score takes back
#: (401827664, team 277's 56 at play 411 back to 55), and a feed with many stale rows (401820862).
ODD = [("mbb", 401829458), ("mbb", 401824858), ("mbb", 401827664), ("wbb", 401820862)]
STALE_FIX = Path(__file__).resolve().parents[1] / "fixtures" / "stale_score"


def _stale(lg: str, gid: int) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    return tuple(pl.read_parquet(STALE_FIX / f"{lg}_{gid}_{k}.parquet") for k in ("pbp", "team_box", "player_box"))  # type: ignore[return-value]


@pytest.mark.parametrize(("lg", "gid"), [(lg, gid) for lg, gid, *_ in STALE] + ODD)
def test_a_falling_score_keeps_every_split_sane(lg: str, gid: int) -> None:
    """No play's points are negative or a bogus rise, and the splits add up to the box score with nothing negative.

    A play rises more than a three only where the feed's own score jumps on both sides (it skipped plays, as
    401823988 does at play 250, 44-22 to 49-28), never where one side falls (a swap or a stale row).
    """
    pbp, tb, pb = _stale(lg, gid)
    pbp = gp.shot_coordinates(pbp)
    ev = gs._split_events(pbp)
    assert ev.select(pl.min_horizontal(pl.col("_dh").min(), pl.col("_da").min())).item() >= 0
    raw = [pl.col(c).forward_fill().fill_null(0).diff().fill_null(0) for c in ("home_score", "away_score")]
    big = ev.with_columns(pl.min_horizontal(*raw).alias("_raw_min")).filter(pl.max_horizontal("_dh", "_da") > 3)
    assert (big["_raw_min"] >= 0).all()
    box = tb.select(pl.col("team_id").cast(pl.Int32), pl.col("team_score").cast(pl.Int64))
    rows = gs.team_game_splits(pbp, pb, league=lg).join(box, on="team_id")
    assert rows.height == 2
    for r in rows.iter_rows(named=True):
        assert r["points"] == r["team_score"]
        poss_pts = r["points"] - r["non_possession_points"]
        assert r["second_chance_pts"] + r["first_chance_pts"] == poss_pts
        assert r["transition_pts"] + r["half_court_pts"] == poss_pts
        assert min(r[c] for c in r if c.endswith("_pts") or c == "non_possession_points") >= 0
        assert 0 <= r["sc_pts"] <= r["second_chance_pts"]  # gate I6: the window's points sit inside the possessions'


@pytest.mark.parametrize(("lg", "gid", "team", "sc_whole"), STALE)
def test_a_stale_score_row_keeps_the_possession_points(lg: str, gid: int, team: int, sc_whole: int) -> None:
    pbp, _, pb = _stale(lg, gid)
    rows = gs.team_game_splits(gp.shot_coordinates(pbp), pb, league=lg)
    assert rows.filter(pl.col("team_id") == team)["second_chance_pts"].item() == sc_whole


def test_a_swapped_stretch_is_put_back_on_its_side() -> None:
    """401824858: the feed carries home team 304's score as the away score until play 31."""
    pbp, _, _ = _stale("mbb", 401824858)
    ev = gs._split_events(gp.shot_coordinates(pbp)).filter(pl.col("game_play_number").is_in([25, 27, 31]))
    assert ev.select("game_play_number", "_hs", "_as").rows() == [(25, 8, 2), (27, 10, 5), (31, 10, 5)]


@pytest.mark.parametrize("plays", [11, 12, 15, 20])
def test_a_game_whose_plays_name_one_player_so_far(monkeypatch: pytest.MonkeyPatch, plays: int) -> None:
    """The first play of this live game to name two players is its 32nd, so ESPN sends no ``athlete_id_2`` before it."""
    name = "mbb_401920423_live.json.gz"
    assert min(i for i, p in enumerate(_raw(name)["plays"]) if len(p.get("participants") or []) > 1) == 31
    f = _frames(monkeypatch, "mbb", name, plays)
    full = _frames(monkeypatch, "mbb", name)
    assert f["pbp"].height == plays
    assert f["pbp"]["athlete_id_2"].null_count() == plays
    assert f["pbp"].schema["athlete_id_2"] == full["pbp"].schema["athlete_id_2"] == pl.Int32
    assert f["player_game_splits"].height > 0
    assert f["player_game_splits"].schema == full["player_game_splits"].schema


@pytest.mark.parametrize(
    ("lg", "name"),
    [
        ("nba", "nba_401766458.json.gz"),
        ("wnba", "wnba_401736255.json.gz"),
        ("mbb", "mbb_401812161.json.gz"),
        ("wbb", "wbb_401364640.json.gz"),
    ],
)
def test_a_game_with_no_plays_yet_builds_empty_frames(monkeypatch: pytest.MonkeyPatch, lg: str, name: str) -> None:
    f = _frames(monkeypatch, lg, name, 0)
    full = _frames(monkeypatch, lg, name)
    for key in ("pbp", "team_game_splits"):
        assert f[key].height == 0
        assert full[key].height > 0
    assert f["team_game_splits"].schema == full["team_game_splits"].schema


@pytest.mark.parametrize("name", ["summary_nba.json", "nba_401766458.json.gz"])
def test_a_three_without_points_attempted_is_read_from_the_play(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    """ESPN left ``points_attempted`` empty on most NBA shots of 2020-21 to 2023-24: the column was there, the value not.

    Read as "not a three" unless the text said so, those seasons lost 36,126 threes. An empty value now falls back to
    the text and the location, one play at a time.
    """
    f = _frames(monkeypatch, "nba", name)
    box = dict(f["team_box"].select(pl.col("team_id").cast(pl.Int32), "three_point_field_goals_attempted").iter_rows())
    # the text that names no three either ("misses 26-foot step back jumpshot"), as those seasons print it
    text = pl.col("text").str.replace(r"(?i)three point (pullup |shot |jumper)?", "step back jumpshot ")
    every, half = pl.lit(True), pl.col("game_play_number").cast(pl.Int64) % 2 == 0
    for lost, empty in ((every, None), (half, None), (every, 0)):  # 2021-22 has 1,975 zeros among the nulls
        pbp = f["pbp"].with_columns(
            pl.when(lost).then(empty).otherwise("points_attempted").alias("points_attempted"),
            pl.when(lost).then(text).otherwise("text").alias("text"),
        )
        got = dict(gs.team_game_splits(pbp, league="nba").select("team_id", "fg3_fga").iter_rows())
        assert got == box


def test_a_basket_is_worth_what_it_scored_and_a_bare_jumper_is_a_two() -> None:
    """Rows of the published ESPN files, none with a ``points_attempted``; the box scores agree with every one.

    The location alone called 1,456 made twos of 2001-02 threes, and 34 to 130 in each later season to 2023-24.
    """
    rows = [
        # NBA 270515026, 220609017, 401469329: twos past the arc by distance or location
        ("Baron Davis makes 24-foot jumper (Stephen Jackson assists)", True, 2, 140.0, 190.0, False),
        ("Kobe Bryant made 22 ft Jumper.", True, 2, 220.0, 10.0, False),
        ("James Harden makes 24-foot pullup jump shot (Joel Embiid assists)", True, 2, 40.0, 230.0, False),
        # WNBA 401578566: a three inside the 23.75 feet
        ("Kelsey Plum makes 23-foot step back jumpshot", True, 3, -150.0, 180.0, True),
        # misses score nothing: NBA 401544976, 270529005 name a two, 401544850 names nothing
        ("Josh Hart misses 24-foot jumper", False, 0, 70.0, 230.0, False),
        ("Richard Hamilton misses 22-foot jumper", False, 0, -220.0, -20.0, False),
        ("Michael Porter Jr. misses 26-foot step back jumpshot", False, 0, -170.0, 200.0, True),
        # a "pullup jump shot" is a two too (401070732); a jumper from 25 feet (400277991) is a three
        ("De'Aaron Fox misses 24-foot pullup jump shot", False, 0, -100.0, 220.0, False),
        ("Paul George  misses 25-foot jumper", False, 0, 80.0, 240.0, True),
        # 400489103: a hyphen, and a number
        ("Rudy Gay  misses 23-foot 3-point jumper", False, 0, -230.0, 10.0, True),
        ("Trae Young misses 26-foot running pullup jump shot", False, 0, 80.0, 250.0, True),
    ]
    names = ["text", "scoring_play", "score_value", "x_legacy", "y_legacy", "want"]
    pbp = pl.DataFrame(rows, schema=names, orient="row")
    for dtype in (pl.Int64, pl.Float64, pl.String):
        frame = pbp.with_columns(pl.col("score_value").cast(dtype))
        assert frame.select(gs._three(frame)).to_series().to_list() == pbp["want"].to_list()
    # without the score, a made basket is read as a miss is
    bare = pbp.drop("score_value")
    assert bare.select(gs._three(bare)).to_series().to_list() == [False] * 6 + [True, False, True, True, True]


def test_a_frame_without_locations_still_reads_its_threes(monkeypatch: pytest.MonkeyPatch) -> None:
    pbp = _frames(monkeypatch, "nba", "summary_nba.json")["pbp"]
    bare = pbp.drop("x_legacy", "y_legacy")
    assert bare.select(gs._three(bare)).to_series().sum() == pbp.select(gs._three(pbp)).to_series().sum() > 0


def test_a_shot_placed_at_the_far_basket_is_not_a_three() -> None:
    # WBB 2023-24, no points_attempted: Kate Martin's layup sits 84 feet from the hoop. Lowry's
    # shot (NBA 2021-22, points_attempted 0) is a three by its spot
    pbp = pl.DataFrame(
        {
            "text": ["Kate Martin made Layup. Assisted by Caitlin Clark.", "Kyle Lowry makes running pullup jump shot"],
            "points_attempted": [None, 0],
            "x_legacy": [-30.0, 10.0],
            "y_legacy": [840.0, 250.0],
        }
    )
    for dtype in (pl.Int32, pl.Float64, pl.String):
        frame = pbp.with_columns(pl.col("points_attempted").cast(dtype))
        assert frame.select(gs._three(frame)).to_series().to_list() == [False, True]


def test_overtime_box_without_minutes_keeps_counts_but_not_per_possession_rates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    game = _frames(monkeypatch, "wnba", "summary_wnba.json")
    assert game["pbp"]["period"].max() == 5
    full = game["player_game_splits"]
    partial = gs.player_game_splits(game["pbp"], game["player_box"].drop("minutes"), league="wnba")
    missing = ["minutes", "est_possessions", *[c for c in full.columns if c.endswith("_per100")]]
    assert full["est_possessions"].drop_nulls().len() > 0
    assert partial.drop(missing).equals(full.drop(missing))
    assert all(partial[c].null_count() == full.height for c in missing)
