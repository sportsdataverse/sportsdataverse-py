"""Game story on real games: the three pre-registered gates (G1 edge direction, G2 moment, G3 periods) and the schemas.

Fixtures: ``tests/fixtures/espn/basketball_pbp/*.json.gz`` (real ESPN summaries, served offline through
``espn_<lg>_pbp``) and ``tests/fixtures/game_story/espn_{cfb,nfl}_pbp_games.parquet`` (real released plays;
provenance in that directory's README).
"""

from __future__ import annotations

import contextlib
import copy
import gzip
import importlib
import json
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse._common.game_story import (
    EDGE_ROWS_SCHEMA,
    GAME_STORY_SCHEMAS,
    GAMES_SCHEMA,
    PLAY_ROWS_SCHEMA,
    PLAYER_ROWS_SCHEMA,
    game_story,
)
from sportsdataverse.cfb.cfb_game_story import (
    _WP_AGREE,
    _WP_AGREE_ACROSS_TIMEOUT,
    _moment_candidate,
    _plays,
    cfb_game_story,
)
from sportsdataverse.nba.nba_game_page import game_page_frames
from sportsdataverse.nba.nba_game_story import nba_game_story
from sportsdataverse.nfl.nfl_game_story import nfl_game_story

FIX = Path(__file__).resolve().parents[1] / "fixtures"
BB = FIX / "espn" / "basketball_pbp"
FB = FIX / "game_story"


class _Resp:
    def __init__(self, payload: dict) -> None:
        self._p = payload

    def json(self) -> dict:
        return self._p


def _frames(monkeypatch: pytest.MonkeyPatch, lg: str, name: str) -> dict:
    """``game_page_frames`` on a real ESPN summary, offline (the fixture is served as the HTTP body)."""
    with gzip.open(BB / name, "rt", encoding="utf-8") as f:
        raw = json.load(f)
    mod = importlib.import_module(f"sportsdataverse.{lg}.{lg}_pbp")
    monkeypatch.setattr(mod, "download", lambda url, **kwargs: _Resp(copy.deepcopy(raw)))
    final = getattr(mod, f"espn_{lg}_pbp")(game_id=int(raw["header"]["id"]), return_parsed=False)
    return game_page_frames(final, league=lg)


def _story(monkeypatch: pytest.MonkeyPatch, lg: str, name: str) -> tuple[dict, dict]:
    fr = _frames(monkeypatch, lg, name)
    return fr, nba_game_story(fr["pbp"], fr["team_box"], fr["player_box"], league=lg)


def _assert_schemas(story: dict) -> None:
    assert set(story) == set(GAME_STORY_SCHEMAS)
    for k, v in story.items():
        assert v.schema == pl.Schema(GAME_STORY_SCHEMAS[k]), k


def _true_moment(plays: pl.DataFrame) -> int:
    """G2's reference: argmax |wpa| over the input plays, earliest on ties."""
    p = plays.filter(pl.col("wpa").is_not_null() & pl.col("wpa").is_not_nan())
    return p.sort(pl.col("wpa").abs(), "order", descending=[True, False])["play_id"][0]


BASKETBALL = [
    # (league, fixture, regulation, overtime): an NBA final, a WNBA halves-era OT game, a 2OT college game,
    # a women's college halves-era OT game, the 2026 men's title game
    ("nba", "nba_401910002.json.gz", 4, False),
    ("wnba", "wnba_250603003.json.gz", 2, True),
    ("mbb", "mbb_401830342.json.gz", 2, True),
    ("wbb", "wbb_400509734.json.gz", 2, True),
    ("mbb", "mbb_401856600.json.gz", 2, False),
]


@pytest.mark.parametrize(("lg", "name", "reg", "ot"), BASKETBALL)
def test_basketball_gates_on_real_games(
    monkeypatch: pytest.MonkeyPatch, lg: str, name: str, reg: int, ot: bool
) -> None:
    fr, story = _story(monkeypatch, lg, name)
    _assert_schemas(story)
    s = story["summary"].row(0, named=True)
    tb = fr["team_box"]
    home = tb.filter(pl.col("team_home_away") == "home").row(0, named=True)
    away = tb.filter(pl.col("team_home_away") == "away").row(0, named=True)
    assert (s["home_score"], s["away_score"]) == (int(home["team_score"]), int(away["team_score"]))
    assert s["decided"] and s["overtime"] is ot
    edges = story["edges"]
    # the four accounting parts add up to the margin, exactly
    acct = edges.filter(pl.col("kind") == "accounting")
    assert acct["edge"].sort().to_list() == ["free_throws", "rebounding", "shooting", "turnovers"]
    assert "second_chance_points" in edges.filter(pl.col("kind") == "split")["edge"].to_list()  # live frames too
    assert acct["points_worth"].sum() == pytest.approx(s["margin"], abs=1e-9)
    # G1: the rank-1 edge points the winner's way
    assert edges.filter(pl.col("rank") == 1)["points_worth"][0] > 0
    assert edges["rank"].to_list() == list(range(1, edges.height + 1))
    assert edges["points_worth"].is_sorted(descending=True)
    # G2: the moment is the max-|wp_delta| play of the scored pbp
    pbp = fr["pbp"].select(
        pl.col("id").cast(pl.Int64).alias("play_id"),
        pl.col("game_play_number").alias("order"),
        pl.col("wp_delta").alias("wpa"),
    )
    assert story["moment"]["play_id"][0] == _true_moment(pbp)
    assert story["moment"]["rule"][0] == "max_abs_wpa"
    # G3: the periods sum to the official final
    per = story["periods"]
    assert s["periods_agree"]
    assert (per["home_pts"].sum(), per["away_pts"].sum()) == (s["home_score"], s["away_score"])
    labels = per["period_label"].to_list()
    assert labels[:reg] == [f"{'H' if reg == 2 else 'Q'}{i}" for i in range(1, reg + 1)]
    assert (labels[reg:] != []) is ot and all(lab.startswith("OT") for lab in labels[reg:])
    # each side's top scorer
    perf = story["performers"]
    assert perf.height == 2
    pb = fr["player_box"]
    for row in perf.iter_rows(named=True):
        assert row["value"] == pb.filter(pl.col("team_id") == row["team_id"])["points"].max()


@pytest.mark.parametrize(
    ("lg", "name"),
    [("nba", "nba_401766458.json.gz"), ("nba", "nba_400829116.json.gz"), ("wbb", "wbb_400550784.json.gz")],
)
def test_basketball_periods_on_games_espn_scored_wrong(monkeypatch: pytest.MonkeyPatch, lg: str, name: str) -> None:
    """ESPN's own running score misses these finals (fixture README); the pbp pipeline rebuilds it, so G3 holds."""
    fr, story = _story(monkeypatch, lg, name)
    assert fr["pbp"]["score_source"].unique().to_list() == ["rebuilt"]
    s = story["summary"].row(0, named=True)
    per = story["periods"]
    assert s["periods_agree"]
    assert (per["home_pts"].sum(), per["away_pts"].sum()) == (s["home_score"], s["away_score"])
    acct = story["edges"].filter(pl.col("kind") == "accounting")
    assert acct["points_worth"].sum() == pytest.approx(s["margin"], abs=1e-9)


def test_basketball_league_check() -> None:
    with pytest.raises(ValueError, match="league must be one of"):
        nba_game_story(pl.DataFrame(), pl.DataFrame(), pl.DataFrame(), league="nfl")


@pytest.mark.parametrize(("fn", "lg"), [(cfb_game_story, "cfb"), (nfl_game_story, "nfl")])
def test_football_gates_on_real_games(fn, lg: str) -> None:
    pbp = pl.read_parquet(FB / f"espn_{lg}_pbp_games.parquet")
    story = fn(pbp)
    _assert_schemas(story)
    summ = story["summary"]
    assert summ.height == pbp["game_id"].n_unique()
    home = pl.col("pos_team_id") == pl.col("homeTeamId")
    wpa = pbp.select(
        "game_id",
        pl.col("id").alias("play_id"),
        pl.col("game_play_number").alias("order"),
        pl.when(home).then(pl.col("wpa")).otherwise(-pl.col("wpa")).alias("wpa"),
    )
    for s in summ.iter_rows(named=True):
        gid = s["game_id"]
        e = story["edges"].filter(pl.col("game_id") == gid)
        assert e.height == 9
        assert e["edge"].n_unique() == 9
        if s["decided"]:
            assert e.filter(pl.col("rank") == 1)["points_worth"][0] > 0  # G1
        assert story["moment"].filter(pl.col("game_id") == gid)["play_id"][0] == _true_moment(  # G2
            wpa.filter(pl.col("game_id") == gid)
        )
        per = story["periods"].filter(pl.col("game_id") == gid)
        last = pbp.filter(pl.col("game_id") == gid).sort("game_play_number").tail(1).row(0, named=True)
        reaches = (last["homeScore"], last["awayScore"]) == (s["home_score"], s["away_score"])
        assert s["periods_agree"] is reaches  # G3
        assert (per["home_pts"].sum(), per["away_pts"].sum()) == (last["homeScore"], last["awayScore"])
        assert s["overtime"] is (per.height > 4)


def test_football_accounting_is_the_net_epa() -> None:
    """The four phases partition every play with an EPA: their sum is each offense's total EPA."""
    pbp = pl.read_parquet(FB / "espn_nfl_pbp_games.parquet")
    story = nfl_game_story(pbp)
    acct = story["edges"].filter(pl.col("kind") == "accounting").group_by("game_id").agg(pl.col("winner_value").sum())
    total = pbp.filter(pl.col("EPA").is_not_null())
    for row in acct.iter_rows(named=True):
        s = story["summary"].filter(pl.col("game_id") == row["game_id"]).row(0, named=True)
        side = s["winner_team_id"] if s["decided"] else s["home_team_id"]
        want = total.filter((pl.col("game_id") == row["game_id"]) & (pl.col("pos_team_id") == side))["EPA"].sum()
        assert row["winner_value"] == pytest.approx(want)


def test_football_tie_and_source_defects() -> None:
    nfl = nfl_game_story(pl.read_parquet(FB / "espn_nfl_pbp_games.parquet"))
    tie = nfl["summary"].filter(pl.col("game_id") == 401772921).row(0, named=True)  # GB 40, DAL 40 (2025, OT)
    assert not tie["decided"] and tie["margin"] == 0 and tie["winner_team_id"] is None and tie["overtime"]
    te = nfl["edges"].filter(pl.col("game_id") == 401772921)
    assert te["winner_team_id"].is_null().all() and te.height == 9
    assert nfl["moment"].filter(pl.col("game_id") == 401772921)["winner_wpa"].is_null().all()
    # college 401628337: the plays end 20-21, the official final is 14-21; reported, not patched
    cfb = cfb_game_story(pl.read_parquet(FB / "espn_cfb_pbp_games.parquet"))
    bad = cfb["summary"].filter(pl.col("game_id") == 401628337).row(0, named=True)
    assert (bad["home_score"], bad["away_score"]) == (14, 21) and not bad["periods_agree"]


#: (league, game, the moment's game_play_number and type, the play the bare max-|wpa| rule picks instead or None)
FOOTBALL_MOMENTS = [
    # Ohio State 45, Michigan 0 (2026): the 2-yard rush on the third play was parsed as ending at the 1
    # (end.yardsToEndzone 99, not 39), so its wpa reads -10%; the next snap starts 9 points of WP higher
    ("cfb", 401858540, 20, "Field Goal Missed", (3, "Rush")),
    # Texas Tech 33, Abilene Christian 10 (2026): the opening touchback's wpa is the step from the pregame line
    ("cfb", 401856770, 55, "Interception Return", (1, "Kickoff")),
    # Georgia 70, Western Kentucky 20 (2026): the opening kickoff, fumbled to Georgia, is marked a scrimmage play;
    # its +2.4% is mostly the pregame step, so it is not the first snap and not the moment
    ("cfb", 401856673, 4, "Passing Touchdown", (1, "Fumble Recovery (Opponent)")),
    # Duke 35, Stanford 7 (2026): an opening onside kick priced at 22% home WP; the first snap is at 82%
    ("cfb", 401858231, 54, "Rushing Touchdown", (1, "Kickoff")),
    # Kent State 42, Massachusetts 6 (2025): the frame opens on play 2, the opening touchback, with 7-0
    # already posted; the touchback did not score, so it is no first snap and its pregame step (+21%) is out
    ("cfb", 401762837, 15, "Sack", (2, "Kickoff")),
    # UTSA 59, Colorado State 45 (2026): the opening kickoff, returned for a touchdown, scores: it stays the moment
    ("cfb", 401860896, 1, "Kickoff Return Touchdown", None),
    # Arizona 29, TCU 28 (2026): a muffed kickoff at 1:44 of the 4th agrees with the next snap and stays
    ("cfb", 401856855, 173, "Kickoff", None),
    # Michigan State 21, Northwestern 24 (2026): a blocked field goal at 1:00 of the 4th (-29%), then a timeout row
    # carrying a stale 71% home WP; the snap after the timeout starts exactly where the kick left it, and that
    # snap is what the kick is judged against
    ("cfb", 401858491, 161, "Blocked Field Goal", None),
    # Iowa State 51, Oklahoma State 49 (2026): a 2nd-quarter onside kick read as 26% -> 74% home WP; past the timeout
    # the next snap starts at 34%, so the kick is ruled out and a 0:44 deep pass is the moment
    ("cfb", 401856847, 199, "Pass Reception", (51, "Kickoff")),
    # Denver 33, NY Giants 32 (2025): the spike at 0:03 read as -49%, right before the +43% walk-off field goal
    ("nfl", 401772757, 215, "Field Goal Good", (214, "Pass Incompletion")),
    # Jacksonville 24, Buffalo 27 (2025): Allen's 4th-and-1 run to the 1 at 1:10 (+29%), then Jacksonville's last
    # timeout moves the next snap's WP 6 points: across a timeout the wider tolerance holds, so the run stays
    ("nfl", 401772977, 163, "Rush", None),
    # Chicago 22, Green Bay 16 (2025): the go-ahead touchdown at 0:24 sits 13 points of WP from the kickoff after
    # it; a play that scores is never ruled out
    ("nfl", 401772613, 171, "Passing Touchdown", None),
]


def _moment_play(story: dict, pbp: pl.DataFrame, gid: int) -> tuple[int, str]:
    m = story["moment"].filter(pl.col("game_id") == gid)
    assert m.height == 1 and m["rule"][0] == "max_abs_wpa"
    row = pbp.filter((pl.col("game_id") == gid) & (pl.col("id") == m["play_id"][0])).row(0, named=True)
    return row["game_play_number"], row["type.text"]


def _story_of(lg: str, pbp: pl.DataFrame) -> dict:
    return (cfb_game_story if lg == "cfb" else nfl_game_story)(pbp)


@pytest.mark.parametrize(("lg", "gid", "order", "kind", "old"), FOOTBALL_MOMENTS)
def test_football_moment_is_a_play_measured_on_its_own(lg: str, gid: int, order: int, kind: str, old) -> None:
    """The moment skips the opening kickoff's pregame step and plays whose after-state was misread (real 2025-26 games)."""
    pbp = pl.read_parquet(FB / f"espn_{lg}_pbp_moment_games.parquet")
    assert _moment_play(_story_of(lg, pbp), pbp, gid) == (order, kind)
    game = pbp.filter(pl.col("game_id") == gid)
    home = pl.col("pos_team_id") == pl.col("homeTeamId")
    raw = game.select(
        "id", pl.when(home).then(pl.col("wpa")).otherwise(-pl.col("wpa")).alias("wpa"), "game_play_number"
    )
    bare = raw.rename({"id": "play_id", "game_play_number": "order"})
    first = game.filter(pl.col("id") == _true_moment(bare)).row(0, named=True)
    # the bare rule picks the defect (or the same play, where the case is one the rules must keep)
    assert (first["game_play_number"], first["type.text"]) == (old or (order, kind))


def _rows(lg: str, gid: int, first: int, n: int) -> list[dict]:
    """The play numbered ``first`` and the ``n`` rows after it, in game order (play numbers skip at period ends)."""
    game = pl.read_parquet(FB / f"espn_{lg}_pbp_moment_games.parquet").filter(pl.col("game_id") == gid)
    return list(
        game.sort("game_play_number").filter(pl.col("game_play_number") >= first).head(n + 1).iter_rows(named=True)
    )


@pytest.mark.parametrize(
    ("lg", "gid", "order", "after", "low", "high"),
    [
        # judged against the timeout row itself, the blocked field goal would be ruled out even across a timeout
        ("cfb", 401858491, 161, ["Timeout"], _WP_AGREE_ACROSS_TIMEOUT, 1.0),
        # past the timeout, Allen's run is beyond the adjacent tolerance and within the one across a timeout
        ("nfl", 401772977, 163, ["Timeout", "Rushing Touchdown"], _WP_AGREE, _WP_AGREE_ACROSS_TIMEOUT),
        # the touchdown disagrees with the kickoff right after it, and it scores
        ("nfl", 401772613, 171, ["Kickoff"], _WP_AGREE, 1.0),
        # the onside kick is beyond even the across-a-timeout tolerance
        ("cfb", 401856847, 51, ["Timeout", "Rush"], _WP_AGREE_ACROSS_TIMEOUT, 1.0),
    ],
)
def test_football_moment_cases_sit_where_the_rules_decide(
    lg: str, gid: int, order: int, after: list[str], low: float, high: float
) -> None:
    """Each case's gap to the last row listed lies in (low, high]: the rule it exercises decides it."""
    play, *later = _rows(lg, gid, order, len(after))
    assert [r["type.text"] for r in later] == after
    assert low < abs(play["home_wp_after"] - later[-1]["home_wp_before"]) <= high


def test_football_moment_keeps_a_play_before_a_quarter_break() -> None:
    """Auburn 26, Arkansas 23 (2026): the pass at 0:13 of the 1st sits 0.052 from the 2nd quarter's first snap; kept."""
    pbp = pl.read_parquet(FB / "espn_cfb_pbp_moment_games.parquet").filter(pl.col("game_id") == 401856738)
    play, after = _rows("cfb", 401856738, 39, 1)
    assert (play["period.number"], after["period.number"], after["type.text"]) == (1, 2, "Rush")
    assert abs(play["home_wp_after"] - after["home_wp_before"]) > _WP_AGREE
    q = _plays(pbp).sort("game_id", "game_play_number")
    ok = q.with_columns(_moment_candidate(q).alias("ok")).filter(pl.col("game_play_number") == 39)["ok"]
    assert ok.to_list() == [True]


@pytest.mark.parametrize("lg", ["cfb", "nfl"])
def test_football_moment_does_not_depend_on_row_order(lg: str) -> None:
    """The rules read each play's neighbors in game order, whatever order the frame arrives in."""
    pbp = pl.read_parquet(FB / f"espn_{lg}_pbp_moment_games.parquet")
    want = _story_of(lg, pbp)["moment"].select("game_id", "play_id")
    got = _story_of(lg, pbp.sample(fraction=1.0, shuffle=True, seed=7))["moment"].select("game_id", "play_id")
    assert got.sort("game_id").equals(want.sort("game_id"))


def test_football_moment_does_not_judge_against_a_play_without_wp() -> None:
    """A play whose next play has no ``home_wp_before`` is not judged (not compared with a later play's WP)."""
    pbp = pl.read_parquet(FB / "espn_cfb_pbp_moment_games.parquet").filter(pl.col("game_id") == 401858540)
    blank = pl.when(pl.col("game_play_number") == 4).then(None).otherwise(pl.col("home_wp_before"))
    story = cfb_game_story(pbp.with_columns(blank.alias("home_wp_before")))
    assert _moment_play(story, pbp, 401858540) == (3, "Rush")  # the snap after the misread rush is blank


def _first_row_ok(pbp: pl.DataFrame, gid: int) -> bool:
    q = _plays(pbp.filter(pl.col("game_id") == gid)).sort("game_id", "game_play_number")
    return q.with_columns(_moment_candidate(q).alias("ok"))["ok"][0]


def test_football_opening_row_scores_only_when_its_type_is_a_score() -> None:
    """A game's first row is a score only when its type is one; a score already posted on it, or a touchdown its
    text names but a penalty took away, is not."""
    pbp = pl.read_parquet(FB / "espn_cfb_pbp_moment_games.parquet")
    kent = pbp.filter(pl.col("game_id") == 401762837).sort("game_play_number").row(0, named=True)
    assert (kent["game_play_number"], kent["type.text"], kent["homeScore"]) == (2, "Kickoff", 7)
    assert _first_row_ok(pbp, 401762837) is False  # the touchback is before the first snap and did not score
    # Liberty 35, Sam Houston 3 (2026, 401870766): the opening return's text reads "TOUCHDOWN nullified by penalty", at 0-0
    sam = pbp.filter(pl.col("game_id") == 401870766).sort("game_play_number").row(0, named=True)
    assert sam["type.text"] == "Kickoff" and "TOUCHDOWN" in sam["text"]
    assert _first_row_ok(pbp, 401870766) is False
    # an opening kick-return touchdown (UTSA 2026) is a score; an opening safety (UAB 2008, 2-0) is the first snap
    assert _first_row_ok(pbp, 401860896) is True
    short = pl.read_parquet(FB / "espn_cfb_pbp_2008_short_games.parquet")
    assert short.filter(pl.col("game_id") == 282920005).sort("game_play_number")["type.text"][0] == "Safety"
    assert _first_row_ok(short, 282920005) is True


@pytest.mark.parametrize("fn", [cfb_game_story, nfl_game_story])
def test_football_partial_games_are_dropped(fn) -> None:
    """Real 2008 games: plays ending in the 2nd quarter with no final (282432440) and in the 3rd short of the final
    (282432572: 44-14 against 51-21) are dropped; a game whose plays end in the 3rd at its final (283272509, 62-10)
    and a whole game (282920005) are told."""
    short = pl.read_parquet(FB / "espn_cfb_pbp_2008_short_games.parquet")
    with pytest.warns(UserWarning, match=r"dropped 2 game\(s\) whose plays end before the fourth quarter") as rec:
        story = fn(short)
    assert "[282432440, 282432572]" in str(rec[0].message)
    assert rec[0].filename == __file__  # the warning points at the caller, for both adapters
    for name, frame in story.items():
        assert set(frame["game_id"]) <= {282920005, 283272509}, name
    told = story["summary"].sort("game_id").select("game_id", "home_score", "away_score").rows()
    assert told == [(282920005, 23, 21), (283272509, 62, 10)]


#: real partial play-by-plays (espn_cfb_pbp_partial_games / _2008_short_games) -> their cfb_schedules final
_PARTIAL_TOLD = {
    272580024: (37, 0),  # Stanford-San Jose State 2007: plays end in the 2nd at 9-0
    273210164: (20, 16),  # Rutgers-Pittsburgh 2007: the 3rd at 17-13
    282432572: (51, 21),  # Southern Miss-Louisiana 2008: the 3rd at 44-14
    302450005: (31, 32),  # UAB-Florida Atlantic 2010: the 3rd at 28-26, the home side ahead; the away side won
    401634301: (31, 13),  # California-UC Davis 2024: the 3rd at 14-13
}
#: the old feed's stubs: unprocessed rows with no offense or EPA (two with no team ids either)
_PARTIAL_STUBS = [262590059, 282432440, 313230077]


def _partial_games() -> tuple[pl.DataFrame, pl.DataFrame]:
    pbp = pl.concat(
        [
            pl.read_parquet(FB / "espn_cfb_pbp_partial_games.parquet"),
            pl.read_parquet(FB / "espn_cfb_pbp_2008_short_games.parquet"),
        ],
        how="vertical_relaxed",
    )
    return pbp, pl.read_parquet(FB / "cfb_schedules_partial_games.parquet")


def test_football_cfb_partial_games_told_on_the_schedule_final() -> None:
    """ACC-2026-0304, real games: with the schedule, a partial play-by-play with an offense to price is told on
    the schedule's final and flagged ``pbp_partial``; the old feed's stubs stay dropped; whole games are as
    without it."""
    pbp, sched = _partial_games()
    with pytest.warns(UserWarning, match=r"dropped 3 game\(s\) whose plays end before the fourth quarter") as rec:
        story = cfb_game_story(pbp, schedule=sched)
    assert str(_PARTIAL_STUBS) in str(rec[0].message)
    assert rec[0].filename == __file__
    _assert_schemas(story)
    s = story["summary"].sort("game_id")
    told = {r["game_id"]: r for r in s.iter_rows(named=True)}
    assert set(told) == {*_PARTIAL_TOLD, 282920005, 283272509}
    for gid, final in _PARTIAL_TOLD.items():
        r = told[gid]
        assert (r["home_score"], r["away_score"]) == final, gid
        assert r["pbp_partial"] and not r["periods_agree"] and r["n_periods"] < 4, gid
        assert story["edges"].filter(pl.col("game_id") == gid).height == 9, gid  # every edge, priced on the plays
    # the winner is the schedule's, not the side ahead where the plays stop (28-26 to UAB)
    assert (told[302450005]["winner_team_id"], told[302450005]["loser_team_id"]) == (2226, 5)
    # a whole game keeps the release's final, unflagged, and every frame as without the schedule
    for gid in (282920005, 283272509):
        assert not told[gid]["pbp_partial"], gid
    with pytest.warns(UserWarning):
        plain = cfb_game_story(pbp)
    for name, frame in plain.items():
        mine = story[name].filter(pl.col("game_id").is_in([282920005, 283272509]))
        assert frame.equals(mine), name
    # the NFL adapter takes no schedule: the same plays give whole games only, unflagged
    with pytest.warns(UserWarning):
        assert nfl_game_story(pbp)["summary"]["pbp_partial"].to_list() == [False, False]
    # a partial game has no deciding_score moment; these all have win probability, so each has its biggest swing
    m = story["moment"].filter(pl.col("game_id").is_in(list(_PARTIAL_TOLD)))
    assert m.height == len(_PARTIAL_TOLD) and set(m["rule"]) == {"max_abs_wpa"}


def test_football_cfb_partial_game_reads_the_schedule_by_team_id() -> None:
    """A schedule row with the sides the other way round is turned to the plays' home side; one naming another
    team, one not completed, or one without a score is not used (the game stays dropped)."""
    pbp, sched = _partial_games()
    gid = 272580024
    one = pbp.filter(pl.col("game_id") == gid)
    row = sched.filter(pl.col("game_id") == gid)
    turned = row.select(
        "game_id",
        "completed",
        pl.col("away_id").alias("home_id"),
        pl.col("home_id").alias("away_id"),
        pl.col("away_points").alias("home_points"),
        pl.col("home_points").alias("away_points"),
    )
    s = cfb_game_story(one, schedule=turned)["summary"].row(0, named=True)
    assert (s["home_team_id"], s["home_score"], s["away_score"], s["pbp_partial"]) == (24, 37, 0, True)
    for bad in (
        row.with_columns(pl.lit(999).alias("away_id")),
        row.with_columns(pl.lit(False).alias("completed")),
        row.with_columns(pl.lit(None, dtype=pl.Int64).alias("home_points")),
        row.with_columns(pl.lit(7).alias("home_points")),  # below the 9 the plays reach
    ):
        with pytest.warns(UserWarning, match=r"dropped 1 game\(s\)"):
            assert cfb_game_story(one, schedule=bad)["summary"].height == 0
    # a malformed row of another game (text scores, as a CSV read can leave them) costs nothing; duplicates keep the first
    junk = pl.DataFrame({"game_id": [1], "completed": [True], "home_id": ["x"], "away_id": ["y"]}).with_columns(
        pl.lit("n/a").alias("home_points"), pl.lit("").alias("away_points")
    )
    text = {c: pl.Utf8 for c in junk.columns if c != "completed"}
    mixed = pl.concat([row.select(junk.columns).cast(text), junk.cast(text), turned.select(junk.columns).cast(text)])
    s = cfb_game_story(one, schedule=mixed)["summary"].row(0, named=True)
    assert (s["home_score"], s["away_score"], s["pbp_partial"]) == (37, 0, True)
    # plays that reach the schedule's final (no release final; ruled final where the plays stop) are a whole game
    called = one.with_columns(pl.lit(None, dtype=one.schema[c]).alias(c) for c in ("homeFinalScore", "awayFinalScore"))
    s = cfb_game_story(called, schedule=row.with_columns(pl.lit(9).alias("home_points")))["summary"].row(0, named=True)
    assert (s["home_score"], s["away_score"], s["pbp_partial"], s["periods_agree"]) == (9, 0, False, True)
    # a schedule frame without its completed column is read as final where it has both scores
    assert cfb_game_story(one, schedule=row.drop("completed"))["summary"]["pbp_partial"].to_list() == [True]
    with pytest.raises(pl.exceptions.ColumnNotFoundError, match="away_points"):
        cfb_game_story(one, schedule=row.drop("away_points"))


def test_football_cfb_partial_game_without_win_probability_has_no_deciding_score() -> None:
    """Without ``wpa`` a whole game falls back to the deciding score; a partial one cannot show the score that put
    the winner ahead for good, so it has no moment."""
    pbp, sched = _partial_games()
    no_wp = pbp.filter(pl.col("game_id").is_in([272580024, 283272509])).with_columns(
        pl.lit(None, dtype=pl.Float64).alias("wpa")
    )
    m = cfb_game_story(no_wp, schedule=sched)["moment"]
    assert m.select("game_id", "rule").rows() == [(283272509, "deciding_score")]


def test_core_games_without_the_partial_flag_are_whole() -> None:
    """``pbp_partial`` is optional on the games frame: left out (or null) the summary reads false."""
    g = pl.DataFrame(
        {"game_id": [1, 2], "home_team_id": [10, 10], "away_team_id": [20, 20], "home_score": [7, 3]}
        | {"away_score": [3, 7], "regulation_periods": [4, 4]}
    )
    none = pl.DataFrame(schema=EDGE_ROWS_SCHEMA), pl.DataFrame(schema=PLAY_ROWS_SCHEMA)
    out = game_story(g, none[0], none[1], pl.DataFrame(schema=PLAYER_ROWS_SCHEMA))
    _assert_schemas(out)
    assert out["summary"]["pbp_partial"].to_list() == [False, False]
    flagged = g.with_columns(pl.Series("pbp_partial", [True, None], dtype=pl.Boolean))
    out = game_story(flagged, none[0], none[1], pl.DataFrame(schema=PLAYER_ROWS_SCHEMA))
    assert out["summary"]["pbp_partial"].to_list() == [True, False]


def test_football_game_without_periods_is_dropped() -> None:
    """A game whose plays carry no ``period.number`` is dropped, named as such."""
    short = pl.read_parquet(FB / "espn_cfb_pbp_2008_short_games.parquet").filter(pl.col("game_id") == 283272509)
    with pytest.warns(UserWarning, match=r"dropped 1 game\(s\) whose plays carry no period.*283272509"):
        story = cfb_game_story(
            short.with_columns(pl.lit(None, dtype=short.schema["period.number"]).alias("period.number"))
        )
    assert story["summary"].height == 0


def test_football_moment_without_the_wp_columns() -> None:
    """A frame without ``home_wp_before`` / ``home_wp_after`` cannot be checked for misread plays; the other rules hold."""
    pbp = pl.read_parquet(FB / "espn_cfb_pbp_moment_games.parquet").drop("home_wp_before", "home_wp_after")
    story = cfb_game_story(pbp)
    assert _moment_play(story, pbp, 401858540) == (3, "Rush")  # the misread rush is no longer caught
    assert _moment_play(story, pbp, 401856770) == (55, "Interception Return")  # the pregame step still is


def test_core_empty_and_missing_columns() -> None:
    def empty(schema: dict) -> pl.DataFrame:
        return pl.DataFrame(schema=schema)

    out = game_story(empty(GAMES_SCHEMA), empty(EDGE_ROWS_SCHEMA), empty(PLAY_ROWS_SCHEMA), empty(PLAYER_ROWS_SCHEMA))
    _assert_schemas(out)
    assert all(v.height == 0 for v in out.values())
    with pytest.raises(KeyError, match="games missing columns"):
        game_story(
            pl.DataFrame({"game_id": [1]}), empty(EDGE_ROWS_SCHEMA), empty(PLAY_ROWS_SCHEMA), empty(PLAYER_ROWS_SCHEMA)
        )


def test_core_runs_and_deciding_score_on_real_plays() -> None:
    """Without wpa the moment falls back to the winner's go-ahead-for-good score; runs are unanswered points."""
    pbp = pl.read_parquet(FB / "espn_cfb_pbp_games.parquet").filter(pl.col("game_id") == 401628333)  # OT, 34-27
    story = cfb_game_story(pbp.with_columns(pl.lit(None, dtype=pl.Float64).alias("wpa")))
    m = story["moment"].row(0, named=True)
    assert m["rule"] == "deciding_score"
    s = story["summary"].row(0, named=True)
    home_won = s["winner_team_id"] == s["home_team_id"]
    lead = (m["home_score"] - m["away_score"]) * (1 if home_won else -1)
    assert lead > 0
    # it is the last time the winner went ahead: never level or behind afterwards
    after = pbp.filter(pl.col("game_play_number") > m["order"])
    diff = (after["homeScore"] - after["awayScore"]) * (1 if home_won else -1)
    assert (diff > 0).all()
    runs = story["runs"]
    assert runs.height == 2 and (runs["points"] > 0).all()
    assert set(runs["team_id"].to_list()) == {s["home_team_id"], s["away_team_id"]}


def test_edge_only_one_side_has_ranks_last(monkeypatch: pytest.MonkeyPatch) -> None:
    """A box count missing for the winner (a college box without fast breaks) keeps the edge, unpriced, ranked last."""
    fr = _frames(monkeypatch, "nba", "nba_401910002.json.gz")
    tb = fr["team_box"]
    winner = tb.sort("team_score", descending=True)["team_id"][0]
    tb = tb.with_columns(
        pl.when(pl.col("team_id") == winner)
        .then(None)
        .otherwise(pl.col("fast_break_points"))
        .alias("fast_break_points")
    )
    edges = nba_game_story(fr["pbp"], tb, fr["player_box"])["edges"]
    fb = edges.filter(pl.col("edge") == "fast_break_points").row(0, named=True)
    assert fb["kind"] == "split" and fb["unit"] == "points"
    assert fb["winner_value"] is None and fb["loser_value"] is not None and fb["points_worth"] is None
    assert fb["rank"] == edges.height


def test_basketball_box_with_a_null_total_turnovers() -> None:
    """Released NBA 401810169 leaves one side's total_turnovers null: the row falls back to its turnovers, so the
    four parts still add up to the margin (found by the held-out run)."""
    tb = pl.read_parquet(FB / "nba_401810169_team_box.parquet")
    assert tb["total_turnovers"].null_count() == 1
    story = nba_game_story(
        pl.read_parquet(FB / "nba_401810169_pbp.parquet"), tb, pl.read_parquet(FB / "nba_401810169_player_box.parquet")
    )
    s = story["summary"].row(0, named=True)
    acct = story["edges"].filter(pl.col("kind") == "accounting")
    assert acct.height == 4 and acct["points_worth"].null_count() == 0
    assert acct["points_worth"].sum() == pytest.approx(s["margin"], abs=1e-9)
    assert s["periods_agree"]


def test_basketball_story_reads_the_corrected_play_order() -> None:
    """Released NBA 401909281 (ORL 121 at TOR 114): the scores fit ``order_index``, not ``game_play_number``.

    Read in ESPN's order 13 plays drop a side's score, and the win probability those false drops move makes
    Quickley's three (4th, 8:38) the biggest moment. In the corrected order it is Black's three (4th, 6:56).
    """
    pbp, tb, pb = _bb_fixture("nba_401909281")
    drops = (pl.col("home_score").diff() < 0).sum() + (pl.col("away_score").diff() < 0).sum()
    assert pbp.sort("game_play_number").select(drops).item() == 13
    assert pbp.sort("order_index").select(drops).item() == 0

    story = nba_game_story(pbp, tb, pb)
    m = story["moment"].row(0, named=True)
    assert (m["play_id"], m["period"], m["clock"]) == (401909281631, 4, "6:56")
    assert m["text"].startswith("Anthony Black makes 28-foot three point jumper")
    # The NBA clock formula (#2222) supersedes the booster. With Toronto's
    # 0.647732454 prior, +1 at 437s gives 0.658861324 and −2 at 416s gives
    # 0.483598068. Check the inputs in corrected order as well as the swing.
    before_and_after = pbp.sort("order_index").filter(pl.col("id").is_in([401909281626, 401909281631]))
    assert before_and_after.select("home_score", "away_score", "start_game_seconds_remaining").rows() == [
        (103, 102, 437),
        (103, 105, 416),
    ]
    assert m["wpa"] == pytest.approx(-0.175263256, abs=1e-5)
    # order is the play's place in the corrected order, on game_play_number's scale (it starts at 1)
    assert m["order"] == pbp.filter(pl.col("id") == 401909281631)["order_index"][0] + 1

    # the rows' own order never matters
    shuffled = nba_game_story(pbp.sample(fraction=1.0, shuffle=True, seed=7), tb, pb)
    for k in story:
        assert_frame_equal(shuffled[k], story[k])


@pytest.mark.parametrize("index", ["absent", "null", "one null", "duplicated"])
def test_basketball_story_without_a_whole_corrected_order_keeps_espns(index: str) -> None:
    """A file without ``order_index``, or a game it does not order completely, is told as before: ESPN's order."""
    pbp, tb, pb = _bb_fixture("nba_401909281")
    first = pl.int_range(pl.len()) == 0
    idx = {
        "absent": None,
        "null": pl.lit(None, dtype=pl.Int64),
        "one null": pl.when(first).then(None).otherwise(pl.col("order_index")),
        "duplicated": pl.when(first).then(pl.col("order_index").max()).otherwise(pl.col("order_index")),
    }[index]
    bad = pbp.drop("order_index") if idx is None else pbp.with_columns(idx.alias("order_index"))
    m = nba_game_story(bad, tb, pb)["moment"].row(0, named=True)
    assert (m["play_id"], m["period"], m["clock"]) == (401909281598, 4, "8:38")
    assert m["order"] == pbp.filter(pl.col("id") == 401909281598)["game_play_number"][0]


def test_basketball_accounting_unpriced_when_a_side_lacks_a_count(monkeypatch: pytest.MonkeyPatch) -> None:
    """One side without a count leaves the whole game's four parts out, never a partial sum."""
    fr = _frames(monkeypatch, "nba", "nba_401910002.json.gz")
    tb = fr["team_box"]
    loser = tb.sort("team_score")["team_id"][0]
    tb = tb.with_columns(
        pl.when(pl.col("team_id") == loser)
        .then(None)
        .otherwise(pl.col("offensive_rebounds"))
        .alias("offensive_rebounds")
    )
    edges = nba_game_story(fr["pbp"], tb, fr["player_box"])["edges"]
    acct = edges.filter(pl.col("kind") == "accounting")
    assert acct.height == 0
    assert edges.filter(pl.col("rank") == 1)["kind"][0] == "split"


def test_football_reads_the_processor_frame_too() -> None:
    """``CFBPlayProcess(...).plays_frame`` names the offense ``pos_team`` (the releases: ``pos_team_id``); same story."""
    pbp = pl.read_parquet(FB / "espn_cfb_pbp_games.parquet")
    a = cfb_game_story(pbp)
    b = cfb_game_story(pbp.rename({"pos_team_id": "pos_team"}))
    for k in a:
        assert a[k].equals(b[k]), k


def test_basketball_one_missing_possession_estimate_prices_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A null FTA on one side leaves the shared possession count unknown: no accounting edges, not the other's count."""
    fr = _frames(monkeypatch, "nba", "nba_401910002.json.gz")
    tb = fr["team_box"]
    away = tb.filter(pl.col("team_home_away") == "away")["team_id"][0]
    tb = tb.with_columns(
        pl.when(pl.col("team_id") == away)
        .then(None)
        .otherwise(pl.col("free_throws_attempted"))
        .alias("free_throws_attempted")
    )
    edges = nba_game_story(fr["pbp"], tb, fr["player_box"])["edges"]
    assert edges.filter(pl.col("kind") == "accounting").height == 0


def test_football_each_official_final_stands_alone() -> None:
    """With only homeFinalScore, the home side keeps its official final (401628337: plays end 20, official 14)."""
    pbp = pl.read_parquet(FB / "espn_cfb_pbp_games.parquet").filter(pl.col("game_id") == 401628337)
    s = cfb_game_story(pbp.drop("awayFinalScore"))["summary"].row(0, named=True)
    assert (s["home_score"], s["away_score"]) == (14, 21)


def _bb_fixture(name: str) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    pbp, tb, pb = (pl.read_parquet(FB / f"{name}_{k}.parquet") for k in ("pbp", "team_box", "player_box"))
    return pbp, tb, pb


@pytest.mark.parametrize(
    ("lg", "name", "order", "old", "text"),
    [
        # stale repeats of first-quarter plays dip the running score; the home side trails 13-15 before this three
        ("nba", "nba_401616465", 51, 14, "Torrey Craig makes 25-foot three point jumper"),
        # free throws tie it 7-7, one stale row drops them, then this layup puts the away side ahead for good
        ("wbb", "wbb_401724564", 31, 27, "Maria Gakdeng made Layup"),
    ],
)
def test_deciding_score_is_the_lead_the_winner_keeps(lg: str, name: str, order: int, old: int, text: str) -> None:
    """Without win probability the moment is the winner's first score after it was last level or behind.

    On these released games the old rule (the last go-ahead row that was a winner's score) picked an early lead the
    other side later tied or overturned (NBA order 14 at 5-2, WBB order 27 at 5-7): the go-ahead row that held was a
    score dip, not a score.
    """
    pbp, tb, pb = _bb_fixture(name)
    story = nba_game_story(pbp.with_columns(pl.lit(None, dtype=pl.Float64).alias("wp_delta")), tb, pb, league=lg)
    m = story["moment"].row(0, named=True)
    assert m["rule"] == "deciding_score" and m["order"] == order and m["text"].startswith(text)
    source = pbp.filter(pl.col("game_play_number") == order)
    assert source.height == 1 and m["play_id"] == source["id"][0]
    s = story["summary"].row(0, named=True)
    sign = 1 if s["winner_team_id"] == s["home_team_id"] else -1
    run = pbp.sort("game_play_number").with_columns(pl.col("home_score", "away_score").forward_fill().fill_null(0))
    lead = (run["home_score"] - run["away_score"]) * sign
    after = run["game_play_number"] >= order
    assert (lead.filter(after) > 0).all()  # ahead on every play from the moment to the end
    # the old rule's pick, a lead the winner lost or let be tied later
    assert (lead.filter(run["game_play_number"] > old) <= 0).any()


@pytest.mark.parametrize("sport", ["football", "basketball"])
def test_rows_without_a_game_id_are_dropped_with_a_warning(sport: str) -> None:
    """A row without a game_id belongs to no game: dropped (one warning), never a summary row of its own."""
    if sport == "football":
        pbp = pl.read_parquet(FB / "espn_cfb_pbp_games.parquet")
        bad = pbp.with_columns(
            pl.when(pl.col("game_play_number").is_in([5, 6, 7]))
            .then(None)
            .otherwise(pl.col("game_id"))
            .alias("game_id")
        )
        kept = bad.filter(pl.col("game_id").is_not_null())
        with pytest.warns(UserWarning, match=r"dropped rows without a game_id \(9 pbp\)$"):
            got = cfb_game_story(bad)
        want = cfb_game_story(kept)
    else:
        pbp, tb, pb = _bb_fixture("nba_401810169")
        bad = pbp.with_columns(
            pl.when(pl.col("game_play_number").is_in([5, 6, 7]))
            .then(None)
            .otherwise(pl.col("game_id"))
            .alias("game_id")
        )
        bad_pb = pb.with_columns(
            pl.when(pl.int_range(pl.len()) == 0).then(None).otherwise(pl.col("game_id")).alias("game_id")
        )
        with pytest.warns(UserWarning, match=r"dropped rows without a game_id \(3 pbp, 1 player_box\)$"):
            got = nba_game_story(bad, tb, bad_pb)
        want = nba_game_story(bad.filter(pl.col("game_id").is_not_null()), tb, pb.slice(1))
    assert got["summary"]["game_id"].null_count() == 0
    for k in got:
        assert got[k].equals(want[k]), k


@pytest.mark.parametrize(
    ("lg", "name", "want"),
    [
        # hand-counted from the plays: CHI (4) 16, CHA (30) 12; stale repeats dip and restore the running score
        # twice after an offensive rebound, which must add nothing (reading the running score's change gives CHI 23;
        # counting the whole possession, points before the rebound included, gives CHI 17)
        ("nba", "nba_401616465", {4: 16.0, 30: 12.0}),
        # hand-counted: UNC (153) 15 with five free throws after rebounds, Miami (2390) 10; no points_attempted column
        ("wbb", "wbb_401724564", {153: 15.0, 2390: 10.0}),
    ],
)
def test_second_chance_points_counted_from_the_plays(lg: str, name: str, want: dict[int, float]) -> None:
    """Points on a possession after its first offensive rebound, per side, as a split edge."""
    pbp, tb, pb = _bb_fixture(name)
    edges = nba_game_story(pbp, tb, pb, league=lg)["edges"]
    sc = edges.filter(pl.col("edge") == "second_chance_points").row(0, named=True)
    assert sc["kind"] == "split"
    assert {sc["winner_team_id"]: sc["winner_value"], sc["loser_team_id"]: sc["loser_value"]} == want
    assert sc["points_worth"] == sc["winner_value"] - sc["loser_value"]
    # a game without plays has no count: the edge is dropped, the box edges stay
    none = nba_game_story(pbp.clear(), tb, pb, league=lg)["edges"]
    assert "second_chance_points" not in none["edge"].to_list()
    assert "points_in_paint" in none["edge"].to_list()
    # plays without a column the count reads, or before tip-off (no play names an offense), drop it too. With no
    # play-type column the college WP is possession-blind and says so (mbb_game_predict._home_possession); NBA
    # reads no possession
    for plays, blind in (
        (pbp.drop("type_text"), lg != "nba"),
        (pbp.filter(pl.col("type_text").str.contains("(?i)jump ball|start|substitution")), False),
    ):
        warns = pytest.warns(UserWarning, match="home_possession") if blind else contextlib.nullcontext()
        with warns:
            edges = nba_game_story(plays, tb, pb, league=lg)["edges"]
        assert "second_chance_points" not in edges["edge"].to_list()
    # one shot coordinate without the other (and no points_attempted) still counts: the missing one is added
    half = pbp.drop("y_legacy", "points_attempted", strict=False)
    if "x_legacy" not in half.columns:
        half = half.with_columns(x_legacy=pl.lit(None, pl.Float64))
    sc2 = (
        nba_game_story(half, tb, pb, league=lg)["edges"]
        .filter(pl.col("edge") == "second_chance_points")
        .row(0, named=True)
    )
    assert {sc2["winner_team_id"]: sc2["winner_value"], sc2["loser_team_id"]: sc2["loser_value"]} == want
