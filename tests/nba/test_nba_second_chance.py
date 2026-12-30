"""Second-chance stats (ACC-2026-0080) on real released games.

Fixtures: ``tests/fixtures/second_chance/`` (nine games, two or three per league, with reference counts in
``hand_counts.yaml`` committed before the module was run on them; see its README) and the game-story fixtures.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import polars as pl
import pytest
import yaml

from sportsdataverse.nba.nba_game_page import game_page_tables, shot_coordinates
from sportsdataverse.nba.nba_game_splits import _possessions, _split_events, player_game_splits, team_game_splits
from sportsdataverse.nba.nba_game_story import nba_game_story
from sportsdataverse.nba.nba_second_chance import (
    SC_COUNTS,
    _with_coordinates,
    player_second_chance_box,
    player_second_chance_season,
    second_chance_plays,
    team_second_chance_box,
    team_second_chance_season,
)

FIX = Path(__file__).resolve().parents[1] / "fixtures"
SC = FIX / "second_chance"
HAND = yaml.safe_load((SC / "hand_counts.yaml").read_text(encoding="utf-8"))
GAMES = [tuple(k.split("_")) for k in HAND]  # (league, game_id)
EVENT = ("sc_fga", "sc_fgm", "sc_fg3a", "sc_fg3m", "sc_fta", "sc_ftm", "sc_fg_pts", "sc_ft_pts", "sc_ast")


def _frames(lg: str, gid: str) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    return tuple(pl.read_parquet(SC / f"{lg}_{gid}_{k}.parquet") for k in ("pbp", "team_box", "player_box"))  # type: ignore[return-value]


def _all() -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    parts = [_frames(lg, gid) for lg, gid in GAMES]
    return tuple(pl.concat([p[i] for p in parts], how="diagonal_relaxed") for i in range(3))  # type: ignore[return-value]


@pytest.mark.parametrize(("lg", "gid"), GAMES)
def test_counts_match_the_reference_counts(lg: str, gid: str) -> None:
    """Every team and every player count equals the committed reference count (spec 6.4)."""
    pbp, _, _ = _frames(lg, gid)
    want = HAND[f"{lg}_{gid}"]
    team = team_second_chance_box(pbp, league=lg)
    got = {r["team_id"]: r for r in team.iter_rows(named=True)}
    assert set(got) == set(want["teams"])
    for tid, counts in want["teams"].items():
        assert {k: got[tid][k] for k in counts} == counts, tid
    players = player_second_chance_box(pbp, league=lg)
    got_p = {
        f"{r['team_id']}_{r['athlete_id']}": {k: r[k] for k in EVENT if r[k]}
        for r in players.iter_rows(named=True)
        if any(r[k] for k in EVENT)
    }
    assert got_p == want["players"]


@pytest.mark.parametrize(("lg", "gid"), GAMES)
def test_identities(lg: str, gid: str) -> None:
    """I1 edge identity, I2 player sums, I3 event vs running high, I4 orderings, I5 opponent mirror (spec 6.1)."""
    pbp, tb, pb = _frames(lg, gid)
    team = team_second_chance_box(pbp, league=lg)
    # I1: the game story's second_chance_points is the team sc_pts
    no_wp = pbp.with_columns(pl.lit(None, dtype=pl.Float64).alias("wp_delta"))  # the edges need no win probability
    edge = (
        nba_game_story(no_wp, tb, pb, league=lg)["edges"]
        .filter(pl.col("edge") == "second_chance_points")
        .row(0, named=True)
    )
    story = {edge["winner_team_id"]: edge["winner_value"], edge["loser_team_id"]: edge["loser_value"]}
    assert story == {r["team_id"]: float(r["sc_pts"]) for r in team.iter_rows(named=True)}
    # I2: the boxed players add up to the team (every counted play here names a boxed shooter / passer)
    players = player_second_chance_box(pbp, pb, league=lg)
    sums = players.group_by("team_id").agg(pl.col(EVENT).sum())
    joined = team.join(sums, on="team_id", suffix="_p")
    for c in EVENT:
        assert (joined[c] == joined[f"{c}_p"]).all(), c
    # I3: the running-high points are the event points here (sc_pts_unattributed 0)
    assert (team["sc_fg_pts"] + team["sc_ft_pts"] + team["sc_pts_unattributed"] == team["sc_pts"]).all()
    assert (team["sc_pts_unattributed"] == 0).all()
    # I4: orderings and the point formulas, team and player
    for f in (team, players):
        assert f.filter(
            (pl.col("sc_fgm") > pl.col("sc_fga"))
            | (pl.col("sc_fg3m") > pl.col("sc_fg3a"))
            | (pl.col("sc_fg3a") > pl.col("sc_fga"))
            | (pl.col("sc_fg3m") > pl.col("sc_fgm"))
            | (pl.col("sc_ftm") > pl.col("sc_fta"))
            | (pl.col("sc_fg_pts") != 2 * pl.col("sc_fgm") + pl.col("sc_fg3m"))
            | (pl.col("sc_ft_pts") != pl.col("sc_ftm"))
        ).is_empty()
    assert team.filter(pl.col("sc_ast") > pl.col("sc_fgm")).is_empty()
    # I5: each side's opp_ columns are the other side's
    mirror = team.join(team, left_on="opp_team_id", right_on="team_id", suffix="_o")
    for c in ("sc_poss", *SC_COUNTS):
        assert (mirror[f"opp_{c}"] == mirror[f"{c}_o"]).all(), c


@pytest.mark.parametrize(("lg", "gid"), GAMES)
def test_flags_agree_with_the_possession_splits(lg: str, gid: str) -> None:
    """I6: sc_poss is the splits' second_chance_poss; counted plays carry the flag; after-rebound points fit inside."""
    pbp, _, _ = _frames(lg, gid)
    plays = second_chance_plays(pbp, league=lg)
    team = team_second_chance_box(pbp, league=lg)
    poss = (
        plays.filter(pl.col("possession_number").is_not_null())
        .group_by("possession_number")
        .agg(pl.col("offense_team_id").first(), pl.col("is_second_chance_possession").first())
        .group_by(pl.col("offense_team_id").alias("team_id"))
        .agg((pl.col("is_second_chance_possession") == True).sum().alias("n"))
    )
    assert dict(poss.iter_rows()) == dict(team.select("team_id", "sc_poss").iter_rows())
    # every counted point is on a flagged play; the flag is chance_number >= 2
    assert plays.filter((pl.col("sc_play_pts") > 0) & (pl.col("is_second_chance_play") == False)).is_empty()
    assert (plays["is_second_chance_play"] == (plays["chance_number"] >= 2)).fill_null(True).all()
    assert (
        plays.group_by("offense_team_id")
        .agg(pl.col("sc_play_pts").sum())
        .drop_nulls()
        .sort("offense_team_id")["sc_play_pts"]
        .to_list()
        == team.sort("team_id").select(pl.col("sc_fg_pts") + pl.col("sc_ft_pts")).to_series().to_list()
    )
    # with the shot locations, team_game_splits carries the same columns, and its whole-possession points hold them
    if lg == "nba" and gid == "401616465":
        full = shot_coordinates(pl.read_parquet(FIX / "game_story" / "nba_401616465_pbp.parquet"))
        splits = team_game_splits(full, league=lg).sort("team_id")
        box = team_second_chance_box(full, league=lg).sort("team_id")
        assert splits.select(box.columns[3:]).equals(box.select(box.columns[3:]))
        assert (splits["sc_poss"] == splits["second_chance_poss"]).all()
        assert (splits["sc_pts"] <= splits["second_chance_pts"]).all()
        pb = pl.read_parquet(FIX / "game_story" / "nba_401616465_player_box.parquet")
        ps = player_game_splits(full, pb, league=lg).select("athlete_id", "team_id", *SC_COUNTS, "sc_fg_pct")
        pbox = player_second_chance_box(full, pb, league=lg).drop("game_id")
        assert ps.sort("athlete_id").equals(pbox.select(ps.columns).sort("athlete_id"))


def test_many_games_in_one_call_match_one_at_a_time() -> None:
    """Nine games of four leagues in one frame, shuffled: the same rows as game by game, the plays in input order."""
    pbp, _, pb = _all()
    shuffled = pbp.sample(fraction=1.0, shuffle=True, seed=7)
    team = team_second_chance_box(shuffled)
    one = pl.concat([team_second_chance_box(_frames(lg, gid)[0]) for lg, gid in GAMES])
    assert team.sort("game_id", "team_id").equals(one.sort("game_id", "team_id"))
    players = player_second_chance_box(shuffled, pb)
    one_p = pl.concat([player_second_chance_box(*_frames(lg, gid)[::2]) for lg, gid in GAMES])
    assert players.sort("game_id", "team_id", "athlete_id").equals(one_p.sort("game_id", "team_id", "athlete_id"))
    plays = second_chance_plays(shuffled)
    assert plays.select(shuffled.columns).equals(shuffled)  # the input rows, in their order
    again = second_chance_plays(plays)  # a flagged frame is flagged afresh
    assert again.equals(plays)


def test_player_box_rows_and_dtypes() -> None:
    """With a box every boxed player of the game gets a row (zeros); ids are Int32, counts Int64."""
    pbp, _, pb = _frames("wnba", "401620226")
    got = player_second_chance_box(pbp, pb, league="wnba")
    assert got.height == pb.select("athlete_id", "team_id").unique().height
    assert got.schema["game_id"] == pl.Int32 and got.schema["athlete_id"] == pl.Int32
    assert all(got.schema[c] == pl.Int64 for c in SC_COUNTS)
    zero = got.filter(pl.col("sc_fga") + pl.col("sc_fta") + pl.col("sc_ast") == 0)
    assert zero.height > 0 and zero["sc_fg_pct"].null_count() == zero.filter(pl.col("sc_fga") == 0).height


def test_season_summaries_sum_the_games() -> None:
    """I7: every season row is the sum of its game rows; rates come from the sums."""
    pbp, tb, pb = _all()
    keys = tb.select(
        pl.col("game_id", "team_id").cast(pl.Int32), "season", "season_type", pl.col("team_score").alias("points")
    )
    games = team_second_chance_box(pbp).join(keys, on=["game_id", "team_id"], how="left")
    season = team_second_chance_season(games)
    want = games.group_by("season", "season_type", "team_id").agg(
        pl.len().alias("games"), pl.col("sc_pts", "opp_sc_fga", "sc_fgm", "sc_fga", "points").sum()
    )
    j = season.join(want, on=["season", "season_type", "team_id"], suffix="_w")
    assert j.height == season.height and season["games"].sum() == games.height
    for c in ("games", "sc_pts", "opp_sc_fga"):
        assert (j[c] == j[f"{c}_w"]).all(), c
    assert ((j["sc_fg_pct"] - j["sc_fgm"] / j["sc_fga"]).abs() < 1e-12).all()
    assert ((j["sc_pts_share"] - j["sc_pts"] / j["points"]).abs() < 1e-12).all()
    pkeys = pb.select(pl.col("game_id", "athlete_id", "team_id").cast(pl.Int32), "season", "season_type").unique()
    pgames = player_second_chance_box(pbp, pb).join(pkeys, on=["game_id", "athlete_id", "team_id"], how="left")
    pseason = player_second_chance_season(pgames)
    assert pseason["sc_pts"].sum() == pgames["sc_pts"].sum() and pseason["games"].sum() == pgames.height
    assert (pseason["sc_pts_per_game"] == pseason["sc_pts"] / pseason["games"]).all()


def test_before_tip_off_and_bad_input() -> None:
    """No play that names an offense: empty frames with the columns, null flags; a missing column raises."""
    pbp, _, pb = _frames("nba", "401703371")
    early = pbp.filter(pl.col("type_text").str.contains("(?i)jump ball|start|substitution"))
    assert team_second_chance_box(early).is_empty()
    assert team_second_chance_box(pbp.clear()).columns == team_second_chance_box(pbp).columns
    assert player_second_chance_box(pbp.clear(), pb).is_empty()
    flags = second_chance_plays(early)
    assert flags.height == early.height and flags["is_second_chance_play"].null_count() == early.height
    assert (flags["sc_play_pts"] == 0).all()
    assert team_second_chance_season(team_second_chance_box(early).with_columns(season=0, season_type=2)).is_empty()
    with pytest.raises(pl.exceptions.ColumnNotFoundError, match="type_text"):
        team_second_chance_box(pbp.drop("type_text"))
    with pytest.raises(pl.exceptions.ColumnNotFoundError, match="athlete_id_2"):
        player_second_chance_box(pbp.drop("athlete_id_2"))
    with pytest.raises(ValueError, match="league"):
        second_chance_plays(pbp, league="nhl")


def _reference_walk(pbp: pl.DataFrame, regulation: int) -> dict:
    """The team counts of ``reference_count.py``'s row-by-row walk (no code shared with the module)."""
    spec = importlib.util.spec_from_file_location("sc_reference_count", SC / "reference_count.py")
    assert spec is not None and spec.loader is not None
    ref = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ref)
    team, _, _ = ref.walk(pbp.with_columns(pl.lit(regulation).alias("_regulation")))
    return team


def test_free_throws_a_college_feed_marks_as_no_shot_name_the_offense() -> None:
    """MBB 401700233 (2024-25) marks every free throw ``shooting_play`` false: each is a free throw by its play type.

    Read as no free throw, a trip's free throws named no offense, so the dead-ball team rebound between two
    (play 119) opened a second-chance window and 2348's next free throws (126, 232) counted, and the game splits
    had no free throws at all; 332 of 6,136 MBB 2024-25 games (and 322 of 5,473 WBB) are like this. Now the splits'
    free throws are the official box's (55 30 of which 26 made, 2348 18 / 13) and only 2348's free throws after a
    real offensive rebound (360, 361) count.
    """
    pbp = pl.read_parquet(SC / "mbb_401700233_pbp.parquet")
    plays = second_chance_plays(pbp, league="mbb")
    pts = dict(plays.select("game_play_number", "sc_play_pts").iter_rows())
    assert [pts[n] for n in (126, 232, 360, 361)] == [0, 0, 1, 1]
    assert plays.height == pbp.height and plays["game_play_number"].equals(pbp["game_play_number"])
    assert plays.filter(pl.col("game_play_number").is_between(120, 126))["chance_number"].to_list() == [1] * 7
    team = team_second_chance_box(pbp, league="mbb")
    assert dict(team.select("team_id", "sc_ftm").iter_rows()) == {2348: 2, 55: 0}
    assert (team["sc_pts_unattributed"] == 0).all()
    ref = _reference_walk(pbp, 2)
    for r in team.iter_rows(named=True):
        assert {k: r[k] for k in ref[r["team_id"]]} == ref[r["team_id"]], r["team_id"]
    located = pbp.with_columns(pl.lit(None, dtype=pl.Float64).alias(c) for c in ("x_legacy", "y_legacy"))
    splits = team_game_splits(located, league="mbb")
    assert sorted(splits.select("team_id", "fta", "ftm").rows()) == [(55, 30, 26), (2348, 18, 13)]
    # a trip that opens a possession is the shooting team's: 62 each (52 before), within 5% of the official box's
    # FGA - ORB + TOV + 0.44 FTA (55 62.2, 2348 63.9)
    assert sorted(splits.select("team_id", "possessions").rows()) == [(55, 62), (2348, 62)]
    for tid, est in ((55, 47 - 10 + 12 + 0.44 * 30), (2348, 56 - 12 + 12 + 0.44 * 18)):
        assert 0.95 <= splits.filter(pl.col("team_id") == tid)["possessions"][0] / est <= 1.05, tid


@pytest.mark.parametrize(
    ("lg", "gid", "offense", "free_throws", "box"),
    [
        # UC Davis's layup after an offensive rebound at 7:42, then four technical free throws at 7:03
        ("mbb", 280040302, 302, [206, 207, 208, 209], {27: 12, 302: 13}),
        # Connecticut's three after an offensive rebound at 3:13, then two technical free throws at 2:44
        ("wbb", 290170041, 41, [120, 121], {41: 28, 183: 8}),
    ],
)
def test_free_throws_of_a_technical_called_after_the_basket_are_no_second_chance(
    lg: str, gid: int, offense: int, free_throws: list[int], box: dict[int, int]
) -> None:
    """NM-0873: the rebound's chance ended with the basket. ``box`` is both sides' points, counted by eye."""
    pbp = pl.read_parquet(FIX / "second_chance" / f"{lg}_{gid}_pbp.parquet")
    plays = second_chance_plays(pbp, league=lg)
    shots = plays.filter(pl.col("game_play_number").is_in(free_throws))
    assert shots["offense_team_id"].unique().to_list() == [offense]
    assert (shots["chance_number"] == 2).all()
    assert shots["is_second_chance_play"].to_list() == [False] * len(free_throws)
    assert shots["sc_play_pts"].to_list() == [0] * len(free_throws)
    basket = plays.filter(
        (pl.col("possession_number") == shots["possession_number"][0]) & (pl.col("scoring_play") == True)
    ).filter(pl.col("game_play_number") < free_throws[0])
    assert basket["is_second_chance_play"].to_list() == [True]
    assert dict(team_second_chance_box(pbp, league=lg).select("team_id", "sc_pts").iter_rows()) == box


def test_a_possession_ends_with_its_period() -> None:
    """NBA 401810108 (2025-26): the Lakers' second quarter ends on an offensive rebound (play 254).

    Austin Reaves' technical free throw before the third quarter's first play that names an offense (257) belongs
    to no possession: carried over, it counted as a Lakers second-chance point (``sc_pts`` 25, not 24). Ten
    2025-26 NBA games, two 2025 WNBA and two 2025-26 WBB games counted a point this way.
    """
    pbp = pl.read_parquet(SC / "nba_401810108_pbp.parquet")
    plays = second_chance_plays(pbp)
    reaves = plays.filter(pl.col("game_play_number") == 257).row(0, named=True)
    assert reaves["possession_number"] is None and reaves["is_second_chance_play"] is None
    assert reaves["sc_play_pts"] == 0
    # no play before its period's first play that names an offense has a possession
    first = plays.with_row_index("_r").filter(pl.col("possession_number").is_not_null())
    first = first.group_by("period_number").agg(pl.col("_r").min().alias("_first"))
    early = plays.with_row_index("_r").join(first, on="period_number").filter(pl.col("_r") < pl.col("_first"))
    assert early.height > 0 and early["possession_number"].null_count() == early.height
    team = {r["team_id"]: r for r in team_second_chance_box(pbp).iter_rows(named=True)}
    assert (team[13]["sc_pts"], team[13]["sc_ftm"]) == (24, 4)
    ref = _reference_walk(pbp, 4)
    for tid, r in team.items():
        assert {k: r[k] for k in ref[tid]} == ref[tid], tid
    # a play that names the offense is its own possession's even without a period (Deandre Ayton's turnover, 258)
    no_period = pl.when(pl.col("game_play_number") == 258).then(None).otherwise(pl.col("period_number"))
    ayton = second_chance_plays(pbp.with_columns(no_period.alias("period_number"))).filter(
        pl.col("game_play_number") == 258
    )
    assert ayton["possession_number"].to_list() == [112] and ayton["offense_team_id"].to_list() == [13]
    # the splits: Reaves' point is a non-possession point, out of the Lakers' second-chance possession points
    located = pbp.with_columns(pl.lit(None, dtype=pl.Float64).alias(c) for c in ("x_legacy", "y_legacy"))
    lal = team_game_splits(located).filter(pl.col("team_id") == 13).row(0, named=True)
    assert (lal["non_possession_points"], lal["second_chance_pts"], lal["sc_pts"]) == (1, 24, 24)


def test_an_empty_player_box_is_an_empty_roster() -> None:
    """A supplied box gives its players only, so a game with no box rows gives none, alone or with a boxed game.

    The motivating case is MBB 401724704 (2024-25), which has plays but no player box in the release: alone with
    its (empty) box it gave the nine players on its counted plays, beside a boxed game none. The fixtures here stand
    in for it.
    """
    a, _, box_a = _frames("nba", "401703371")
    b, _, _ = _frames("wnba", "401620350")
    together = player_second_chance_box(pl.concat([a, b], how="diagonal_relaxed"), box_a)
    assert together.filter(pl.col("game_id") == 401620350).is_empty()
    assert player_second_chance_box(b, box_a.clear()).is_empty()
    assert player_second_chance_box(b, box_a.filter(pl.col("game_id") == 401620350)).is_empty()
    assert player_second_chance_box(b).height > 0  # no box: every player on a counted play


def test_season_keys_must_be_whole_numbers() -> None:
    """A fractional ``season`` / ``season_type`` raises: polars' cast would truncate 2.5 into the regular season."""
    pbp, tb, pb = _all()
    keys = tb.select(pl.col("game_id", "team_id").cast(pl.Int32), "season", "season_type")
    games = team_second_chance_box(pbp).join(keys, on=["game_id", "team_id"], how="left")
    whole = games.with_columns(pl.col("season_type").cast(pl.Float64))
    assert team_second_chance_season(whole).equals(team_second_chance_season(games))  # 2.0 is 2
    half = whole.with_columns(
        pl.when(pl.col("game_id") == 401703371).then(2.5).otherwise(pl.col("season_type")).alias("season_type")
    )
    with pytest.raises(ValueError, match=r"season_type must be a whole number; got 2\.5"):
        team_second_chance_season(half)
    pkeys = pb.select(pl.col("game_id", "athlete_id", "team_id").cast(pl.Int32), "season", "season_type").unique()
    pgames = player_second_chance_box(pbp, pb).join(pkeys, on=["game_id", "athlete_id", "team_id"], how="left")
    with pytest.raises(ValueError, match=r"season must be a whole number; got 2024\.5"):
        player_second_chance_season(pgames.with_columns(pl.col("season").cast(pl.Float64) + 0.5))
    # a string key is read by its number; NaN and a string that is no number raise too
    text = games.with_columns(pl.col("season_type").cast(pl.Float64).cast(pl.String))  # "2.0"
    assert team_second_chance_season(text).equals(team_second_chance_season(games))
    for bad in ("regular", "NaN"):
        with pytest.raises(ValueError, match="season_type must be a whole number"):
            team_second_chance_season(text.with_columns(pl.lit(bad).alias("season_type")))
    with pytest.raises(ValueError, match="season must be a whole number; got nan"):
        team_second_chance_season(games.with_columns(pl.lit(float("nan")).alias("season")))


def _without_id(frame: pl.DataFrame, rows: list[int], kind: str) -> pl.DataFrame:
    """``frame`` with ``game_id`` missing on ``rows``: null (Int32), NaN (Float64) or blank (String)."""
    gid = {
        "null": pl.col("game_id"),
        "nan": pl.col("game_id").cast(pl.Float64),
        "blank": pl.col("game_id").cast(pl.String),
    }
    gone = {"null": pl.lit(None, dtype=pl.Int32), "nan": pl.lit(float("nan")), "blank": pl.lit("  ")}
    hit = pl.int_range(pl.len()).is_in(rows)
    return frame.with_columns(pl.when(hit).then(gone[kind]).otherwise(gid[kind]).alias("game_id"))


@pytest.mark.parametrize("kind", ["null", "nan", "blank"])
def test_rows_without_a_game_id_are_dropped_with_one_warning(kind: str) -> None:
    """A play or box row without a game_id belongs to no game: dropped with one UserWarning, never a 0-count game.

    WNBA 401620226 with game_id missing on three plays (one of them in a second-chance window) and on one box row.
    """
    pbp, _, pb = _frames("wnba", "401620226")
    flagged = second_chance_plays(pbp, league="wnba")
    window = flagged.with_row_index("_i").filter(pl.col("sc_play_pts") > 0)["_i"][0]
    rows = [0, int(window), pbp.height - 1]
    bad = _without_id(pbp, rows, kind)
    kept = bad.with_row_index("_i").filter(pl.col("_i").is_in(rows) == False).drop("_i")
    msg = r"^second_chance: dropped rows without a game_id \(3 pbp\)$"

    with pytest.warns(UserWarning, match=msg) as rec:
        team = team_second_chance_box(bad, league="wnba")
    assert len([w for w in rec if issubclass(w.category, UserWarning)]) == 1
    assert team["game_id"].to_list() == [401620226, 401620226]  # no game of the id-less rows
    assert team.equals(team_second_chance_box(kept, league="wnba"))

    with pytest.warns(UserWarning, match=msg):
        plays = second_chance_plays(bad, league="wnba")
    assert plays.height == pbp.height - 3
    assert plays.equals(second_chance_plays(kept, league="wnba"))

    bad_box = _without_id(pb, [0], kind)
    with pytest.warns(UserWarning, match=r"^second_chance: dropped rows without a game_id \(3 pbp, 1 player_box\)$"):
        players = player_second_chance_box(bad, bad_box, league="wnba")
    assert players["game_id"].null_count() == 0
    assert players.height == pb.height - 1
    assert players.equals(player_second_chance_box(kept, bad_box.slice(1), league="wnba"))


def test_season_rows_without_a_game_id_are_dropped() -> None:
    """A season input row without a game_id is no game: it is not counted in ``games`` or the sums."""
    pbp, tb, pb = _frames("wnba", "401620226")
    keys = tb.select(pl.col("game_id", "team_id").cast(pl.Int32), "season", "season_type")
    games = team_second_chance_box(pbp, league="wnba").join(keys, on=["game_id", "team_id"], how="left")
    stray = games.head(1).with_columns(pl.lit(None, dtype=pl.Int32).alias("game_id"))
    with pytest.warns(UserWarning, match=r"\(1 team_box\)$"):
        season = team_second_chance_season(pl.concat([games, stray]))
    assert season.equals(team_second_chance_season(games))
    assert season["games"].to_list() == [1, 1]
    pkeys = pb.select(pl.col("game_id", "athlete_id", "team_id").cast(pl.Int32), "season", "season_type").unique()
    pgames = player_second_chance_box(pbp, pb, league="wnba").join(pkeys, on=["game_id", "athlete_id", "team_id"])
    pstray = pgames.head(1).with_columns(pl.lit(None, dtype=pl.Int32).alias("game_id"))
    with pytest.warns(UserWarning, match=r"\(1 player_box\)$"):
        pseason = player_second_chance_season(pl.concat([pgames, pstray]))
    assert pseason.equals(player_second_chance_season(pgames))


def test_game_splits_drop_rows_without_a_game_id() -> None:
    """The splits (and their ``sc_*`` columns) leave id-less rows out with one warning instead of raising.

    Before, a null id beside the game's own made ``game_id.n_unique()`` 2 and raised "reads one game".
    """
    full = shot_coordinates(pl.read_parquet(FIX / "game_story" / "nba_401616465_pbp.parquet"))
    pb = pl.read_parquet(FIX / "game_story" / "nba_401616465_player_box.parquet")
    rows = [3, full.height // 2]
    bad = _without_id(full, rows, "null")
    kept = bad.with_row_index("_i").filter(pl.col("_i").is_in(rows) == False).drop("_i")
    with pytest.warns(UserWarning, match=r"^game_splits: dropped rows without a game_id \(2 pbp\)$") as rec:
        team = team_game_splits(bad, league="nba")
    assert len([w for w in rec if issubclass(w.category, UserWarning)]) == 1
    assert team.equals(team_game_splits(kept, league="nba"))
    with pytest.warns(UserWarning, match=r"^game_splits: dropped rows without a game_id \(2 pbp\)$") as rec:
        players = player_game_splits(bad, pb, league="nba")
    assert len([w for w in rec if issubclass(w.category, UserWarning)]) == 1  # not again from team_game_splits
    assert players.equals(player_game_splits(kept, pb, league="nba"))


def test_game_page_tables_warn_once_for_both_splits() -> None:
    """``game_page_tables`` drops the id-less rows once, so the two splits it runs do not warn about them again."""
    pbp = pl.read_parquet(FIX / "game_story" / "nba_401616465_pbp.parquet")
    tb = pl.read_parquet(FIX / "game_story" / "nba_401616465_team_box.parquet")
    pb = pl.read_parquet(FIX / "game_story" / "nba_401616465_player_box.parquet")
    rows = [3, pbp.height // 2]
    bad = _without_id(pbp, rows, "null")
    kept = bad.with_row_index("_i").filter(pl.col("_i").is_in(rows) == False).drop("_i")
    with pytest.warns(UserWarning, match=r"^game_page: dropped rows without a game_id \(2 pbp\)$") as rec:
        got = game_page_tables(bad, tb, pb, league="nba")
    assert len([w for w in rec if issubclass(w.category, UserWarning)]) == 1
    want = game_page_tables(kept, tb, pb, league="nba")
    for k in ("team_game_splits", "player_game_splits"):
        assert got[k].equals(want[k]), k


def test_a_release_frame_reads_threes_from_its_raw_coordinates() -> None:
    """NBA 401616465 (2023-24): ``points_attempted`` is there and empty on every play.

    Rozier's miss (play 385, "misses running pullup jump shot") is a three by its spot alone. With no distance and no
    "three point" in any text, the spots still give every second-chance three the text gave.
    """
    pbp = pl.read_parquet(SC / "nba_401616465_pbp.parquet")
    assert pbp["points_attempted"].null_count() == pbp.height
    threes = _split_events(_with_coordinates(pbp)).filter(pl.col("_three") == True)["game_play_number"].to_list()
    assert 385 in threes
    # ESPN's own wording for a three it does not name; a bare "jumper" is a two
    text = (
        pl.col("text")
        .str.replace(r"(?i)three point (jumper|shot)?", "step back jumpshot")
        .str.replace(r"\d+-foot ", "")
    )
    bare = pbp.with_columns(text.alias("text"))
    want = team_second_chance_box(pbp, league="nba").select("team_id", "sc_fg3a", "sc_fg3m", "sc_pts")
    assert want["sc_fg3a"].sum() > 0
    got = team_second_chance_box(bare, league="nba").select("team_id", "sc_fg3a", "sc_fg3m", "sc_pts")
    assert got.equals(want)
    ref = _reference_walk(bare, 4)
    assert {t: c["sc_fg3a"] for t, c in ref.items()} == dict(got.select("team_id", "sc_fg3a").iter_rows())
    no_spot = bare.drop("coordinate_x_raw", "coordinate_y_raw")
    # without a spot only the made threes are left (they scored 3), and without the score none is
    left = team_second_chance_box(no_spot, league="nba")
    assert left["sc_fg3a"].to_list() == left["sc_fg3m"].to_list() == want["sc_fg3m"].to_list()
    assert left["sc_fg3m"].sum() > 0
    assert team_second_chance_box(no_spot.drop("score_value"), league="nba")["sc_fg3a"].sum() == 0


@pytest.mark.parametrize(
    ("text", "home", "away", "points"),
    [
        ("Briana Day made Layup.  Briana Day made Free Throw.", [0, 0, 0, 3], 0, 3),
        ("Mitchell Young made 2 Free Throws.", [0, 0, 0, 2], 0, 2),
        ("Mitchell Young made 2 Free Throws.", [0, 0, 0, 0], 0, 1),  # a stale score: the one free throw it was read as
        ("Briana Day made Free Throw.", [0, 0, 0, 3], 0, 1),  # one basket on the row stays one, whatever the score does
        ("Briana Day makes technical free throw", [0, 0, 0, 3], 0, 1),
        ("Sean Mosley made three Free Throws.", [0, 0, 0, 3], 0, 3),
        ("Briana Day made Three Point Jumper.  Briana Day made Free Throw.", [0, 0, 0, 4], 0, 4),
        ("Briana Day made Layup.  Briana Day missed Free Throw.", [0, 0, 0, 2], 0, 2),
        ("Briana Day made Layup.  Ann Lee made Free Throw.", [0, 0, 0, 3], 0, 3),  # two players of one team
        (
            "Opp One made Layup.  Briana Day made Free Throw.",
            [0, 0, 0, 1],
            2,
            1,
        ),  # the other team's basket is not theirs
        ("Opp One made Layup.  Briana Day made Free Throw.", [0, 0, 0, 3], 2, 1),  # nor with late points on the row
        ("Maya Moore makes ", [0, 0, 0, 5], 0, 1),  # a cut-off text tells no other basket
        ("Briana Day made  Free Throw.", [0, 0, 0, 5], 0, 1),
        ("Briana Day makes clear-path free throw", [0, 0, 0, 5], 0, 1),
        ("Briana Day made Layup.  Briana Day made Free Throw.", [0, 0, 0, 7], 0, 3),  # a score catching up on this row
        ("Briana Day made one of two Free Throws.", [0, 0, 0, 3], 0, 1),
        ("Briana Day makes 1 of 2 free throws", [0, 0, 0, 3], 0, 1),
        ("Briana Day makes 2 of 2 free throws", [0, 0, 0, 3], 0, 2),
        ("Briana Day makes 3 of 3 free throws", [0, 0, 0, 3], 0, 3),
        ("Briana Day made 3 technical Free-Throws.", [0, 0, 0, 3], 0, 3),
        ("Briana Day made Layup.  Ann Lee missed Three Point Jumper.  Briana Day made Free Throw.", [0, 0, 0, 4], 0, 3),
        (None, [0, 0, 0, 3], 0, 1),
    ],
)
def test_a_row_of_several_baskets_counts_them_all(text: str | None, home: list[int], away: int, points: int) -> None:
    pbp = pl.DataFrame(
        {
            "game_id": [1] * 4,
            "game_play_number": [1, 2, 3, 4],
            "period_number": [1] * 4,
            "start_quarter_seconds_remaining": [500, 490, 488, 480],
            "team_id": [7, 7, 7, 7],
            "type_text": ["JumpShot", "Offensive Rebound", "PersonalFoul", "MadeFreeThrow"],
            "text": ["A missed Jumper.", "A Offensive Rebound.", "Foul on B.", text],
            "shooting_play": [True, False, False, True],
            "scoring_play": [False, False, False, True],
            "home_score": home,
            "away_score": [0, 0, 0, away],
            "home_team_id": [7] * 4,
            "away_team_id": [8] * 4,
        }
    )
    assert second_chance_plays(pbp)["sc_play_pts"].to_list() == [0, 0, 0, points]


def test_a_text_column_of_nothing_but_nulls_counts_a_free_throw_as_one() -> None:
    pbp = pl.DataFrame(
        {
            "game_id": [1] * 3,
            "game_play_number": [1, 2, 3],
            "period_number": [1] * 3,
            "start_quarter_seconds_remaining": [500, 490, 480],
            "team_id": [7] * 3,
            "type_text": ["JumpShot", "Offensive Rebound", "MadeFreeThrow"],
            "text": [None] * 3,
            "shooting_play": [True, False, True],
            "scoring_play": [False, False, True],
            "home_score": [0, 0, 1],
            "away_score": [0] * 3,
            "home_team_id": [7] * 3,
            "away_team_id": [8] * 3,
        }
    )
    assert pbp.schema["text"] == pl.Null
    assert second_chance_plays(pbp)["sc_play_pts"].to_list() == [0, 0, 1]


# --- college feeds without turnovers (through 2007-08, and part of 2008-09) ---------------------------------------


def _no_turnovers() -> pl.DataFrame:
    """LSU (99) at Tennessee (2633), February 9, 2006: 283 plays, none a turnover."""
    return pl.read_parquet(SC / "wbb_260402633_pbp.parquet")


def test_a_side_scoring_twice_in_a_row_has_two_possessions_without_turnovers() -> None:
    """Counted by hand from the play text: the basket that ends a second chance ends the possession."""
    got = team_second_chance_box(_no_turnovers(), league="wbb").sort("team_id")
    assert got.select("team_id", "sc_fta", "sc_pts").rows() == [(99, 3, 9), (2633, 1, 20)]


def test_a_possession_after_an_unlisted_turnover_has_no_known_start() -> None:
    """Not ``made_shot``: the side's own basket did not hand it the ball."""
    poss = _possessions(_split_events(_with_coordinates(_no_turnovers())), "wbb", 2)
    again = poss.filter(
        (pl.col("offense") == pl.col("offense").shift(1)) & (pl.col("period") == pl.col("period").shift(1))
    )
    assert again.height > 0
    assert set(again["start_type"]) <= {"other", "def_rebound"}


def test_a_game_that_lists_a_turnover_is_short_or_plays_quarters_is_left_alone() -> None:
    pbp = _no_turnovers()
    made = pl.col("scoring_play") & (pl.col("team_id") == 99)
    first = pbp.filter(made)["game_play_number"][0]
    listed = pbp.with_columns(
        pl.when(pl.col("game_play_number") == first + 1)
        .then(pl.lit("Someone Turnover."))
        .otherwise(pl.col("text"))
        .alias("text")
    )
    clock = pl.col("start_quarter_seconds_remaining") * 0.6  # periods of twelve minutes, as the NBA plays
    for frame in (listed, pbp.head(90), pbp.with_columns(clock)):
        runs = _split_events(_with_coordinates(frame)).filter(pl.col("_new")).select("_team", "period_number")
        again = (runs["_team"] == runs["_team"].shift(1)) & (runs["period_number"] == runs["period_number"].shift(1))
        assert not again.any()


@pytest.mark.parametrize(
    ("clock", "text", "new"),
    [
        (582, "A made Free Throw.", False),
        (581, "A made Free Throw.", True),
        (600, "A made Two Point Jumper.", False),  # a clock that runs backward says nothing
        (570, "A Offensive Rebound.", False),  # of a miss the feed lists late or not at all
        (570, "A Defensive Rebound.", True),
        (590, "A made Free Throw.", False),  # the and-one, at the basket's clock
        (584, "A made Free Throw.", False),  # ... and where the clock ran on a few seconds
        (570, "A made Free Throw.", True),
        (590, "A made Two Point Tip Shot.", False),
        (584, "A made Two Point Jumper.", True),
        (589, "A made Two Point Jumper.", True),
        (570, "A missed Two Point Jumper.", True),
    ],
)
def test_what_follows_a_basket_by_the_same_side(clock: int, text: str, new: bool) -> None:
    """After its own basket a side has the ball again only once the other side lost it: on a later clock."""
    assert _starts([(590, "A made Two Point Layup.", 1), (clock, text, 1)])[-1] is new


def test_free_throws_far_apart_are_one_trip_unless_a_foul_came_between() -> None:
    first, second, foul = (590, "A made Free Throw.", 1), (575, "A made Free Throw.", 1), (576, "Foul on B.", 2)
    assert _starts([first, second])[-1] is False
    assert _starts([first, foul, second])[-1] is True
    assert _starts([first, (575, "C made Free Throw.", 1)])[-1] is True  # another shooter: another trip


def test_a_technicals_free_throw_is_no_basket_the_side_lost_the_ball_after() -> None:
    """Those games call it a plain free throw. The shooters keep the ball they had, so no turnover came between."""
    board, shot = (590, "A Defensive Rebound.", 1), (540, "A missed Two Point Jumper.", 1)
    technical, fts = (560, "Technical Foul on B", 2), [(560, "A made Free Throw.", 1)] * 2
    assert _starts([board, technical, *fts, shot])[-4:] == [False] * 4  # men's 2007-08, 280382739
    assert _starts([board, *fts, technical, shot])[-1] is False  # listed after its free throws
    assert _starts([board, (560, "Foul on B", 2), *fts, shot])[-1] is True
    # the side's own basket before the technical still says the other side lost the ball
    basket = (590, "A made Two Point Layup.", 1)
    assert _starts([basket, technical, *fts, shot])[-3:] == [False, False, True]
    assert _starts([board, (560, "A made Two Point Layup.", 1), technical, *fts, shot])[-1] is True
    # ... but not once the other side has had free throws of its own there (men's 2007-08, 280362633)
    theirs = [(560, "Foul on A", 1), *[(560, "B made Free Throw.", 2)] * 2]
    assert _starts([basket, *theirs, technical, *fts, shot])[-1] is False
    # a technical at another clock says nothing about these free throws
    assert _starts([board, (580, "Technical Foul on B", 2), (560, "Foul on B", 2), *fts, shot])[-1] is True


def test_a_game_needs_70_shots_and_no_turnover_that_says_so() -> None:
    again = [(590, "A made Two Point Layup.", 1), (570, "A missed Two Point Jumper.", 1)]
    assert _starts(again, shots=68)[-1] is True
    assert _starts(again, shots=67)[-1] is False
    timeout, turnover = (400, "Official TV Timeout.", 2), (400, "B Turnover.", 2)
    assert _starts([*again, timeout])[-2] is True  # mistyped by ESPN as "Foul Turnover"
    assert _starts([*again, turnover])[-2] is False
    assert _starts([*again, (400, "24 second", 2)])[-2] is False  # WNBA 220623012, played in halves
    assert _starts([*again, *[(400, "nan", 2)] * 5])[-6] is True
    assert _starts([*again, *[(400, "nan", 2)] * 6])[-7] is False  # real ones, their text lost


def _starts(last: list[tuple[int, str, int]], shots: int = 70) -> list[bool]:
    """Which plays start a possession when ``last`` ends a full game that lists no turnover."""
    rows = [(1000 - 410 * (i % 2), "A missed Two Point Jumper.", 1 + i % 2) for i in range(shots)]
    rows += last
    pbp = pl.DataFrame(rows, schema=["start_quarter_seconds_remaining", "text", "team_id"], orient="row").with_columns(
        pl.lit(1).alias("game_id"),
        pl.int_range(pl.len()).alias("game_play_number"),
        pl.lit(1).alias("period_number"),
        pl.when(pl.col("text").str.contains("Turnover|Timeout|nan|second"))
        .then(pl.lit("Foul Turnover"))
        .when(pl.col("text").str.contains("Rebound"))
        .then(pl.lit("Rebound"))
        .when(pl.col("text").str.contains("Free"))
        .then(pl.lit("MadeFreeThrow"))
        .otherwise(pl.lit("JumpShot"))
        .alias("type_text"),
        pl.col("text").str.contains("made|missed").alias("shooting_play"),
        pl.col("text").str.contains("made").alias("scoring_play"),
        pl.lit(0).alias("home_score"),
        pl.lit(0).alias("away_score"),
        pl.lit(1).alias("home_team_id"),
        pl.lit(2).alias("away_team_id"),
    )
    return _split_events(_with_coordinates(pbp))["_new"].to_list()
