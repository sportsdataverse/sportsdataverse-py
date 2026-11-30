"""Second-chance stats (ACC-2026-0080) on real released games.

Fixtures: ``tests/fixtures/second_chance/`` (nine games, two or three per league, with reference counts in
``hand_counts.yaml`` committed before the module was run on them; see its README) and the game-story fixtures.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
import yaml

from sportsdataverse.nba.nba_game_page import game_page_tables, shot_coordinates
from sportsdataverse.nba.nba_game_splits import player_game_splits, team_game_splits
from sportsdataverse.nba.nba_game_story import nba_game_story
from sportsdataverse.nba.nba_second_chance import (
    SC_COUNTS,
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


def test_free_throws_a_college_feed_marks_as_no_shot_still_count() -> None:
    """MBB 401700233 (2024-25) marks every free throw ``shooting_play`` false: they still count, by play type.

    Read through ``_split_events``' ``_ft`` alone, 2348's seven second-chance free throws (plays 126, 232, 360,
    361, 378, 400, 401) would go uncounted and ``sc_pts_unattributed`` would be 7 (5.5% of the 2024-25 MBB
    team-games looked like this before the fix).
    """
    pbp = pl.read_parquet(SC / "mbb_401700233_pbp.parquet")
    team = {r["team_id"]: r for r in team_second_chance_box(pbp, league="mbb").iter_rows(named=True)}
    assert team[2348]["sc_ftm"] >= 7
    assert all(r["sc_pts_unattributed"] == 0 for r in team.values())
    plays = second_chance_plays(pbp, league="mbb").filter(pl.col("game_play_number").is_in([126, 232, 360, 361]))
    assert (plays["sc_play_pts"] == 1).all()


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
