"""Football game excitement (``cfb_game_excitement`` / ``nfl_game_excitement``) on real released plays.

Fixtures: ``tests/fixtures/game_excitement/espn_{cfb,nfl}_pbp_gei_games.parquet`` (see that folder's README).
The oracles restate Game on Paper's own code: ``calculateGEI`` (``astro/src/resources/python.ts``), which
turns the offense's ``wp_before`` to the home side through ``pos_team``, and ``_lead_changes``
(``python/excitement.py``).
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.game_excitement import EXCITEMENT_SCHEMA
from sportsdataverse.cfb.cfb_game_excitement import GEI_SCALE, cfb_game_excitement
from sportsdataverse.nfl.nfl_game_excitement import nfl_game_excitement

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "game_excitement"
FNS = {"cfb": cfb_game_excitement, "nfl": nfl_game_excitement}


def _pbp(lg: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"espn_{lg}_pbp_gei_games.parquet")


def _home_wp(game: pl.DataFrame) -> list[float]:
    home = game["homeTeamId"][0]
    return [b if t == home else 1.0 - b for b, t in zip(game["wp_before"], game["pos_team_id"], strict=True)]


def _gop_gei(game: pl.DataFrame, *, completed: bool = True) -> float:
    """``calculateGEI`` restated; a live game's last play goes to its home WP after (``excitement.py``)."""
    g = game.sort("game_play_number")
    hw = _home_wp(g)
    hs, aws = g["homeScore"][-1], g["awayScore"][-1]
    last = (1.0 if hs > aws else 0.0 if hs < aws else 0.5) if completed else g["home_wp_after"][-1]
    nxt = [*hw[1:], last]
    return GEI_SCALE / len(hw) * sum(abs(n - w) for n, w in zip(nxt, hw, strict=True))


def _gop_lead_changes(game: pl.DataFrame) -> int:
    """``python/excitement.py`` ``_lead_changes`` restated: over scoring plays, a tie is not a lead."""
    leader, changes = 0, 0
    for row in game.sort("game_play_number").iter_rows(named=True):
        if not row["scoringPlay"]:
            continue
        m = row["homeScore"] - row["awayScore"]
        now = (m > 0) - (m < 0)
        if now:
            changes += leader not in (0, now)
            leader = now
    return changes


@pytest.mark.parametrize("lg", ["cfb", "nfl"])
def test_matches_game_on_paper(lg: str) -> None:
    pbp = _pbp(lg)
    out = FNS[lg](pbp)
    assert out.schema == pl.Schema(EXCITEMENT_SCHEMA)
    assert out.height == pbp["game_id"].n_unique() and out["completed"].all()
    for row in out.iter_rows(named=True):
        game = pbp.filter(pl.col("game_id") == row["game_id"])
        # home_wp_before is float32-derived in the release: equal to wp_before's home side to ~3e-8 a play
        assert row["gei"] == pytest.approx(_gop_gei(game), rel=1e-6, abs=1e-6)
        assert row["lead_changes"] == _gop_lead_changes(game)


@pytest.mark.parametrize("lg", ["cfb", "nfl"])
def test_season_ranks_follow_gei(lg: str) -> None:
    out = FNS[lg](_pbp(lg))
    by_gei = out.sort("gei", descending=True)
    assert by_gei["gei_rank"].to_list() == list(range(1, out.height + 1))
    assert out["gei_n"].unique().to_list() == [out.height]
    assert by_gei["gei_pct"][0] == 1.0


def test_tie_goes_to_half_and_names_no_winner() -> None:
    out = nfl_game_excitement(_pbp("nfl"))
    tie = out.filter(pl.col("game_id") == 401772921).row(0, named=True)  # GB 40, DAL 40, 2025 week 4
    assert tie["completed"] and tie["gei_rank"] is not None
    assert all(tie[c] is None for c in ("winner_team_id", "winner_low_wp", "winner_low_period", "winner_low_clock"))


@pytest.mark.parametrize("lg", ["cfb", "nfl"])
def test_winner_low_is_the_winners_lowest_wp_after_a_play(lg: str) -> None:
    pbp = _pbp(lg)
    for row in FNS[lg](pbp).filter(pl.col("winner_team_id").is_not_null()).iter_rows(named=True):
        g = pbp.filter(pl.col("game_id") == row["game_id"]).sort("game_play_number")
        home_won = g["homeScore"][-1] > g["awayScore"][-1]
        assert row["winner_team_id"] == (g["homeTeamId"] if home_won else g["awayTeamId"])[0]
        after = _home_wp(g)[1:]  # the home WP after each play but the last, which goes to the result (1.0)
        won = [w if home_won else 1.0 - w for w in after]
        i = won.index(min(won))
        assert row["winner_low_wp"] == pytest.approx(won[i], abs=1e-6)
        assert row["winner_low_period"] == g["period.number"][i]
        assert row["winner_low_clock"] == g["clock.displayValue"][i]


def test_a_stale_last_row_does_not_move_a_completed_game() -> None:
    # a final game's last row can be a timeout carrying a stale home_wp_after; the result replaces it
    pbp = _pbp("nfl")
    last = pl.col("game_play_number") == pl.col("game_play_number").max().over("game_id")
    winner_zero = pl.when(pl.col("homeScore") > pl.col("awayScore")).then(0.0).otherwise(1.0)  # the winner's WP 0
    stale = pbp.with_columns(pl.when(last).then(winner_zero).otherwise(pl.col("home_wp_after")).alias("home_wp_after"))
    cols = ["gei", "max_swing_pts", "winner_team_id", "winner_low_wp", "winner_low_period", "winner_low_clock"]
    assert nfl_game_excitement(stale).select(cols).equals(nfl_game_excitement(pbp).select(cols))


def test_a_nan_wp_is_a_null_wp() -> None:
    game = _pbp("cfb").filter(pl.col("game_id") == 401760426)
    row = game["game_play_number"][40]
    hit = pl.col("game_play_number") == row
    nan = cfb_game_excitement(
        game.with_columns(pl.when(hit).then(float("nan")).otherwise("home_wp_before").alias("home_wp_before"))
    )
    null = cfb_game_excitement(
        game.with_columns(pl.when(hit).then(None).otherwise("home_wp_before").alias("home_wp_before"))
    )
    assert nan.equals(null) and nan["gei"][0] < cfb_game_excitement(game)["gei"][0]


def test_a_game_without_wp_has_no_gei_and_no_rank() -> None:
    pbp = _pbp("cfb")
    blank = pl.col("game_id") == 401756877
    wp = ("home_wp_before", "home_wp_after")
    out = cfb_game_excitement(pbp.with_columns(pl.when(blank).then(None).otherwise(pl.col(c)).alias(c) for c in wp))
    row = out.filter(blank).row(0, named=True)
    assert row["gei"] is None and row["max_swing_pts"] is None and row["gei_rank"] is None
    assert out.filter(~blank)["gei_n"].to_list() == [1]


def test_partial_and_live_games_keep_their_gei_unranked() -> None:
    pbp = _pbp("cfb")
    top = pbp.filter(pl.col("game_id") == 401760426)
    # a stub: plays that stop in the second quarter, the game marked final (the old feed's partial records)
    stub = top.filter(pl.col("period.number") <= 2).with_columns(pl.col("game_id") + 1)
    live = pbp.filter(pl.col("game_id") == 401756877).with_columns(pl.lit(False).alias("status_type_completed"))
    out = cfb_game_excitement(pl.concat([top, stub, live]))
    for gid, game in ((401760427, stub), (401756877, live)):
        row = out.filter(pl.col("game_id") == gid).row(0, named=True)
        assert not row["completed"] and row["gei_rank"] is None and row["winner_team_id"] is None
        assert row["gei"] == pytest.approx(_gop_gei(game, completed=False), rel=1e-6, abs=1e-6)
    ranked = out.filter(pl.col("completed"))
    assert ranked["game_id"].to_list() == [401760426] and ranked["gei_n"].to_list() == [1]


def test_without_a_final_a_game_must_reach_the_fourth_quarter() -> None:
    # the NFL release has no homeFinalScore / awayFinalScore: a game marked final whose plays stop at the half is open
    half = _pbp("cfb").filter((pl.col("game_id") == 401760426) & (pl.col("period.number") <= 2))
    nulls = half.with_columns(
        pl.lit(None, dtype=pl.Int64).alias("homeFinalScore"), pl.lit(None, dtype=pl.Int64).alias("awayFinalScore")
    )
    for frame in (half.drop("homeFinalScore", "awayFinalScore"), nulls):
        row = cfb_game_excitement(frame).row(0, named=True)
        assert not row["completed"] and row["gei_rank"] is None and row["winner_team_id"] is None


def test_a_game_called_early_reaches_its_final() -> None:
    blowout = _pbp("cfb").filter(pl.col("game_id") == 401756877)
    # stopped in the third quarter at the score the release names final: completed, as a called game is
    cut = blowout.filter(pl.col("period.number") <= 3)
    called = cut.with_columns(
        pl.lit(cut["homeScore"][-1]).alias("homeFinalScore"), pl.lit(cut["awayScore"][-1]).alias("awayFinalScore")
    )
    assert cfb_game_excitement(called)["completed"].to_list() == [True]
    assert cfb_game_excitement(cut)["completed"].to_list() == [False]  # its finals say otherwise


def test_input_order_and_other_games_do_not_matter() -> None:
    pbp = _pbp("nfl")
    together = nfl_game_excitement(pbp.sample(fraction=1.0, shuffle=True, seed=7))
    alone = pl.concat([nfl_game_excitement(pbp.filter(pl.col("game_id") == g)) for g in pbp["game_id"].unique()])
    cols = ["game_id", "gei", "lead_changes", "max_swing_pts", "winner_low_wp"]
    assert together.select(cols).equals(alone.sort("game_id").select(cols))


def test_empty_missing_column_and_pandas() -> None:
    pbp = _pbp("cfb")
    empty = cfb_game_excitement(pbp.head(0))
    assert empty.height == 0 and empty.schema == pl.Schema(EXCITEMENT_SCHEMA)
    with pytest.raises(pl.exceptions.ColumnNotFoundError, match="status_type_completed"):
        cfb_game_excitement(pbp.drop("status_type_completed"))
    pdf = nfl_game_excitement(_pbp("nfl"), return_as_pandas=True)  # the tie's winner_team_id is null
    assert list(pdf.columns) == list(EXCITEMENT_SCHEMA) and len(pdf) == 3
    assert str(pdf["game_id"].dtype) == "Int64" and str(pdf["winner_team_id"].dtype) == "Int64"
    assert pdf["winner_team_id"].isna().sum() == 1


def test_a_live_game_whose_last_row_has_no_wp_after() -> None:
    game = _pbp("cfb").filter(pl.col("game_id") == 401756877).with_columns(pl.lit(False).alias("status_type_completed"))
    last = pl.col("game_play_number") == pl.col("game_play_number").max()
    for blank in (None, float("nan")):
        out = cfb_game_excitement(
            game.with_columns(pl.when(last).then(blank).otherwise("home_wp_after").alias("home_wp_after"))
        )
        g = game.sort("game_play_number")
        hw = _home_wp(g)  # the last row's swing is unknown, so only the steps between rows count
        want = GEI_SCALE / len(hw) * sum(abs(n - w) for n, w in zip(hw[1:], hw[:-1], strict=True))
        assert out["gei"][0] == pytest.approx(want, rel=1e-6, abs=1e-6) and not out["completed"][0]


def test_plays_that_name_another_winner_than_the_final_leave_the_game_open() -> None:
    top = _pbp("cfb").filter(pl.col("game_id") == 401760426)  # 23-17 in double overtime, release final 23-17
    regulation = top.filter(pl.col("period.number") <= 4)  # the plays stop at the end of regulation
    assert regulation["homeScore"][-1] == regulation["awayScore"][-1]  # tied there, against a decided final
    row = cfb_game_excitement(regulation).row(0, named=True)
    assert not row["completed"] and row["gei_rank"] is None and row["winner_team_id"] is None
    assert row["gei"] == pytest.approx(_gop_gei(regulation, completed=False), rel=1e-6, abs=1e-6)
    # the same plays with a final that agrees on the result (a 17-17 tie) score the game to it
    tied = regulation.with_columns(pl.lit(17).alias("homeFinalScore"), pl.lit(17).alias("awayFinalScore"))
    assert regulation["homeScore"][-1] == 17
    done = cfb_game_excitement(tied).row(0, named=True)
    assert done["completed"] and done["gei"] == pytest.approx(_gop_gei(tied), rel=1e-6, abs=1e-6)


def test_ranks_are_within_each_season() -> None:
    pbp = _pbp("nfl").with_columns(
        pl.when(pl.col("game_id") == 401772808).then(2024).otherwise(pl.col("season")).alias("season")
    )
    out = nfl_game_excitement(pbp)
    by_season = dict(zip(out["season"].to_list(), out["gei_n"].to_list()))
    assert by_season == {2024: 1, 2025: 2} and out.filter(pl.col("season") == 2024)["gei_rank"].to_list() == [1]
