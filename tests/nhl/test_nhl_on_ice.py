"""Skater and line tables on four real games, against MoneyPuck's own per-game rows and an independent recount.

``mp_skater_games.parquet`` is MoneyPuck's table for three of the games (credit: MoneyPuck.com). Counts that do
not depend on an expected goals model must be equal. The third game, 2025020384, was captured before the league
published its overtime line changes, so its five overtime minutes are missing from our ice time and not theirs.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nhl import nhl_line_games, nhl_shot_value, nhl_skater_games, nhl_skater_totals

FIX = Path(__file__).parent.parent / "fixtures" / "nhl_player_impact"
NO_OT_CHART = 2025020384
SWAPPED_GOALIE = 2025020528  # Seattle's goalie has no shift for his last eight minutes, but the plays have him in net
BOX = ["shot_attempts", "goals", "shots_on_goal", "hits", "penalty_minutes", "faceoffs_won"]
BOX += ["shift_starts_offensive", "shift_starts_defensive"]
CLOCK = ["ice_time", "bench_time", "shifts", "shift_starts_fly", "shift_ends_fly"]


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIX / "shot_value_pbp.parquet")


@pytest.fixture(scope="module")
def shots(pbp: pl.DataFrame) -> pl.DataFrame:
    return nhl_shot_value(pbp, xg_scored=True)


@pytest.fixture(scope="module")
def positions() -> pl.DataFrame:
    return pl.read_parquet(FIX / "shot_value_players.parquet").select("player_id", position="position_code")


@pytest.fixture(scope="module")
def games(pbp: pl.DataFrame, shots: pl.DataFrame, positions: pl.DataFrame) -> pl.DataFrame:
    return nhl_skater_games(pbp, shots, positions=positions)


@pytest.fixture(scope="module")
def both(games: pl.DataFrame) -> pl.DataFrame:
    """Our rows beside MoneyPuck's (``_mp``)."""
    names = {"5on5": "5v5", "5on4": "5v4", "4on5": "4v5"}
    theirs = pl.read_parquet(FIX / "mp_skater_games.parquet").with_columns(pl.col("situation").replace(names))
    out = games.join(theirs, on=["game_id", "player_id", "situation"], suffix="_mp")
    assert out.height == theirs.height == 540
    return out


def _off(frame: pl.DataFrame, column: str) -> int:
    return int((frame[column].cast(pl.Float64) - frame[f"{column}_mp"]).abs().gt(0.5).sum())


@pytest.mark.parametrize("column", BOX)
def test_a_skaters_own_counts_equal_moneypucks(both: pl.DataFrame, column: str) -> None:
    assert _off(both.filter(pl.col("situation") == "all"), column) == 0


@pytest.mark.parametrize("column", CLOCK)
def test_the_clock_equals_moneypucks(both: pl.DataFrame, column: str) -> None:
    full = both.filter((pl.col("situation") == "all") & (pl.col("game_id") != NO_OT_CHART))
    assert full.height == 72 and _off(full, column) == 0


def test_game_score_equals_moneypucks(both: pl.DataFrame) -> None:
    """Their weights: every skater within .4, and the season-long constant would show as a shift in the mean."""
    d = both.filter(pl.col("situation") == "all").select(d=pl.col("game_score") - pl.col("game_score_mp"))["d"]
    assert d.abs().max() < 0.41 and abs(d.mean()) < 0.01


def test_a_goalie_the_chart_forgot_is_not_an_empty_net(both: pl.DataFrame) -> None:
    five = both.filter((pl.col("situation") == "5v5") & (pl.col("game_id") == SWAPPED_GOALIE))
    assert _off(five, "ice_time") == _off(five, "bench_time") == _off(five, "shifts") == 0


def test_a_missing_overtime_chart_is_unknown_not_bench_time(both: pl.DataFrame) -> None:
    game = both.filter((pl.col("situation") == "all") & (pl.col("game_id") == NO_OT_CHART))
    # three a side for 301 seconds, less the final second either table may drop
    assert game["ice_time_mp"].sum() - game["ice_time"].sum() == 1800
    # regulation and nothing more
    assert (game["ice_time"] + game["bench_time"]).unique().to_list() == [3600]
    # what they did in overtime is still theirs
    assert _off(game, "shot_attempts") == 0


def test_situations_add_up_to_all(games: pl.DataFrame) -> None:
    parts = games.filter(pl.col("situation") != "all").group_by("game_id", "player_id")
    whole = games.filter(pl.col("situation") == "all")
    skip = {"season", "game_id", "player_id", "is_home", "ice_time_rank", "game_score"}
    sums = [c for c, t in games.schema.items() if t.is_numeric() and c not in skip and games[c].null_count() == 0]
    j = whole.join(parts.agg(pl.col(sums).sum()), on=["game_id", "player_id"], suffix="_sum")
    assert len(sums) > 80
    for c in sums:
        assert (j[c] - j[f"{c}_sum"]).abs().max() < 1e-9, c


def test_every_attempt_is_on_the_ice_or_on_the_bench(games: pl.DataFrame, shots: pl.DataFrame) -> None:
    """A regulation-only game: for each skater, on-ice plus bench attempts are the team's."""
    g = 2014020232
    whole = games.filter((pl.col("game_id") == g) & (pl.col("situation") == "all"))
    s = shots.filter(pl.col("game_id") == g)
    for home in (True, False):
        mine = whole.filter(pl.col("is_home") == home)
        for side, taken in (("for", home), ("against", not home)):
            total = s.filter(pl.col("is_home") == taken).height
            both = mine[f"on_{side}_shot_attempts"] + mine[f"bench_{side}_shot_attempts"]
            assert both.unique().to_list() == [total]


def test_shots_after_a_shift_match_a_recount(pbp: pl.DataFrame, shots: pl.DataFrame, games: pl.DataFrame) -> None:
    """Walk one team's line changes by hand: attempts one to five seconds after leaving on the fly."""
    g = 2014020232
    p = pbp.filter(pl.col("game_id") == g)
    draws = set(p.filter(pl.col("event_type") == "FACEOFF")["game_seconds"])
    period = dict(p.filter(pl.col("period").is_not_null()).select("game_seconds", "period").iter_rows())
    s = shots.filter(pl.col("game_id") == g).select("game_seconds", "period", "is_home").rows()
    side = {r["player_id"]: r["is_home"] for r in games.filter(pl.col("game_id") == g).iter_rows(named=True)}
    got = {
        r["player_id"]: (r["after_shift_for_shot_attempts"], r["after_shift_against_shot_attempts"])
        for r in games.filter((pl.col("game_id") == g) & (pl.col("situation") == "all")).iter_rows(named=True)
    }
    want = {i: [0, 0] for i in side}
    changes = p.filter(pl.col("event_type") == "CHANGE").select("game_seconds", "ids_on", "ids_off").rows()
    for t, on, off in changes:
        if t in draws:
            continue
        back = {i for u, more, _ in changes if u == t for i in more.split(", ")}
        for i in off.split(", "):
            if int(i) not in side or i in back:
                continue
            for u, per, home in s:
                if t < u <= t + 5 and per == period.get(t, per):
                    want[int(i)][0 if home == side[int(i)] else 1] += 1
    assert {i: tuple(v) for i, v in want.items()} == got
    assert sum(v[0] + v[1] for v in want.values()) > 20


def test_a_delayed_penalty_is_filed_under_the_play_it_was_called_on(games: pl.DataFrame) -> None:
    """2025020384, 18:50 of the first: the Ducks take a penalty while the Kings' goalie is already off for a sixth
    skater. The feed reads 5v6; the call was made at even strength."""
    r = games.filter((pl.col("game_id") == NO_OT_CHART) & (pl.col("player_id") == 8475462))
    assert dict(r.select("situation", "penalties_taken").iter_rows())["5v5"] == 1


def test_line_time_is_the_seconds_its_players_share(games: pl.DataFrame, pbp, shots, positions) -> None:
    lines = nhl_line_games(pbp, shots, positions)
    assert set(lines["line_type"]) == {"line", "pair"}
    ids = lines.with_columns(player_id=pl.col("unit_ids").str.split("-")).explode("player_id", empty_as_null=True)
    assert ids.group_by("game_id", "unit_ids", "line_type").len().select("line_type", "len").unique().height == 2
    per = ids.with_columns(pl.col("player_id").cast(pl.Int64)).group_by("game_id", "player_id").agg(
        pl.col("ice_time", "on_for_shot_attempts", "on_against_goals").sum()
    )  # fmt: skip
    five = games.filter(pl.col("situation") == "5v5").select(
        "game_id", "player_id", "ice_time", "on_for_shot_attempts", "on_against_goals"
    )
    j = per.join(five, on=["game_id", "player_id"], suffix="_5v5")
    assert j.height == per.height
    # a player is on one line at a time, so his lines can never hold more than his own 5v5 totals
    for c in ("ice_time", "on_for_shot_attempts", "on_against_goals"):
        assert (j[c] <= j[f"{c}_5v5"]).all(), c
    # and nearly all 5v5 time is played three forwards and two defencemen a side
    assert j["ice_time"].sum() / j["ice_time_5v5"].sum() > 0.9


def test_totals_sum_games_and_take_shares(games: pl.DataFrame) -> None:
    tot = nhl_skater_totals(games)
    who = tot.filter(pl.col("situation") == "5v5").row(0, named=True)
    mine = games.filter((pl.col("player_id") == who["player_id"]) & (pl.col("situation") == "5v5"))
    assert who["ice_time"] == mine["ice_time"].sum() and who["games_played"] == mine["game_id"].n_unique()
    f, a = mine["on_for_xg"].sum(), mine["on_against_xg"].sum()
    assert who["on_ice_xg_share"] == pytest.approx(f / (f + a))
    assert "ice_time_rank" in tot.columns
    with pytest.raises(ValueError, match="group by situation"):
        nhl_skater_totals(games, by="player_id")
    with pytest.raises(ValueError, match="must name"):
        nhl_skater_totals(games, by=["nobody", "situation"])


def test_missing_columns_are_named(pbp: pl.DataFrame, shots: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="ids_on"):
        nhl_skater_games(pbp.drop("ids_on"), shots)
    with pytest.raises(ValueError, match="shifts lacks"):
        nhl_skater_games(pbp, shots, shifts=pl.DataFrame({"game_id": [1]}))
    with pytest.raises(ValueError, match="position_code"):
        nhl_line_games(pbp, shots, pl.DataFrame({"player_id": [1]}))


def test_the_roster_loaders_position_column_is_read(pbp, shots, positions) -> None:
    roster = positions.rename({"position": "position_code"})
    assert nhl_line_games(pbp, shots, roster).equals(nhl_line_games(pbp, shots, positions))


def test_pandas_keeps_whole_numbers(pbp: pl.DataFrame, shots: pl.DataFrame) -> None:
    out = nhl_skater_games(pbp, shots, return_as_pandas=True)
    assert str(out["player_id"].dtype).lower().startswith("int")
    assert str(out["ice_time"].dtype).lower().startswith("int")


def test_a_penalty_against_the_side_with_an_empty_net_was_not_a_delayed_call() -> None:
    """2025020003: the Kings already had a sixth skater on when one of them went off. Nothing was pending against
    the other side, so the call belongs to six on five and not to the five on five a delayed call would mean."""
    pulled = pl.read_parquet(FIX / "pulled_net_penalty_pbp.parquet")
    games = nhl_skater_games(pulled, nhl_shot_value(pulled, xg_scored=True))
    mine = games.filter(pl.col("player_id") == 8482730).select("situation", "penalties_taken", "penalty_minutes")
    assert {s: (n, m) for s, n, m in mine.iter_rows()} == {
        "all": (1, 2), "5v5": (0, 0), "5v4": (0, 0), "4v5": (0, 0), "other": (1, 2),
    }  # fmt: skip
