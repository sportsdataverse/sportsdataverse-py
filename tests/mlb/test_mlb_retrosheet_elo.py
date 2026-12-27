"""Team Elo ratings from real results: 1871 to 1875 from the games file and 1876 from the game logs."""

from __future__ import annotations

import importlib
import math
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mlb import mlb_retrosheet_elo

#: The package exports a function of the same name as this module.
elo_module = importlib.import_module("sportsdataverse.mlb.mlb_retrosheet_elo")
FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_retrosheet"


@pytest.fixture(scope="module")
def games() -> pl.DataFrame:
    return pl.read_parquet(FIX / "parsed" / "games.parquet").filter(pl.col("season") <= 1875)


@pytest.fixture(scope="module")
def logs() -> pl.DataFrame:
    return pl.read_parquet(FIX / "parsed" / "game_logs_1876.parquet")


@pytest.fixture(scope="module")
def clubs() -> pl.DataFrame:
    lines = (FIX / "CurrentNames.csv").read_text(encoding="latin-1").splitlines()
    rows = [line.replace('"', "").split(",")[:2] for line in lines if line.strip()]
    return pl.DataFrame(rows, schema=["franchise", "team"], orient="row")


@pytest.fixture(scope="module")
def rated(games, logs, clubs) -> pl.DataFrame:
    return mlb_retrosheet_elo(games, logs, clubs)


def _by_hand(rows: list[dict]) -> list[tuple[float, float, float]]:
    """The ratings before each game and the home team's chance, one game at a time."""
    ratings: dict[str, float] = {}
    record: dict[int, list[int]] = {}
    season = None
    out = []
    for row in rows:
        if row["season"] != season:
            season = row["season"]
            back = set()
            before = [record.get(s, [0, 0]) for s in range(season - 10, season)]
            rate = (sum(w for w, _ in before) + 162) / (sum(n for _, n in before) + 300)
            edge = 400 * math.log10(rate / (1 - rate))
        for team in {row["home_franchise"], row["away_franchise"]} - back:
            ratings[team] = 1500 + 0.67 * (ratings.get(team, 1500.0) - 1500)
            back.add(team)
        home, away = ratings[row["home_franchise"]], ratings[row["away_franchise"]]
        gap = home + edge - away
        chance = 1 / (1 + 10 ** (-gap / 400))
        out.append((home, away, chance))
        if row["forfeited"]:
            continue
        margin = row["home_runs"] - row["away_runs"]
        won = 1.0 if margin > 0 else 0.0 if margin < 0 else 0.5
        if margin:
            tally = record.setdefault(season, [0, 0])
            tally[0] += margin > 0
            tally[1] += 1
        winner_gap = gap if margin > 0 else -gap
        size = math.log(abs(margin) + 1) * 2.2 / (winner_gap * 0.001 + 2.2) if margin else 1.0
        gain = 4 * size * (won - chance)
        ratings[row["home_franchise"]], ratings[row["away_franchise"]] = home + gain, away - gain
    return out


def test_ratings_equal_a_game_by_game_walk(rated, games, logs):
    lost = set(games.filter(pl.col("forfeit").is_not_null())["gid"])
    assert len(lost) == 9 and logs["forfeit"].null_count() < logs.height
    forfeited = logs.filter(pl.col("forfeit").is_not_null()).select(
        pl.concat_str("home", pl.col("date").dt.strftime("%Y%m%d"), pl.col("number").cast(pl.Int64))
    )
    lost |= set(forfeited.to_series())
    rows = rated.with_columns(forfeited=pl.col("game_id").is_in(list(lost))).to_dicts()
    ours = rated.select("home_elo_pre", "away_elo_pre", "home_win_prob").rows()
    for row, got, want in zip(rows, ours, _by_hand(rows)):
        assert got == pytest.approx(want, abs=1e-9), row["game_id"]


def test_every_game_is_rated_once_in_the_order_played(rated, games, logs):
    assert rated.height == games.height + logs.height == rated["game_id"].n_unique()
    assert rated["date"].is_sorted()
    assert rated.null_count().sum_horizontal().item() == 0


def test_what_one_team_gains_the_other_loses(rated):
    change = rated.select(
        home=pl.col("home_elo_post") - pl.col("home_elo_pre"), away=pl.col("away_elo_post") - pl.col("away_elo_pre")
    )
    assert (change["home"] + change["away"]).abs().max() < 1e-9


def test_a_forfeit_moves_nobody(rated, games):
    lost = games.filter(pl.col("forfeit").is_not_null())["gid"].to_list()
    rows = rated.filter(pl.col("game_id").is_in(lost))
    assert rows.height == 9
    assert rows["home_elo_pre"].to_list() == rows["home_elo_post"].to_list()


def test_a_rating_never_uses_a_later_result(rated, games, clubs):
    early = mlb_retrosheet_elo(games.filter(pl.col("season") <= 1873), franchises=clubs)
    assert early.equals(rated.head(early.height))


def test_a_club_keeps_its_rating_under_a_new_code(rated):
    # Boston's club was BS1 in the National Association and BSN in the National League of 1876.
    sides = [
        rated.select(
            "game_id",
            "season",
            "date",
            code=f"{s}_team",
            club=f"{s}_franchise",
            pre=f"{s}_elo_pre",
            post=f"{s}_elo_post",
        )
        for s in ("home", "away")
    ]
    boston = pl.concat(sides).filter(pl.col("club") == "ATL").sort("date", "game_id")
    old, new = boston.filter(pl.col("season") == 1875), boston.filter(pl.col("season") == 1876)
    assert set(old["code"]) == {"BS1"} and set(new["code"]) == {"BSN"}
    assert old["post"][-1] > 1600
    assert new["pre"][0] == pytest.approx(1500 + 0.67 * (old["post"][-1] - 1500))


def test_exhibitions_are_left_out(rated, games, clubs):
    kinds = pl.when(pl.int_range(pl.len()) == 0).then(pl.lit("exhibition")).otherwise("gametype")
    out = mlb_retrosheet_elo(games.with_columns(gametype=kinds), franchises=clubs)
    assert out.height == games.height - 1


def test_without_arguments_every_source_is_fetched(monkeypatch, games, logs, clubs):
    asked = []

    def fake_logs(seasons):
        asked.append(list(seasons))
        return logs

    monkeypatch.setattr(elo_module, "load_mlb_retrosheet_games", lambda: games)
    monkeypatch.setattr(elo_module, "load_mlb_retrosheet_game_logs", fake_logs)
    monkeypatch.setattr(elo_module, "load_mlb_retrosheet_franchises", lambda: clubs)
    assert mlb_retrosheet_elo().height == games.height + logs.height
    assert asked == [list(range(1876, 1895))]


def test_no_games_give_no_rows_and_every_column(rated, games, logs, clubs):
    empty = mlb_retrosheet_elo(games.clear(), logs.clear(), clubs)
    assert empty.height == 0 and empty.schema == rated.schema


def test_return_as_pandas(games, logs, clubs):
    out = mlb_retrosheet_elo(games, logs, clubs, return_as_pandas=True)
    assert type(out).__module__.startswith("pandas") and len(out) == games.height + logs.height
