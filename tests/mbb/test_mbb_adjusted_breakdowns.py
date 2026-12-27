"""adjusted_breakdowns on two real seasons (tests/fixtures/mbb_adjusted_breakdowns, 2024-25 men's and women's)."""

from __future__ import annotations

import sys
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.mbb import mbb_adjusted_breakdowns as entry
from sportsdataverse.mbb.mbb_adjusted_breakdowns import (
    _PUBLISHED,
    _box_counts,
    _home_edge,
    _rate_rows,
    _rated_games,
    adjusted_breakdowns,
)
from sportsdataverse.mbb.mbb_team_ratings import _normalize_schedule, raw_game_efficiency
from sportsdataverse.wbb import wbb_adjusted_breakdowns

FIXTURES = Path(__file__).parent.parent / "fixtures" / "mbb_adjusted_breakdowns"
FILES = {"mens": "mbb", "womens": "wbb"}

# The study's own numbers for these seasons (its reliability.csv): rated teams, games, and per rate the
# home edge and the mean of the team-game values, computed there with separate code.
STUDY = {
    "mens": (365, 5772, {"efg": (3.0902, 51.0279), "orb": (2.1108, 29.5600), "three_share": (0.7739, 39.0989)}),
    "womens": (362, 5584, {"efg": (2.8456, 46.1512), "orb": (2.0840, 30.5117), "three_share": (0.4159, 33.6514)}),
}

pytestmark = pytest.mark.filterwarnings("ignore:raw_game_efficiency:UserWarning")


def _frames(league: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    stem = FILES[league]
    return tuple(pl.read_parquet(FIXTURES / f"{kind}_{stem}_2025.parquet") for kind in ("schedule", "team_box"))  # type: ignore[return-value]


@pytest.fixture(scope="module", params=["mens", "womens"])
def season(request: pytest.FixtureRequest) -> tuple[str, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    schedule, box = _frames(request.param)
    return request.param, schedule, box, adjusted_breakdowns(schedule, box, league=request.param)


def _rated(schedule: pl.DataFrame, box: pl.DataFrame) -> pl.DataFrame:
    """The season's rated team games with both sides' box counts, as the function builds them."""
    counts = _box_counts(box)
    opp = counts.select("game_id", pl.col("team_id").alias("opp_team_id"), pl.col("dreb").alias("opp_dreb"))
    games = _rated_games(raw_game_efficiency(_normalize_schedule(schedule), box), 10)
    return games.join(counts, on=["game_id", "team_id"]).join(opp, on=["game_id", "opp_team_id"])


def test_games_home_edges_and_means_match_the_study(season):
    league, schedule, box, board = season
    teams, n_games, rates = STUDY[league]
    games = _rated(schedule, box)
    assert board.height == teams
    assert games["game_id"].n_unique() == n_games
    for rate, (edge, mean) in rates.items():
        rows = _rate_rows(games, rate)
        assert _home_edge(rows) == pytest.approx(edge, abs=6e-5)
        assert rows["off"].mean() == pytest.approx(mean, abs=6e-5)


def test_raw_values_are_the_box_scores_own_averages(season):
    """Recomputed from the box by hand: each game's rate from its counts, then the team's plain mean."""
    league, schedule, box, board = season
    kept = _rated(schedule, box).select("game_id", "team_id", "opp_team_id")
    b = box.select(
        pl.col("game_id").cast(pl.Utf8),
        pl.col("team_id").cast(pl.Utf8),
        fg="field_goals_made",
        fga="field_goals_attempted",
        tp="three_point_field_goals_made",
        tpa="three_point_field_goals_attempted",
        orb="offensive_rebounds",
        drb="defensive_rebounds",
    ).cast({pl.Int32: pl.Float64, pl.Int64: pl.Float64})
    g = kept.join(b, on=["game_id", "team_id"]).join(
        b, left_on=["game_id", "opp_team_id"], right_on=["game_id", "team_id"], suffix="_o"
    )
    c = pl.col
    by_hand = g.group_by("team_id").agg(
        efg_off_raw=(100 * (c("fg") + 0.5 * c("tp")) / c("fga")).mean(),
        efg_def_raw=(100 * (c("fg_o") + 0.5 * c("tp_o")) / c("fga_o")).mean(),
        orb_off_raw=(100 * c("orb") / (c("orb") + c("drb_o"))).mean(),
        orb_def_raw=(100 * c("orb_o") / (c("orb_o") + c("drb"))).mean(),
        three_share_def_raw=(100 * c("tpa_o") / c("fga_o")).mean(),
    )
    cols = ["team_id", *(f"{r}_{s}_raw" for r, s in _PUBLISHED[league])]
    assert_frame_equal(board.select(cols), by_hand.select(cols).sort("team_id"), abs_tol=1e-9)


def test_adjusted_values_solve_the_adjustment_equation(season):
    """Every adjusted value is the mean of its games less the opponent's level, the league mean and half the edge."""
    league, schedule, box, board = season
    games = _rated(schedule, box)
    both = {rate for rate, _ in _PUBLISHED[league] if {(rate, "off"), (rate, "def")} <= set(_PUBLISHED[league])}
    assert "efg" in both
    for rate in both:
        rows = _rate_rows(games, rate)
        adj = board.select(pl.col("team_id").alias("opp_team_id"), o=f"{rate}_off_adj", d=f"{rate}_def_adj")
        half, avg = _home_edge(rows) / 2, rows["off"].mean()
        site = pl.when(pl.col("neutral_site")).then(0.0).when(pl.col("is_home")).then(half).otherwise(-half)
        solved = (
            rows.join(adj, on="opp_team_id")
            .group_by("team_id")
            .agg(
                off=(pl.col("off") - (pl.col("d") - avg) - site).mean(),
                dfn=(pl.col("def") - (pl.col("o") - avg) + site).mean(),
            )
            .sort("team_id")
        )
        # Each side may sit on its own constant (the engine recentres), so compare the deviations.
        for side, col in (("off", "off"), ("def", "dfn")):
            diff = board[f"{rate}_{side}_adj"] - solved[col]
            assert (diff - diff.mean()).abs().max() < 0.01


def test_shrunk_and_rank(season):
    league, _, _, board = season
    for (rate, side), k in _PUBLISHED[league].items():
        p = f"{rate}_{side}"
        adj, n = board[f"{p}_adj"], board[f"{p}_n"]
        expected = adj.mean() + n / (n + k) * (adj - adj.mean())
        assert (board[f"{p}_shrunk"] - expected).abs().max() < 1e-9
        assert board[f"{p}_shrunk"].std() < adj.std()
        best = board.sort(f"{p}_shrunk", descending=side == "off")
        assert best[f"{p}_rank"][0] == 1
        assert best[f"{p}_rank"].is_sorted()
        assert n.min() >= 10


def test_adjustment_moves_teams_the_way_their_schedules_say(season):
    """2024-25's best adjusted shooting offenses, and a hard schedule raises both above their raw rate."""
    league, schedule, _, board = season
    names = _normalize_schedule(schedule).select(
        pl.col("home_team_id").cast(pl.Utf8).alias("team_id"), "home_display_name"
    )
    top = board.sort("efg_off_rank").head(1).join(names.unique("team_id"), on="team_id")
    want = {"mens": "Alabama Crimson Tide", "womens": "UConn Huskies"}[league]
    assert top["home_display_name"].item() == want
    assert top["efg_off_adj"].item() > top["efg_off_raw"].item()


def test_metrics_picks_and_orders_rates(season):
    league, schedule, box, board = season
    part = adjusted_breakdowns(schedule, box, league=league, metrics=["three_share", "efg", "efg"])
    stats = ("raw", "adj", "shrunk", "n", "rank")
    want = [f"{p}_{s}" for p in ("three_share_def", "efg_off", "efg_def") for s in stats]
    assert part.columns == ["season", "team_id", *want]
    assert_frame_equal(part, board.select(part.columns))


def test_bad_arguments():
    schedule, box = _frames("mens")
    with pytest.raises(ValueError, match=r"not published for 'mens': \['tov'\]"):
        adjusted_breakdowns(schedule, box, metrics=["efg", "tov"])
    with pytest.raises(ValueError):
        adjusted_breakdowns(schedule, box, league="nba")


def test_row_order_ids_and_early_season():
    schedule, box = _frames("mens")
    board = adjusted_breakdowns(schedule, box)
    shuffled = adjusted_breakdowns(
        schedule.sample(fraction=1.0, shuffle=True, seed=1),
        box.sample(fraction=1.0, shuffle=True, seed=2).with_columns(pl.col("team_id", "game_id").cast(pl.Utf8)),
    )
    assert_frame_equal(shuffled, board, abs_tol=1e-9)
    # By late November no team has ten rated games: the schema, no rows.
    early = schedule.filter(pl.col("game_date").cast(pl.Utf8) < "2024-11-25")
    empty = adjusted_breakdowns(early, box)
    assert empty.height == 0
    assert empty.schema == board.schema


def test_loader_entry_points(monkeypatch):
    calls = []

    def loaders(league):
        schedule, box = _frames(league)
        calls.append(league)
        return (lambda seasons: schedule), (lambda seasons: box)

    # The package exports a function of the module's own name, so reach the module through sys.modules.
    module = sys.modules["sportsdataverse.mbb.mbb_adjusted_breakdowns"]
    monkeypatch.setattr(module, "_league_loaders", loaders)
    men, women = entry(2025), wbb_adjusted_breakdowns([2025], metrics=["orb"])
    assert calls == ["mens", "womens"]
    assert men.columns[:3] == women.columns[:3] == ["season", "team_id", "team"]
    assert men["team"].null_count() == 0
    assert men.drop("team").equals(adjusted_breakdowns(*_frames("mens")))
    assert [c for c in women.columns if c.endswith("_raw")] == ["orb_off_raw", "orb_def_raw"]
    pandas = wbb_adjusted_breakdowns(2025, return_as_pandas=True)
    assert list(pandas["team_id"]) == adjusted_breakdowns(*_frames("womens"), league="womens")["team_id"].to_list()
