"""Finished games with no ESPN team box are rated from the player box (real 2025 men's and 2010 women's captures).

Fixture provenance: ``tests/fixtures/mbb_missing_team_box/README.md``.
"""

import importlib
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.errors import AssetFetchError

# sportsdataverse.mbb re-exports the function under the module's own name
ratings = importlib.import_module("sportsdataverse.mbb.mbb_team_ratings")

FIX = Path(__file__).parents[1] / "fixtures" / "mbb_missing_team_box"
DRAKE_ST_AMBROSE = "401729957"  # neither box exists on ESPN


def _load(name: str, tag: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"{name}_{tag}.parquet")


@pytest.fixture
def mens(monkeypatch):
    """The three men's loaders serve the committed 2025 rows; returns them as (schedule, team, player)."""
    frames = {n: _load(n, "mens_2025") for n in ("schedule", "team_box", "player_box")}
    monkeypatch.setattr(ratings, "load_mbb_schedule", lambda seasons: frames["schedule"])
    monkeypatch.setattr(ratings, "load_mbb_team_boxscore", lambda seasons: frames["team_box"])
    monkeypatch.setattr(ratings, "load_mbb_player_boxscore", lambda seasons: frames["player_box"])
    return frames


def _rated() -> tuple[pl.DataFrame, pl.DataFrame]:
    load_schedule, load_team_box = ratings._league_loaders("mens")
    box = load_team_box([2025])
    return box, ratings.raw_game_efficiency(ratings._normalize_schedule(load_schedule([2025])), box)


def test_finished_games_without_a_team_box_are_rated(mens):
    """5 boxed games plus 6 of the 7 without a team box; the seventh has no player box either."""
    box, eff = _rated()
    assert box.schema == mens["team_box"].schema
    assert_frame_equal(box.head(mens["team_box"].height), mens["team_box"])
    finished = set(mens["schedule"]["game_id"].cast(pl.Utf8))
    assert len(finished) == 12
    assert set(eff["game_id"]) == finished - {DRAKE_ST_AMBROSE}

    # both sides of every rated game carry the schedule's final score
    sched = mens["schedule"].select(pl.col("game_id", "home_id", "away_id").cast(pl.Utf8), "home_score", "away_score")
    pts = eff.with_columns((pl.col("off_eff") * pl.col("poss") / 100).alias("pts")).join(sched, on="game_id")
    final = pl.when(pl.col("team_id") == pl.col("home_id")).then("home_score").otherwise("away_score")
    assert pts.select((pl.col("pts") - final).abs().max()).item() < 1e-9


def test_a_boxed_game_refilled_from_the_player_box_keeps_its_margin(mens, monkeypatch):
    """Hide the five real team boxes one at a time: FGA and FTA come back exactly, net efficiency nearly.

    Player rows leave out team rebounds and team turnovers, so possessions are close and not equal. Observed
    here: possessions off by at most 1.5, net efficiency by at most 0.838 points per 100.
    """
    full = mens["team_box"]
    truth = ratings.raw_game_efficiency(ratings._normalize_schedule(mens["schedule"]), full)
    gaps = []
    for game in full["game_id"].unique().sort():
        monkeypatch.setattr(ratings, "load_mbb_team_boxscore", lambda s, g=game: full.filter(pl.col("game_id") != g))
        box, eff = _rated()
        counts = ["game_id", "team_id", "season", "game_date", "field_goals_attempted", "free_throws_attempted"]
        mine = pl.col("game_id") == game
        assert_frame_equal(box.filter(mine).select(counts), full.filter(mine).select(counts), check_row_order=False)
        gaps.append(eff.filter(pl.col("game_id") == str(game)).join(truth, on=["game_id", "team_id"], suffix="_true"))
    gap = pl.concat(gaps)
    assert gap.height == full.height
    net = (pl.col("off_eff") - pl.col("def_eff")) - (pl.col("off_eff_true") - pl.col("def_eff_true"))
    poss = gap.select((pl.col("poss") - pl.col("poss_true")).abs().max()).item()
    assert (poss, gap.select(net.abs().max()).item()) == pytest.approx((1.5, 0.837854), abs=1e-6)


def test_player_points_that_miss_the_final_score_are_not_used(mens, monkeypatch):
    """One missing player row is enough to leave the game out: its counts would be short too."""
    game = 401706980  # TCU v Florida A&M
    scorer = mens["player_box"].filter((pl.col("game_id") == game) & (pl.col("points") > 0)).head(1)
    short = mens["player_box"].join(scorer.select("game_id", "athlete_id"), on=["game_id", "athlete_id"], how="anti")
    assert short.height == mens["player_box"].height - 1
    monkeypatch.setattr(ratings, "load_mbb_player_boxscore", lambda seasons: short)
    _, eff = _rated()
    assert str(game) not in set(eff["game_id"])
    assert eff["game_id"].n_unique() == 10


def test_a_starters_only_player_box_adds_nothing():
    """ESPN's 2010 women's player box has five players a side, so no game's points reach the final."""
    schedule, box, players = (_load(n, "womens_2010") for n in ("schedule", "team_box", "player_box"))
    assert players.group_by("game_id", "team_id").len()["len"].unique().to_list() == [5]
    missing = ratings._finished_games_without_box(ratings._normalize_schedule(schedule), box)
    assert missing["game_id"].n_unique() == 2
    assert_frame_equal(ratings._fill_missing_team_box(box, missing, players), box)


def test_only_finished_games_of_a_boxed_season_count_as_missing(mens):
    schedule, box = ratings._normalize_schedule(mens["schedule"]), mens["team_box"]
    n = ratings._finished_games_without_box(schedule, box).height
    assert n == 14
    unfinished = schedule.with_columns(pl.lit(False).alias("status_type_completed"))
    assert ratings._finished_games_without_box(unfinished, box).is_empty()
    level = schedule.with_columns(pl.col("home_score").alias("away_score"))
    assert ratings._finished_games_without_box(level, box).is_empty()
    # a season with no box at all stays unrated, whether the loader gives no rows or no columns
    assert ratings._finished_games_without_box(schedule, box.clear()).is_empty()
    assert ratings._finished_games_without_box(schedule, pl.DataFrame()).is_empty()
    other = schedule.with_columns(pl.lit(2004).alias("season"))
    assert ratings._finished_games_without_box(pl.concat([schedule, other], how="vertical_relaxed"), box).height == n


def test_the_player_box_is_read_only_when_a_game_is_missing_and_a_failed_read_raises(mens, monkeypatch):
    def refuse(seasons):
        raise AssetFetchError("player box unavailable")

    monkeypatch.setattr(ratings, "load_mbb_player_boxscore", refuse)
    with pytest.raises(AssetFetchError):
        _rated()
    boxed = mens["schedule"].filter(pl.col("game_id").is_in(mens["team_box"]["game_id"].unique().implode()))
    monkeypatch.setattr(ratings, "load_mbb_schedule", lambda seasons: boxed)
    box, _ = _rated()
    assert_frame_equal(box, mens["team_box"])


# Eleven matchups with no common opponent never settle: the warning is asserted in
# tests/common/test_ratings_iterative.py::test_cap_with_adj_net_still_moving_warns.
@pytest.mark.filterwarnings(
    r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
)
def test_every_public_rating_counts_the_filled_games(mens, monkeypatch):
    """mbb_team_ratings and the ledger load through the same pair, so their games agree."""
    from sportsdataverse.mbb.mbb_adjustment_ledger import mbb_adjustment_ledger

    monkeypatch.setattr(ratings, "load_preseason_prior", lambda *a, **k: pl.DataFrame(schema=ratings.PRIOR_SCHEMA))
    assert ratings.mbb_team_ratings(2025)["games"].sum() == 22
    ledger_module = importlib.import_module("sportsdataverse.mbb.mbb_adjustment_ledger")
    seen = {}

    def capture(eff, **kwargs):
        seen["games"] = eff["game_id"].n_unique()
        return eff

    # unconnected matchups cannot be adjusted against each other, so only the input is checked
    monkeypatch.setattr(ledger_module, "adjustment_ledger", capture)
    mbb_adjustment_ledger(2025)
    assert seen["games"] == 11


def test_ledger_options_reach_the_engine(mens, monkeypatch):
    """main_group cuts the frame the engine gets; team_names adds each side's schedule name."""
    ledger_module = importlib.import_module("sportsdataverse.mbb.mbb_adjustment_ledger")
    # unconnected matchups cannot be adjusted against each other, so the engine is replaced
    monkeypatch.setattr(ledger_module, "adjustment_ledger", lambda eff, **kwargs: eff)

    plain = ledger_module.mbb_adjustment_ledger(2025)
    assert plain["game_id"].n_unique() == 11 and "team" not in plain.columns
    # the only games that share teams are three of one event; the other eight are unlinked
    grouped = ledger_module.mbb_adjustment_ledger(2025, main_group=True)
    assert set(grouped["game_id"]) == {"401700174", "401700175", "401700178"}

    named = ledger_module.mbb_adjustment_ledger(2025, team_names=True)
    assert named.columns == [*plain.columns, "team", "opponent"] and named.height == plain.height
    sched = {
        str(r["game_id"]): {str(r["home_id"]): r["home_display_name"], str(r["away_id"]): r["away_display_name"]}
        for r in mens["schedule"].to_dicts()
    }
    for r in named.to_dicts():
        names = sched[r["game_id"]]
        assert (r["team"], r["opponent"]) == (names[r["team_id"]], names[r["opp_team_id"]])
        assert r["team"] and r["opponent"]
