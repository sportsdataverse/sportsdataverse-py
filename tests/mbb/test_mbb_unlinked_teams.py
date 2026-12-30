"""A team that no chain of games links to the league has no rank: its rating is not on the league's scale.

ESPN's 2013-14 men's season holds one game between two small schools that met nobody else, and the published ratings put
the winner first in the country. Rows are real (``tests/fixtures/mbb_unlinked_teams/README.md``).
"""

import importlib
from pathlib import Path

import polars as pl
import pytest

ratings = importlib.import_module("sportsdataverse.mbb.mbb_team_ratings")
wbb_loaders = importlib.import_module("sportsdataverse.wbb.wbb_loaders")
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "mbb_unlinked_teams"

GRINNELL, ROCHESTER = "65", "107738"
SAVANNAH_STATE, CARVER, MORRIS = "2542", "111958", "571"

# A group that splits into two sides never settles; tests/common/test_ratings_iterative.py asserts the warning.
pytestmark = pytest.mark.filterwarnings(
    r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
)


def _load(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / f"{name}.parquet")


def _serve(monkeypatch, module, lg: str, season: str, prior: pl.DataFrame) -> None:
    # ponytail: no player box is needed, every game here has a team box
    monkeypatch.setattr(module, f"load_{lg}_schedule", lambda seasons: _load(f"schedule_{season}"))
    monkeypatch.setattr(module, f"load_{lg}_team_boxscore", lambda seasons: _load(f"team_box_{season}"))
    monkeypatch.setattr(ratings, "load_preseason_prior", lambda *a, **k: prior)


def test_two_schools_that_met_once_are_rated_but_not_ranked(monkeypatch):
    _serve(monkeypatch, ratings, "mbb", "mens_2014", pl.DataFrame(schema=ratings.PRIOR_SCHEMA))
    out = ratings.mbb_team_ratings(2014)
    pair = pl.col("team_id").is_in([GRINNELL, ROCHESTER])
    # the winner's margin is the largest rating of all, which is how it came to be ranked first
    assert out.sort("adj_em", descending=True)["team_id"][0] == GRINNELL
    assert out.filter(pair).select(pl.col("rank", "rank_blend").null_count()).row(0) == (2, 2)
    big_ten = out.filter(~pair)
    assert big_ten.height == 12
    # the others keep a full ranking from 1, and the unranked sort last
    assert big_ten["rank"].to_list() == big_ten["rank_blend"].to_list() == list(range(1, 13))
    assert out["team_id"].to_list()[:12] == big_ten["team_id"].to_list()


def test_a_preseason_prior_places_its_whole_group_in_the_blend(monkeypatch):
    """Savannah State and Morris have a prior; Carver has none, and is placed through its game against Savannah State."""
    _serve(monkeypatch, wbb_loaders, "wbb", "womens_2020", _load("prior_womens_2020"))
    out = ratings.mbb_team_ratings(2020, league="womens")
    group = out.filter(pl.col("team_id").is_in([SAVANNAH_STATE, CARVER, MORRIS]))
    assert group.height == 3
    assert CARVER not in _load("prior_womens_2020")["team_id"].to_list()
    assert group["rank"].null_count() == 3
    assert out["rank_blend"].null_count() == 0
    assert out["rank"].drop_nulls().sort().to_list() == list(range(1, out.height - 2))
