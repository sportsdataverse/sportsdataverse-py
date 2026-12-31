"""NBA: the bundled Basketball-Reference ids, checked against published player game logs.

Real data only: the shipped list, and ``tests/fixtures/nba_bbref_player_ids`` (first and last seasons from the
published ``nba_stats_player_game_logs`` files).
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.nba import nba_bbref_player_ids
from sportsdataverse.nba.nba_bbref_player_ids import BBREF_PLAYER_IDS_SCHEMA

ROOT = Path(__file__).resolve().parents[2]
SEASONS = ROOT / "tests" / "fixtures" / "nba_bbref_player_ids" / "player_seasons.csv"
#: The players who keep an id that the source gives to two people.
KEPT = {1630525: "johnsda08", 779: "ricegl01", 200848: "smithst03", 1823: "ndiayma01", 78561: "willina01"}
KEPT |= {76521: "davisdw01"}


@pytest.fixture(scope="module")
def ids() -> pl.DataFrame:
    return nba_bbref_player_ids()


@pytest.fixture(scope="module")
def given(ids: pl.DataFrame) -> dict[int, str | None]:
    return dict(ids.select("player_id", "bbref_player_id").iter_rows())


@pytest.fixture(scope="module")
def build():
    spec = importlib.util.spec_from_file_location("bbref_build", ROOT / "tools" / "build_nba_bbref_player_ids.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_list_is_well_formed(ids: pl.DataFrame):
    assert dict(ids.schema) == BBREF_PLAYER_IDS_SCHEMA
    assert ids.height == 5008 and ids["player_id"].is_unique().all() and ids["player_name"].null_count() == 0
    known = ids["bbref_player_id"].drop_nulls()
    assert known.len() == 4990
    assert known.is_unique().all()  # the source gives nine ids to two players each
    assert known.str.contains(r"^[a-z']{3,8}\d{2}$").all()
    assert dict(ids["match_method"].value_counts().iter_rows()) == {"by_name": 4961, "by_hand": 29, "unresolved": 18}


def test_an_empty_id_has_a_reason(ids: pl.DataFrame):
    empty = pl.col("bbref_player_id").is_null()
    assert ids.filter(empty != (pl.col("match_method") == "unresolved")).is_empty()
    assert ids.filter(empty != pl.col("note").is_not_null()).is_empty()


def test_shared_ids_go_to_the_player_the_published_seasons_support(given: dict[int, str | None]):
    assert {i: given[i] for i in KEPT} == KEPT
    assert all(given[i] is None for i in (77139, 203318, 120, 1626122, 1631466, 76522))
    # Three pairs played before the published files start, so neither player gets the id.
    assert all(given[i] is None for i in (76518, 76519, 77202, 77203, 78207, 78209))
    seasons = {r["player_id"]: r for r in pl.read_csv(SEASONS).iter_rows(named=True)}
    assert (seasons[1630525]["first_season"], seasons[200848]["first_season"]) == (2022, 2007)
    assert seasons[779]["first_season"] == 1997 and seasons[203318]["first_season"] == 2014
    assert 1626122 not in seasons and seasons[1823]["games"] == 4


def test_wrong_players_are_not_paired(ids: pl.DataFrame, given: dict[int, str | None]):
    wrong = {1641740: "clarkri01", 201195: "hillsi01", 1641817: "watsobo01", 202364: "butlemi01", 1631171: "lewismi01"}
    assert all(given[i] is None for i in wrong)
    assert not set(wrong.values()) & set(ids["bbref_player_id"].drop_nulls())


def test_numbered_ids_follow_first_seasons(ids: pl.DataFrame):
    """Players with the same letters in their id are numbered as they arrive; 1996-97 is the files' first season."""
    df = (
        pl.read_csv(SEASONS)
        .join(ids.drop("player_name"), on="player_id")
        .filter(pl.col("bbref_player_id").is_not_null() & (pl.col("first_season") > 1997))
        .with_columns(letters=pl.col("bbref_player_id").str.head(-2))
        .sort("letters", "bbref_player_id")
        .with_columns(before=pl.col("first_season").shift(1).over("letters"))
        .filter(pl.col("before").is_not_null())
    )
    assert df.height == 103
    # Bojan Bogdanovic (02) played before Bogdan (01); every other pair is in order.
    assert df.filter(pl.col("before") > pl.col("first_season"))["player_id"].to_list() == [202711]


def test_newer_players_are_absent_not_guessed(given: dict[int, str | None]):
    absent = pl.read_csv(SEASONS).filter(~pl.col("player_id").is_in(list(given)))
    assert absent.height == 20 and set(absent["first_season"]) == {2025}


def test_pandas_keeps_the_ids(ids: pl.DataFrame):
    out = nba_bbref_player_ids(return_as_pandas=True)
    assert isinstance(out, pd.DataFrame) and len(out) == ids.height
    assert out["player_id"].dtype == "int64"


def test_changing_the_result_leaves_later_calls_alone(ids: pl.DataFrame):
    nba_bbref_player_ids().columns = [f"x{i}" for i in range(ids.width)]
    assert nba_bbref_player_ids().columns == ids.columns


def test_the_build_removes_exactly_the_listed_ids(build, ids: pl.DataFrame):
    """Put the source's ids back from the build's own table: the nine shared ids and five wrong pairs return."""
    assert set(build.UNRESOLVED) == set(ids.filter(pl.col("match_method") == "unresolved")["player_id"])
    source = ids.select(
        pl.col("player_id").cast(pl.Utf8).alias("PERSON_ID"),
        pl.col("player_name").alias("DISPLAY_FIRST_LAST"),
        pl.when(pl.col("match_method") == "by_hand").then(None).otherwise(pl.col("player_name")).alias("name"),
        pl.coalesce(
            "bbref_player_id",
            pl.col("player_id").replace_strict(
                {i: b for i, (b, _) in build.UNRESOLVED.items()}, default=None, return_dtype=pl.Utf8
            ),
        ).alias("bbref_id"),
    )
    shared = source["bbref_id"].drop_nulls()
    assert shared.filter(shared.is_duplicated()).n_unique() == 9
    assert build.build(source).equals(ids)
    with pytest.raises(SystemExit, match="no longer gives the removed id"):
        build.build(source.filter(pl.col("PERSON_ID") != "120"))
