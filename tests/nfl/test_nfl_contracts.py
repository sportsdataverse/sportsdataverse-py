"""``load_nfl_contract_seasons`` / ``load_nfl_contract_history`` on real rows of nflverse's contracts file.

The fixture is every row of 17 players, picked because each one trips something: see
``tests/fixtures/nfl_loaders/README.md``. Expected tables are rebuilt here with plain Python loops.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.nfl import (
    get_config,
    load_nfl_contract_history,
    load_nfl_contract_seasons,
    load_nfl_contracts,
    nfl_loaders,
    update_config,
)
from tests.conftest import skip_if_no_live

FIXTURE = Path(__file__).parents[1] / "fixtures" / "nfl_loaders" / "historical_contracts_slice.parquet"


@pytest.fixture
def raw(monkeypatch):
    frame = pl.read_parquet(FIXTURE, use_pyarrow=True)
    monkeypatch.setattr(nfl_loaders, "_fetch_release_parquet", lambda url: frame)
    mode = get_config().cache_mode
    update_config(cache_mode="off")
    yield frame
    update_config(cache_mode=mode)


def _lists(raw: pl.DataFrame, column: str) -> dict[int, list[dict]]:
    """One history list per player, in plain Python."""
    return {row[0]: row[1] or [] for row in raw.select("otc_id", column).iter_rows()}


def _player(frame: pl.DataFrame, otc_id: int) -> pl.DataFrame:
    return frame.filter(pl.col("otc_id") == otc_id)


def test_each_season_is_counted_once_per_player(raw):
    money = (
        *("base_salary", "prorated_bonus", "option_bonus", "roster_bonus", "workout_bonus", "per_game_roster_bonus"),
        *("other_bonus", "guaranteed_salary", "cap_number", "cap_percent", "cash_paid"),
    )
    expected = [
        (otc_id, int(year["year"]), year["team"] or None, *(year[c] for c in money))
        for otc_id, years in _lists(raw, "season_history").items()
        for year in years
        if year["year"] not in (None, "Total", "0")
    ]
    df = load_nfl_contract_seasons()
    assert df.select("otc_id", "season", "team", *money).rows() == sorted(expected, key=lambda row: row[:2])
    assert not df.select("otc_id", "season").is_duplicated().any()
    # Prescott has 4 contract rows upstream; the naive explode counts each season 4 times.
    assert raw.filter(pl.col("otc_id") == 4848).height == 4
    assert _player(df, 4848)["season"].to_list() == list(range(2016, 2033))


def test_season_rows_that_are_not_seasons_are_dropped(raw):
    df = load_nfl_contract_seasons()
    assert df.schema["season"] == pl.Int32
    assert df["season"].min() > 0  # Bertolet (5189) has a year "0" row
    assert _player(df, 5189).height > 0
    assert _player(df, 2856).height == 0  # Beckum: one all-null struct
    assert _player(df, 5531).height == 0  # Kragen: a null list


def test_every_contract_is_kept_once_even_when_rows_repeat(raw):
    expected = {
        otc_id: sum(any(v not in (None, "") for v in contract.values()) for contract in contracts)
        for otc_id, contracts in _lists(raw, "contract_history").items()
    }
    df = load_nfl_contract_history()
    assert {o: _player(df, o).height for o in expected} == expected
    for otc_id in expected:
        assert _player(df, otc_id)["contract_number"].to_list() == list(range(1, expected[otc_id] + 1))
    # Repeats differ only in contract_number: they are the source's, not a fan-out.
    assert df.drop("contract_number").is_duplicated().any()


def test_history_blanks_and_zero_years_are_null(raw):
    df = load_nfl_contract_history()
    upstream = [c for contracts in _lists(raw, "contract_history").values() for c in contracts]
    assert any(c["contract_type"] == "" for c in upstream) and any(c["year_signed"] == 0 for c in upstream)
    assert df.filter(pl.col("contract_type") == "").height == 0
    assert df.filter(pl.col("year_signed") == 0).height == 0


def test_history_values_match_the_struct_they_came_from(raw):
    got = _player(load_nfl_contract_history(), 4848)
    names = {"years": "yrs", "value": "total", "guaranteed": "guarantees"}
    for column in ("team", "contract_type", "status", "year_signed", "apy", "amount_earned", "percent_earned", *names):
        expected = [contract[names.get(column, column)] for contract in _lists(raw, "contract_history")[4848]]
        assert got[column].to_list() == expected, column


def test_historic_team_names_map_to_the_franchise(raw):
    pairs = {
        pair
        for df in (load_nfl_contract_seasons(), load_nfl_contract_history())
        for pair in df.select("team", "team_abbr").unique().rows()
    }
    assert {("Oilers", "TEN"), ("Washington", "WAS"), ("Redskins", "WAS"), ("Commanders", "WAS")} <= pairs
    # Only a row with no team at all (Cyrus Jones, 4773) has no abbreviation.
    assert (None, None) in pairs
    assert not [team for team, abbr in pairs if team is not None and abbr is None]


def test_impossible_cap_numbers_are_flagged_not_changed(raw):
    df = load_nfl_contract_seasons()
    assert df["cap_suspect"].null_count() == 0
    flagged = df.filter(pl.col("cap_suspect") == True).select("player", "season", "cap_number").rows()
    assert sorted(flagged) == [("Albert Haynesworth", 2006, 174.500533), ("Sheldon Brown", 2009, 2147.483647)]


def test_every_row_names_its_source(raw):
    for df in (load_nfl_contract_seasons(), load_nfl_contract_history()):
        assert df["source"].unique().to_list() == ["nflverse_otc"]
        assert df["source_url"].str.starts_with("https://overthecap.com/player/").all()


def test_two_players_sharing_a_gsis_id_stay_apart(raw):
    df = load_nfl_contract_seasons().filter(pl.col("gsis_id") == "00-0031450")
    assert set(df.select("otc_id", "player").rows()) == {(3706, "Josh Harris"), (4334, "Kevin White")}


def test_pandas_output(raw):
    for loader in (load_nfl_contract_seasons, load_nfl_contract_history):
        df = loader(return_as_pandas=True)
        assert isinstance(df, pd.DataFrame)
        assert str(df["otc_id"].dtype) == "int32[pyarrow]"
        assert df.shape == loader().shape


def test_position_is_the_active_contracts(raw):
    # Van Roten (1108) signed twice in 2026, as LG and RG; the RG deal is the active one.
    latest = raw.filter((pl.col("otc_id") == 1108) & (pl.col("year_signed") == 2026))
    assert dict(latest.select("position", "is_active").rows()) == {"LG": False, "RG": True}
    # Omar Bolden (35) has no active contract, so the most recent one decides; the file lists an older one first.
    assert raw.filter(pl.col("otc_id") == 35)["position"][0] == "WR"
    for df in (load_nfl_contract_seasons(), load_nfl_contract_history()):
        assert _player(df, 1108)["position"].unique().to_list() == ["RG"]
        assert _player(df, 35)["position"].unique().to_list() == ["CB"]


def test_a_traded_contract_has_a_row_for_each_team(raw):
    stafford = _player(load_nfl_contract_history(), 1060).filter(pl.col("year_signed") == 2017)
    rows = stafford.select("team", "status", "value", "amount_earned").rows()
    assert rows == [("Lions", "Traded", 135.0, 108.5), ("Rams", "Extended", 135.0, 20.0)]


@skip_if_no_live
def test_live_file_still_fits():
    raw = load_nfl_contracts()
    seasons, history = load_nfl_contract_seasons(), load_nfl_contract_history()
    for frame in (seasons, history):
        assert frame.height > 40_000
        # A new team nickname upstream would show up here.
        assert frame.filter(pl.col("team").is_not_null() & pl.col("team_abbr").is_null()).height == 0
    assert seasons["otc_id"].is_in(raw["otc_id"].to_list()).all()
    assert not seasons.select("otc_id", "season").is_duplicated().any()
