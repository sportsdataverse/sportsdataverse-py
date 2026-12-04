"""EPA per rush and per target in the usage box, on real CFB and NFL games (offline).

CFB: the 2025 CFP title game (401769076, Indiana 27, Miami 21; fixtures README).
NFL: 401872922 (the ``tests/nfl/fixtures`` summary + core play items test_usage_box.py reads).

The oracle is the play frame itself: every standing scrimmage target (rush) a player
carries, his EPA summed straight from the plays, independent of the box's long-row build.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.football.play_participants import (
    athlete_lookup_from_summary,
    play_participants_from_items,
)
from sportsdataverse.football.usage_box import aggregate_usage_box, create_usage_box
from sportsdataverse.nfl import NFLPlayProcess

HERE = Path(__file__).parent
NFL_FIX = HERE.parent / "nfl" / "fixtures"
NFL_GAME = 401872922


def _cfb() -> tuple[pl.DataFrame, dict]:
    p = HERE / "fixtures" / "cfb_401769076_"
    plays = pl.read_parquet(f"{p}plays.parquet")
    box = create_usage_box(
        plays,
        pl.read_parquet(f"{p}participants.parquet"),
        league="cfb",
        rosters=pl.read_parquet(f"{p}roster.parquet"),
    )
    return plays, box


def _nfl() -> tuple[pl.DataFrame, dict]:
    summary = json.loads((NFL_FIX / f"summary_{NFL_GAME}.json").read_text())
    with gzip.open(NFL_FIX / f"plays_{NFL_GAME}.json.gz", "rt", encoding="utf-8") as fh:
        items = json.load(fh)["items"]
    parts = play_participants_from_items(items, NFL_GAME, athlete_lookup=athlete_lookup_from_summary(summary))
    proc = NFLPlayProcess(gameId=NFL_GAME, participants=parts)
    proc.espn_nfl_pbp(summary=summary)
    out = proc.run_processing_pipeline()
    plays = pl.from_dicts(out["plays"], infer_schema_length=None)
    return plays, create_usage_box(plays, parts, league="nfl")


@pytest.fixture(scope="module", params=["cfb", "nfl"])
def game(request) -> tuple[pl.DataFrame, pl.DataFrame]:
    plays, box = _cfb() if request.param == "cfb" else _nfl()
    return plays, pl.from_dicts(box["player_usage"], infer_schema_length=None)


def _oracle(plays: pl.DataFrame, flag: str, id_col: str) -> dict[str, float]:
    """EPA summed per player over the standing scrimmage plays that carry ``flag``."""
    p = plays.filter(
        (pl.col("scrimmage_play") == True)  # noqa: E712
        & (pl.col("penalty_no_play").fill_null(False) == False)  # noqa: E712
        & (pl.col(flag).cast(pl.Boolean, strict=False).fill_null(False) == True)  # noqa: E712
        & pl.col(id_col).is_not_null()
    )
    g = p.group_by(pl.col(id_col).cast(pl.Utf8).alias("pid")).agg(pl.col("EPA").cast(pl.Float64).sum())
    return dict(zip(g["pid"].to_list(), g["EPA"].to_list()))


def test_target_and_rush_epa_match_the_plays(game):
    plays, pu = game
    tgt = _oracle(plays, "target", "receiver_player_id")
    rsh = _oracle(plays, "rush", "rusher_player_id")
    receivers = pu.filter((pl.col("targets") > 0) & pl.col("player_id").is_not_null())
    assert receivers.height >= 6
    for r in receivers.iter_rows(named=True):
        assert r["target_epa"] == pytest.approx(tgt[r["player_id"]], abs=1e-9), r["player_name"]
        assert r["epa_per_target"] == pytest.approx(tgt[r["player_id"]] / r["targets"], abs=1e-9)
    rushers = pu.filter((pl.col("rushes") > 0) & pl.col("player_id").is_not_null())
    assert rushers.height >= 3
    for r in rushers.iter_rows(named=True):
        assert r["rush_epa"] == pytest.approx(rsh[r["player_id"]], abs=1e-9), r["player_name"]
        assert r["epa_per_rush"] == pytest.approx(rsh[r["player_id"]] / r["rushes"], abs=1e-9)


def test_split_sums_to_epa_and_nulls_without_volume(game):
    _, pu = game
    assert ((pu["rush_epa"] + pu["target_epa"] - pu["epa"]).abs() < 1e-9).all()
    # a pure receiver has no rush rate and a pure runner no target rate
    assert pu.filter(pl.col("rushes") == 0)["epa_per_rush"].null_count() == pu.filter(pl.col("rushes") == 0).height
    assert pu.filter(pl.col("targets") == 0)["epa_per_target"].null_count() == pu.filter(pl.col("targets") == 0).height
    # the split is not the blended rate: some player with both differs from epa_per_opportunity
    both = pu.filter((pl.col("rushes") > 0) & (pl.col("targets") > 0))
    if both.height:
        assert ((both["epa_per_target"] - both["epa_per_opportunity"]).abs() > 1e-6).any()


def test_season_aggregate_recomputes_the_split(game):
    _, pu = game
    rows = pu.with_columns(season=pl.lit(2025))
    lb = aggregate_usage_box("player_usage", [rows, rows])
    top = rows.sort("targets", descending=True).row(0, named=True)
    got = lb.filter(pl.col("player_id") == top["player_id"]).row(0, named=True)
    assert got["target_epa"] == pytest.approx(2 * top["target_epa"])
    assert got["epa_per_target"] == pytest.approx(top["epa_per_target"])
    if top["epa_per_rush"] is None:
        assert got["epa_per_rush"] is None
    else:
        assert got["epa_per_rush"] == pytest.approx(top["epa_per_rush"])


_SPLIT = ("rush_epa", "target_epa", "epa_per_rush", "epa_per_target")


def test_season_mixing_rows_without_the_split_nulls_it(game):
    """A game built before the split would understate the season rate; the split reads null."""
    _, pu = game
    rows = pu.with_columns(season=pl.lit(2025))
    old = rows.drop(*_SPLIT)
    lb = aggregate_usage_box("player_usage", [rows, old])
    for c in _SPLIT:
        assert lb[c].null_count() == lb.height, c
    assert lb["epa_per_opportunity"].drop_nulls().len() > 0


def test_a_legacy_season_leaves_a_complete_season_its_split(game):
    """One call over a legacy 2024 and a complete 2025: only 2024 loses the split."""
    _, pu = game
    new = pu.with_columns(season=pl.lit(2025))
    old = pu.with_columns(season=pl.lit(2024)).drop(*_SPLIT)
    lb = aggregate_usage_box("player_usage", [old, new, new])
    s25 = lb.filter(pl.col("season") == 2025)
    s24 = lb.filter(pl.col("season") == 2024)
    assert s25.height == pu.height and s24.height == pu.height
    for c in _SPLIT:
        assert s24[c].null_count() == s24.height, c
    top = new.sort("targets", descending=True).row(0, named=True)
    got = s25.filter(pl.col("player_id") == top["player_id"]).row(0, named=True)
    assert got["target_epa"] == pytest.approx(2 * top["target_epa"])
    assert got["epa_per_target"] == pytest.approx(top["epa_per_target"])
    assert s25["epa_per_target"].drop_nulls().len() == new["epa_per_target"].drop_nulls().len()
