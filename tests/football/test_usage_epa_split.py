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
from typing import Any, Callable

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
_SPLIT = ("rush_epa", "target_epa", "epa_per_rush", "epa_per_target")


def _cfb() -> tuple[pl.DataFrame, Callable[[pl.DataFrame], dict[str, Any]]]:
    p = HERE / "fixtures" / "cfb_401769076_"
    parts = pl.read_parquet(f"{p}participants.parquet")
    roster = pl.read_parquet(f"{p}roster.parquet")
    return pl.read_parquet(f"{p}plays.parquet"), lambda pl_: create_usage_box(pl_, parts, league="cfb", rosters=roster)


def _nfl() -> tuple[pl.DataFrame, Callable[[pl.DataFrame], dict[str, Any]]]:
    summary = json.loads((NFL_FIX / f"summary_{NFL_GAME}.json").read_text())
    with gzip.open(NFL_FIX / f"plays_{NFL_GAME}.json.gz", "rt", encoding="utf-8") as fh:
        items = json.load(fh)["items"]
    parts = play_participants_from_items(items, NFL_GAME, athlete_lookup=athlete_lookup_from_summary(summary))
    proc = NFLPlayProcess(gameId=NFL_GAME, participants=parts)
    proc.espn_nfl_pbp(summary=summary)
    out = proc.run_processing_pipeline()
    plays = pl.from_dicts(out["plays"], infer_schema_length=None)
    return plays, lambda pl_: create_usage_box(pl_, parts, league="nfl")


@pytest.fixture(scope="module", params=["cfb", "nfl"])
def game(request) -> dict[str, Any]:
    plays, build = _cfb() if request.param == "cfb" else _nfl()
    box = build(plays)
    return {
        "plays": plays,
        "build": build,
        "pu": pl.from_dicts(box["player_usage"], infer_schema_length=None),
        "pg": pl.from_dicts(box["position_group_usage"], infer_schema_length=None),
    }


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


def _dual(pu: pl.DataFrame) -> dict[str, Any]:
    """The busiest player with both rushes and targets: his rates differ from the blended one."""
    both = pu.filter((pl.col("rushes") > 0) & (pl.col("targets") > 0) & pl.col("player_id").is_not_null())
    assert both.height >= 2
    return both.sort("opportunities", descending=True).row(0, named=True)


def test_target_and_rush_epa_match_the_plays(game):
    plays, pu = game["plays"], game["pu"]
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
    pu = game["pu"]
    assert ((pu["rush_epa"] + pu["target_epa"] - pu["epa"]).abs() < 1e-9).all()
    # a pure receiver has no rush rate and a pure runner no target rate
    assert pu.filter(pl.col("rushes") == 0)["epa_per_rush"].null_count() == pu.filter(pl.col("rushes") == 0).height
    assert pu.filter(pl.col("targets") == 0)["epa_per_target"].null_count() == pu.filter(pl.col("targets") == 0).height
    # the split is not the blended rate for a player with both
    d = _dual(pu)
    assert abs(d["epa_per_target"] - d["epa_per_opportunity"]) > 1e-6


def test_position_groups_sum_their_players(game):
    pu, pg = game["pu"], game["pg"]
    assert pg.height >= 3
    want = (
        pu.filter(pl.col("position_group").is_not_null())
        .group_by("pos_team", "position_group")
        .agg(pl.col("rush_epa").sum(), pl.col("target_epa").sum(), pl.col("rushes").sum(), pl.col("targets").sum())
    )
    j = pg.join(want, on=["pos_team", "position_group"], suffix="_players")
    assert j.height == want.height
    for c in ("rush_epa", "target_epa", "rushes", "targets"):
        assert ((j[c] - j[f"{c}_players"]).abs() < 1e-9).all(), c
    for r in pg.iter_rows(named=True):
        if r["rushes"]:
            assert r["epa_per_rush"] == pytest.approx(r["rush_epa"] / r["rushes"])
        if r["targets"]:
            assert r["epa_per_target"] == pytest.approx(r["target_epa"] / r["targets"])


def test_a_play_with_no_epa_counts_as_a_target_and_adds_nothing(game):
    """Null EPA adds 0 to target_epa but still counts in targets, as epa_per_opportunity does."""
    plays, pu = game["plays"], game["pu"]
    d = _dual(pu)
    hit = (pl.col("receiver_player_id").cast(pl.Utf8) == d["player_id"]) & (
        pl.col("target").cast(pl.Boolean, strict=False) == True  # noqa: E712
    )
    standing = (pl.col("scrimmage_play") == True) & (pl.col("penalty_no_play").fill_null(False) == False)  # noqa: E712
    first = plays.with_row_index("_i").filter(hit & standing & pl.col("EPA").is_not_null())["_i"][0]
    lost = plays["EPA"][first]
    nulled = plays.with_columns(
        EPA=pl.when(pl.int_range(pl.len()) == first).then(None).otherwise(pl.col("EPA")).cast(pl.Float64)
    )
    row = next(r for r in game["build"](nulled)["player_usage"] if str(r.get("player_id")) == d["player_id"])
    assert row["targets"] == d["targets"]
    assert row["target_epa"] == pytest.approx(d["target_epa"] - lost)
    assert row["epa_per_target"] == pytest.approx((d["target_epa"] - lost) / d["targets"])


def test_season_aggregate_recomputes_the_split(game):
    pu = game["pu"]
    rows = pu.with_columns(season=pl.lit(2025))
    lb = aggregate_usage_box("player_usage", [rows, rows])
    d = _dual(rows)
    got = lb.filter(pl.col("player_id") == d["player_id"]).row(0, named=True)
    for c in ("rush_epa", "target_epa"):
        assert got[c] == pytest.approx(2 * d[c]), c
    for c in ("epa_per_rush", "epa_per_target"):
        assert got[c] == pytest.approx(d[c]), c


def test_season_mixing_rows_without_the_split_nulls_it(game):
    """A game built before the split would understate the season rate; the split reads null."""
    rows = game["pu"].with_columns(season=pl.lit(2025))
    lb = aggregate_usage_box("player_usage", [rows, rows.drop(*_SPLIT)])
    for c in _SPLIT:
        assert lb[c].null_count() == lb.height, c
    assert lb["epa_per_opportunity"].drop_nulls().len() > 0


def test_a_legacy_season_leaves_a_complete_season_its_split(game):
    """One call over a legacy 2024 and a complete 2025: only 2024 loses the split."""
    pu = game["pu"]
    new = pu.with_columns(season=pl.lit(2025))
    old = pu.with_columns(season=pl.lit(2024)).drop(*_SPLIT)
    lb = aggregate_usage_box("player_usage", [old, new, new])
    s25 = lb.filter(pl.col("season") == 2025)
    s24 = lb.filter(pl.col("season") == 2024)
    assert s25.height == pu.height and s24.height == pu.height
    for c in _SPLIT:
        assert s24[c].null_count() == s24.height, c
    d = _dual(new)
    got = s25.filter(pl.col("player_id") == d["player_id"]).row(0, named=True)
    for c in ("rush_epa", "target_epa"):
        assert got[c] == pytest.approx(2 * d[c]), c
    for c in ("epa_per_rush", "epa_per_target"):
        assert got[c] == pytest.approx(d[c]), c
