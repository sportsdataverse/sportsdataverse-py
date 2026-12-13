"""The NBA / WNBA schedule loaders retype ESPN's STD-typed exhibitions ALLSTAR, on real release rows.

Fixture (not synthetic; README in the directory): ``bb_player_box_expected/pro_schedule_std_exhibitions``,
the raw espn_{nba,wnba}_schedules release rows of every pinned game plus three controls (the NBA 2018
All-Star Game, already ALLSTAR; a 2016 franchise game; a 1997 playoff game whose home side is named
"East All-Stars").
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.schedule_types import STD_TYPED_EXHIBITIONS, _retype_exhibitions

FIX = (
    Path(__file__).resolve().parents[1] / "fixtures" / "bb_player_box_expected" / "pro_schedule_std_exhibitions.parquet"
)
SIDE = r"(?i)all-stars|^usa$|^world$|^team |^east$|^west$"


def _rows() -> pl.DataFrame:
    return pl.read_parquet(FIX)


def test_every_pinned_id_is_an_std_typed_exhibition_in_the_release() -> None:
    raw = _rows()
    std_ex = raw.filter(
        (pl.col("season_type") == 2)
        & (pl.col("type_abbreviation") == "STD")
        & (pl.col("type_id") == 1)
        & pl.col("home_display_name").str.contains(SIDE)
        & pl.col("away_display_name").str.contains(SIDE)
    )
    assert sorted(std_ex["id"].to_list()) == sorted(STD_TYPED_EXHIBITIONS)


def test_the_hook_retypes_them_and_nothing_else() -> None:
    raw = _rows()
    out = _retype_exhibitions(raw)
    assert out.columns == raw.columns and out.height == raw.height
    hit = pl.col("id").is_in(list(STD_TYPED_EXHIBITIONS))
    assert (
        out.filter(hit).select((pl.col("type_abbreviation") == "ALLSTAR") & (pl.col("type_id") == 4)).to_series().all()
    )
    # the controls (the ALLSTAR game, the franchise game, the 1997 playoff row) come back untouched
    assert out.filter(hit == False).equals(raw.filter(hit == False))  # noqa: E712
    assert out.schema == raw.schema


def test_an_empty_or_columnless_schedule_passes_through() -> None:
    empty = _rows().clear()
    assert _retype_exhibitions(empty).equals(empty)
    bare = pl.DataFrame({"game_id": [400829482]})
    assert _retype_exhibitions(bare).equals(bare)


@pytest.mark.parametrize(("lg", "season", "game"), [("nba", 2016, 400829482), ("wnba", 2002, 220715098)])
def test_the_generated_loader_applies_the_hook(
    monkeypatch: pytest.MonkeyPatch, lg: str, season: int, game: int
) -> None:
    import importlib

    mod = importlib.import_module(f"sportsdataverse.{lg}.{lg}_loaders")
    rows = _rows().filter((pl.col("league") == lg) & (pl.col("season") == season)).drop("league")
    monkeypatch.setattr(mod, "_read_release_parquet", lambda url: rows)
    sched = getattr(mod, f"load_{lg}_schedule")(season)
    assert sched.filter(pl.col("id") == game)["type_abbreviation"].to_list() == ["ALLSTAR"]
