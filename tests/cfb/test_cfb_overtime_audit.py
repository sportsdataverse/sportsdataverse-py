"""Check the independent scoring and possession evidence behind issue #633."""

from pathlib import Path

import polars as pl


FIX = Path(__file__).parent / "fixtures" / "wp_overtime"


def test_ot2_accounting_covers_the_holdout_and_score_only_games():
    audit = pl.read_csv(FIX / "ot2_2022_2025.csv")
    holdout = pl.read_parquet(FIX / "overtime_2022_2025.parquet").filter(pl.col("period") == 6)
    assert audit.height == audit["game"].n_unique() == 60
    assert set(holdout["game_id"]) <= set(audit["game"])
    assert audit["duplicate_ids"].sum() == 0
    sides = sum(pl.col(f"{team}_opening_id").is_not_null().cast(pl.Int8) for team in ("home", "away"))
    rows = audit.with_columns(sides=sides)
    assert rows.group_by("season").agg(*[(pl.col("sides") == n).sum().alias(str(n)) for n in (2, 1, 0)]).sort(
        "season"
    ).rows() == [(2022, 14, 1, 1), (2023, 8, 4, 2), (2024, 13, 2, 1), (2025, 9, 5, 0)]
    assert set(rows.filter(pl.col("sides") == 0)["game"]) == {401416595, 401520331, 401532612, 401643846}
    assert rows.filter(pl.col("sides") == 0)["score_ids"].str.len_chars().min() > 0
