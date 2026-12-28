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


def test_independent_ncaa_drives_account_for_every_missing_side_without_creating_snaps():
    audit = pl.read_csv(FIX / "ot2_2022_2025.csv")
    drives = pl.read_csv(FIX / "ot2_ncaa_drives.csv")
    missing = {
        (row["game"], row[side]): row[f"{side}_points"]
        for row in audit.iter_rows(named=True)
        for side in ("home", "away")
        if row[f"{side}_opening_id"] is None
    }
    assert len(missing) == drives.height == 20
    assert drives["contest_id"].n_unique() == 16
    assert {(r["game"], r["team_id"]): r["points"] for r in drives.iter_rows(named=True)} == missing
    assert drives["n_plays"].min() > 0
    assert drives["start_yard_line"].str.ends_with("25").all()
    assert drives["play_rows"].to_list() == [0] * len(missing)
    # At the Peach Bowl the NCAA feed's mapped ID 251 is Texas. Keep the
    # independently checked Arizona State drive, not the touchdown by Texas.
    mismatched = drives.filter(pl.col("team_id") != pl.col("mapped_team_id"))
    assert mismatched.select("game", "team", "team_id", "mapped_team_id", "end_how").rows() == [
        (401677182, "Arizona St.", 9, 251, "INT")
    ]


def test_raw_second_overtime_requires_a_real_section():
    import pytest

    from tools.validation.cfb_overtime_ncaa import _check_empty_section

    # Verbatim OT2 block from mfb/raw/2023/2279901.json.gz at 4c6d30fee721.
    _check_empty_section(
        """<div style="border-bottom: 1px dotted #dcdddf;"><h1>2nd OT</h1></div>
<div class="drives">
</div>""",
        2279901,
    )
    # This game has only one overtime. A missing section is not evidence of an empty one.
    first_ot = FIX.parents[2] / "fixtures/cfb_ncaa/mfb_play_by_play_6386512.html"
    with pytest.raises(ValueError, match="Unrecognized"):
        _check_empty_section(first_ot.read_text(encoding="utf-8"), 6386512)


def test_ncaa_reconciliation_checks_missing_sides_and_new_play_rows():
    import pytest

    from tools.validation.cfb_overtime_ncaa import check_openings

    ledger = FIX / "ot2_2022_2025.csv"
    drives = pl.read_csv(FIX / "ot2_ncaa_drives.csv").to_dicts()
    check_openings(drives, ledger)
    with pytest.raises(ValueError, match="Unaccounted"):
        check_openings(drives[1:], ledger)
    with pytest.raises(ValueError, match="score disagrees"):
        check_openings(drives + drives[:1], ledger)
    peach = next(row for row in drives if row["game"] == 401677182)
    with pytest.raises(ValueError, match="score disagrees"):
        check_openings([{**peach, "team_id": peach["mapped_team_id"]}], ledger)
    with pytest.raises(ValueError, match="new second-overtime plays"):
        check_openings([{**peach, "play_rows": 1}], ledger)
