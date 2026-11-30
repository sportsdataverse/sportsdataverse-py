"""The CFB drive functions take the ``load_cfb_pbp`` release as published.

The release carries team display names in ``pos_team`` / ``def_pos_team``
and the ESPN ids in ``pos_team_id`` / ``def_pos_team_id``. The drive
functions used to cast ``pos_team`` to Int64 and raised on it. The fixture
is two real 2024 games from that release (Georgia 61 v Clemson 228,
Texas 251 v Michigan 130); see ``tests/fixtures/wexp/README.md``.
"""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.wexp.engines import cfb_drive_deltas, cfb_drive_ep_responses
from sportsdataverse.wexp.features import cfb_scoring_opportunities
from sportsdataverse.wexp.postgame import postgame_we

FIXDIR = Path(__file__).resolve().parents[1] / "fixtures" / "wexp"


@pytest.fixture(scope="module")
def release() -> pl.DataFrame:
    return pl.read_parquet(FIXDIR / "cfb_pbp_release_2024_sample.parquet")


def _ids_in_name_columns(pbp: pl.DataFrame) -> pl.DataFrame:
    """The older shape: ids in pos_team, no *_id columns (what the docs told callers to build)."""
    return pbp.drop("pos_team", "def_pos_team").rename({"pos_team_id": "pos_team", "def_pos_team_id": "def_pos_team"})


def test_release_schema_is_names_plus_ids(release):
    # guard the premise: if the release stops shipping names here, this test file is moot
    assert release.schema["pos_team"] == pl.Utf8 and release.schema["pos_team_id"] == pl.Int64


def test_drive_deltas_reads_release_ids(release):
    drives = cfb_drive_deltas(release)
    assert drives.schema["off"] == pl.Int64 and drives.schema["deft"] == pl.Int64
    assert set(drives["off"].unique().to_list()) == {61, 228, 251, 130}
    assert drives.equals(cfb_drive_deltas(_ids_in_name_columns(release)))


def test_drive_ep_responses_reads_release_ids(release):
    rows = cfb_drive_ep_responses(release)
    assert rows.height == 4  # 2 games x 2 offenses
    assert set(rows["off_team_id"].to_list()) == {"61", "228", "251", "130"}
    assert rows.sort("game_id", "off_team_id").equals(
        cfb_drive_ep_responses(_ids_in_name_columns(release)).sort("game_id", "off_team_id")
    )


def test_scoring_opportunities_reads_release_ids(release):
    rows = cfb_scoring_opportunities(release)
    assert set(rows["off_team_id"].to_list()) == {"61", "228", "251", "130"}
    assert rows.sort("game_id", "off_team_id").equals(
        cfb_scoring_opportunities(_ids_in_name_columns(release)).sort("game_id", "off_team_id")
    )


def test_postgame_we_on_release_drives(release):
    # home ids as the release lists them (homeTeamId): Georgia 61, Michigan 130
    games = pl.DataFrame({"game_id": ["401628323", "401628347"], "home_team_id": ["61", "130"]})
    we = {r["game_id"]: r["pg_we"] for r in postgame_we(cfb_drive_deltas(release), games).iter_rows(named=True)}
    assert set(we) == {"401628323", "401628347"}
    # Georgia (home) beat Clemson 34-3; Texas won 31-12 at Michigan (home)
    assert we["401628323"] > 0.5 > we["401628347"]


def test_release_concat_with_older_shape_keeps_every_game(release):
    """Release rows (names + ids) stacked on older rows (ids in pos_team, no id columns)."""
    older = pl.read_parquet(FIXDIR / "cfb_pbp_drive_sample.parquet")
    mixed = pl.concat([release, older], how="diagonal_relaxed")
    assert mixed["pos_team_id"].null_count() == older.height  # the older rows carry no id column
    drives = cfb_drive_deltas(mixed)
    assert set(drives["game_id"].unique().to_list()) == {401628323, 401628347, 401110720, 401112224}
    assert drives.filter(pl.col("game_id") < 401600000).equals(cfb_drive_deltas(older))


def test_names_without_ids_raise_a_clear_error(release):
    names_only = release.drop("pos_team_id", "def_pos_team_id")
    with pytest.raises(ValueError, match="pos_team_id"):
        cfb_drive_deltas(names_only)
    with pytest.raises(ValueError, match="pos_team_id"):
        cfb_scoring_opportunities(names_only)
