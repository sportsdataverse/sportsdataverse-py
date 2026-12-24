"""``load_mlb_savant_leaderboard`` and the tables made from releases, on real rows of those releases."""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._codegen_runtime import SeasonNotFoundError
from sportsdataverse.mlb import (
    MLB_SAVANT_BOARDS,
    load_mlb_savant_leaderboard,
    load_mlb_team_ids,
    mlb_loaders,
    mlb_loaders_extra,
    mlb_spin_direction_comparison,
    mlb_statcast,
)
from sportsdataverse.mlb.mlb_statcast_parsers import parse_mlb_statcast_leaderboard
from tests.conftest import skip_if_no_live

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_savant_loaders"


@pytest.fixture
def urls(monkeypatch):
    asked = []

    def read(url):
        asked.append(url)
        path = FIX / url.rsplit("/", 1)[1]
        return pl.read_parquet(path) if path.exists() else None

    monkeypatch.setattr(mlb_loaders_extra, "_read_release_parquet", read)
    return asked


def test_seasons_are_unioned_with_their_variants(urls):
    df = load_mlb_savant_leaderboard("fielding_run_value", [2016, 2026])
    base = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_savant_fielding_run_value/"
    assert urls == [f"{base}mlb_savant_fielding_run_value_{s}.parquet" for s in (2016, 2026)]
    assert df.group_by("season", "variant").len()["len"].to_list() == [2] * 6
    parts = [pl.read_parquet(FIX / u.rsplit("/", 1)[1]) for u in urls]
    assert set(df.columns) == set(parts[0].columns) | set(parts[1].columns)
    assert df.schema["id"] == pl.Int64
    assert df.filter(season=2016).select(parts[0].columns).equals(parts[0])


def test_a_season_without_a_file_is_skipped_with_a_warning(urls):
    with pytest.warns(UserWarning, match=r"no data for season\(s\) \[2020\]"):
        df = load_mlb_savant_leaderboard("fielding_run_value", [2016, 2020], return_as_pandas=True)
    assert sorted(set(df["season"])) == [2016]
    with pytest.warns(UserWarning, match="no data"):
        assert load_mlb_savant_leaderboard("fielding_run_value", 2020).shape == (0, 0)


def test_bad_arguments_raise_before_any_request(urls):
    with pytest.raises(ValueError, match="unknown board 'nope'"):
        load_mlb_savant_leaderboard("nope", 2024)
    with pytest.raises(SeasonNotFoundError, match="starts in 2016"):
        load_mlb_savant_leaderboard("fielding_run_value", [2015, 2016])
    assert urls == []


def test_every_board_has_its_live_wrapper():
    wrappers = {n for n in mlb_statcast.__all__ if n.startswith("mlb_statcast_leaderboard_")}
    assert {f"mlb_statcast_leaderboard_{b}" for b in MLB_SAVANT_BOARDS} == wrappers - {
        "mlb_statcast_leaderboard_custom"
    }


@pytest.fixture
def lahman(monkeypatch):
    monkeypatch.setattr(mlb_loaders, "_read_release_parquet", lambda url: pl.read_parquet(FIX / "lahman_teams.parquet"))


def test_team_ids_agree_with_the_published_alias_map(lahman):
    ids = load_mlb_team_ids(2025)
    aliases = pl.read_csv(FIX / "mlb_team_aliases.csv")
    mlb = {r["team_id"]: r["source_id"] for r in aliases.filter(source="mlb").iter_rows(named=True)}
    names = {r["team_id"]: r["value"] for r in aliases.filter(source="fox").iter_rows(named=True)}
    assert ids.height == ids["espn_team_id"].n_unique() == ids["mlb_team_id"].n_unique() == 30
    for row in ids.iter_rows(named=True):
        assert row["mlb_team_id"] == mlb[row["espn_team_id"]], row
        # "Athletics" is the whole name in 2025; the Angels are "of Anaheim" in Lahman only.
        assert names[row["espn_team_id"]].split()[-1] in row["name"], row


def test_team_ids_follow_a_franchise_and_leave_folded_ones_null(lahman):
    ids = load_mlb_team_ids()
    athletics = ids.filter(pl.col("franch_id") == "OAK")
    assert athletics["team_id"].unique().sort().to_list() == ["ATH", "KC1", "OAK", "PHA"]
    assert athletics["mlb_team_id"].unique().to_list() == [133]
    federal = load_mlb_team_ids([1914, 1915], "fl")
    assert federal.height == 8 and federal["mlb_team_id"].null_count() == federal["espn_team_id"].null_count() == 8
    assert federal.schema["mlb_team_id"] == federal.schema["espn_team_id"] == pl.Int64
    assert load_mlb_team_ids(2025, "NAL").height == 0


def test_team_ids_keep_whole_numbers_in_pandas(lahman):
    ids = load_mlb_team_ids(league="NAL", return_as_pandas=True)
    assert str(ids["mlb_team_id"].dtype) == "Int64" and ids["mlb_team_id"].isna().all()


def test_spin_directions_match_savants_own_clock(urls):
    """Savant prints each direction on a clock rounded to 15 minutes, so degrees * 2 is within 8 of it."""
    board = load_mlb_savant_leaderboard("spin_direction", 2026)
    clock = {
        (r["player_id"], r["api_pitch_type"]): (
            r["hawkeye_measured_clock_minutes"],
            r["movement_inferred_clock_minutes"],
        )
        for r in board.iter_rows(named=True)
    }
    pairs = mlb_spin_direction_comparison(2026)
    assert pairs.height == 7 and set(pairs["pitch_hand"]) == {"L", "R"}
    for row in pairs.iter_rows(named=True):
        for end in "ab":
            printed = clock[row["player_id"], row[f"pitch_{end}"]]
            for kind, minutes in zip(("measured", "inferred"), printed):
                off = abs(row[f"{kind}_direction_{end}"] * 2 - minutes)
                assert min(off, 720 - off) <= 8, (row["player_name"], kind, end)
    degrom = pairs.row(by_predicate=pl.col("player_id") == 594798, named=True)
    assert (degrom["pitch_a"], degrom["pitch_b"]) == ("FF", "CH")
    assert degrom["measured_direction_b"] == pytest.approx(180 - 126.961587)
    assert degrom["n_pitches_b"] == 325


def test_spin_differences_take_the_short_way_round(urls):
    pairs = mlb_spin_direction_comparison(2026, "4-seam fastball", "cu")
    assert pairs.height > 0 and pairs["measured_diff"].abs().max() <= 180
    for kind in ("measured", "inferred"):
        turned = (pairs[f"{kind}_direction_a"] + pairs[f"{kind}_diff"]) % 360
        assert (turned - pairs[f"{kind}_direction_b"]).abs().max() == pytest.approx(0, abs=1e-9)
    assert pairs["measured_diff"].abs().is_sorted()


def test_the_batters_view_mirrors_the_pitchers(urls):
    pitcher = mlb_spin_direction_comparison(2026).sort("player_id")
    batter = mlb_spin_direction_comparison(2026, pitcher_view=False).sort("player_id")
    assert (pitcher["measured_direction_a"] + batter["measured_direction_a"]).to_list() == pytest.approx([360] * 7)
    assert batter["measured_diff"].to_list() == pytest.approx((-pitcher["measured_diff"]).to_list())


def test_min_pitches_applies_to_both_pitches(urls):
    everyone = mlb_spin_direction_comparison(2026)
    fewest = everyone.select(pl.min_horizontal("n_pitches_a", "n_pitches_b")).to_series()
    kept = mlb_spin_direction_comparison(2026, min_pitches=int(fewest.min()) + 1)
    assert 0 < kept.height < everyone.height
    assert set(kept["player_id"]) == set(everyone.filter(fewest > fewest.min())["player_id"])


def test_spin_comparison_takes_the_live_leaderboard():
    raw = (FIX.parent / "mlb_statcast" / "leaderboard_spin_direction.csv").read_text(encoding="utf-8")
    live = parse_mlb_statcast_leaderboard(raw)
    pairs = mlb_spin_direction_comparison(2026, board=live)
    archived_columns = mlb_spin_direction_comparison(2026, board=pl.DataFrame()).schema
    assert pairs.schema == archived_columns


def test_spin_comparison_uses_only_the_season_asked_for(urls):
    board = load_mlb_savant_leaderboard("spin_direction", 2026)
    one = mlb_spin_direction_comparison(2026, board=board)
    earlier = board.with_columns(pl.lit(2025, dtype=board.schema["season"]).alias("season"))
    two = pl.concat([earlier.head(earlier.height // 2), board])
    assert one.height == 7
    assert mlb_spin_direction_comparison(2026, board=two).equals(one)
    live = two.drop("season").with_columns(year=two["season"])
    assert mlb_spin_direction_comparison(2026, board=live).equals(one)
    assert mlb_spin_direction_comparison(2024, board=two).is_empty()


def test_spin_comparison_checks_the_season_of_a_supplied_board():
    with pytest.raises(SeasonNotFoundError, match="starts in 2020"):
        mlb_spin_direction_comparison(2019, board=pl.DataFrame())


def test_spin_comparison_rejects_bad_pitches_before_any_request(urls):
    with pytest.raises(ValueError, match="unknown pitch 'XX'"):
        mlb_spin_direction_comparison(2026, "XX")
    with pytest.raises(ValueError, match="both FF"):
        mlb_spin_direction_comparison(2026, "FF", "4-Seam Fastball")
    with pytest.raises(SeasonNotFoundError, match="starts in 2020"):
        mlb_spin_direction_comparison(2019)
    assert urls == []


@skip_if_no_live
@pytest.mark.parametrize("board", sorted(MLB_SAVANT_BOARDS))
def test_first_published_season_loads_live(board):
    first = MLB_SAVANT_BOARDS[board]
    df = load_mlb_savant_leaderboard(board, first)
    assert df.height > 0 and df["season"].unique().to_list() == [first]
