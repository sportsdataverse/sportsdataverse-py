"""NHL EDGE delivery checks using the December 25 capture and independent NHL club totals."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nhl import nhl_edge_season_rows
from tools.validation.nhl_edge_release import review

CAPTURE = Path(__file__).parents[1] / "fixtures" / "nhl_edge" / "season_pages_20232024.json.gz"


def _season(kind="skater"):
    source = json.loads(gzip.decompress(CAPTURE.read_bytes()))
    pages = {int(key): bundle for key, bundle in source["pages"][kind].items()}
    return source, nhl_edge_season_rows(pages, 2024, kind)


@pytest.mark.parametrize("kind", ["skater", "goalie", "team"])
def test_captured_season_is_checked_by_identity_not_file_order(kind, tmp_path):
    _, rows = _season(kind)
    path = tmp_path / "edge.parquet"
    rows.reverse().write_parquet(path)
    assert review(path, kind, 2024, 2)["scope"] == "asset_only"
    report = review(path, kind, 2024, 2, CAPTURE)
    assert report["scope"] == ("pages" if kind == "team" else "pages_and_clubs")
    assert report["rows"] == rows.height


def test_missing_duplicate_or_mixed_players_cannot_be_joined(tmp_path):
    _, rows = _season()
    path = tmp_path / "season.parquet"
    for invalid, issue in (
        (rows.head(1), "coverage: missing"),
        (pl.concat([rows, rows.head(1)]), "duplicate player_id"),
        (rows.with_columns(game_type=pl.lit(3, dtype=pl.Int64)), "wrong season or game type"),
        (rows.with_columns(pl.col("player_id").cast(pl.Float64)), "schema"),
        (rows.with_columns(top_speed=pl.lit(float("inf"))), "nonfinite top_speed"),
        (rows.with_columns(points=pl.col("points") + 1), "skater points"),
    ):
        invalid.write_parquet(path)
        with pytest.raises(ValueError, match=issue):
            review(path, "skater", 2024, 2, CAPTURE)


def test_404_is_not_a_recorded_zero(tmp_path):
    _, rows = _season()
    path = tmp_path / "season.parquet"
    rows.with_columns(pl.col("top_shot_speed").fill_null(0)).write_parquet(path)
    with pytest.raises(ValueError, match="8477320: top_shot_speed"):
        review(path, "skater", 2024, 2, CAPTURE)


def test_traded_players_require_every_club_exactly_once(tmp_path):
    source, rows = _season()
    path, sidecar = tmp_path / "season.parquet", tmp_path / "clubs.json"
    rows.write_parquet(path)
    flyers = source["club_stats"]["PHI"]["skaters"]
    flyers.append(flyers[0])
    sidecar.write_text(json.dumps(source), encoding="utf-8")
    with pytest.raises(ValueError, match="PHI: invalid or duplicate player 8473446"):
        review(path, "skater", 2024, 2, sidecar)
    flyers.clear()
    sidecar.write_text(json.dumps(source), encoding="utf-8")
    with pytest.raises(ValueError, match="8473446: games_played"):
        review(path, "skater", 2024, 2, sidecar)


def test_detail_evidence_must_belong_to_this_player_and_season(tmp_path):
    source, rows = _season("goalie")
    path, sidecar = tmp_path / "season.parquet", tmp_path / "source.json"
    rows.write_parquet(path)
    detail = source["pages"]["goalie"]["8480313"]["goalie-detail"]
    detail["player"]["id"] = 8476876
    sidecar.write_text(json.dumps(source), encoding="utf-8")
    with pytest.raises(ValueError, match="detail owner"):
        review(path, "goalie", 2024, 2, sidecar)
    detail["player"]["id"] = 8480313
    listed = detail["seasonsWithEdgeStats"]
    detail["seasonsWithEdgeStats"] = [s for s in listed if s["id"] != 20232024]
    sidecar.write_text(json.dumps(source), encoding="utf-8")
    with pytest.raises(ValueError, match="substituted"):
        review(path, "goalie", 2024, 2, sidecar)


@pytest.mark.parametrize(
    ("field", "value"),
    [("top_speed", -1.0), ("distance_km", -0.1), ("top_speed_percentile", 2.0), ("top_speed_percentile", -0.1)],
)
def test_asset_only_bounds(tmp_path, field, value):
    _, rows = _season()
    path = tmp_path / "season.parquet"
    rows.with_columns(pl.lit(value).alias(field)).write_parquet(path)
    with pytest.raises(ValueError, match=field):
        review(path, "skater", 2024, 2)


def test_goalie_differentials_can_be_negative(tmp_path):
    _, rows = _season("goalie")
    path = tmp_path / "goalie.parquet"
    rows.with_columns(goal_differential_per_60=pl.lit(-1.0)).write_parquet(path)
    assert review(path, "goalie", 2024, 2)["scope"] == "asset_only"
