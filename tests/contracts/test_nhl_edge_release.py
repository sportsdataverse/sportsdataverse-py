"""NHL EDGE delivery checks using the December 25 capture and independent NHL club totals."""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nhl import nhl_edge_season_rows
from sportsdataverse.nhl.nhl_edge_season import EdgeKind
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


def _sidecar(tmp_path: Path, source: dict) -> Path:
    path = tmp_path / "capture.json"
    path.write_text(json.dumps(source), encoding="utf-8")
    return path


def test_game_links_distinguish_regular_season_from_playoffs(tmp_path: Path) -> None:
    source, rows = _season("team")
    path = tmp_path / "team.parquet"
    # Both teams list the playoffs. Changing only the label used to let regular-season rows through.
    rows.with_columns(game_type=pl.lit(3, dtype=pl.Int64)).write_parquet(path)
    with pytest.raises(ValueError, match="wrong game type|wrong season or game type"):
        review(path, "team", 2024, 3, CAPTURE)
    rows.write_parquet(path)
    game = source["pages"]["team"]["22"]["team-skating-distance-detail"]["skatingDistanceLast10"][0]
    game["gameCenterLink"] = game["gameCenterLink"].replace("/202302", "/202202")
    with pytest.raises(ValueError, match="wrong season or game type"):
        review(path, "team", 2024, 2, _sidecar(tmp_path, source))

    playoffs = CAPTURE.with_name("team_playoff_pages_20242025.json.gz")
    devils = json.loads(gzip.decompress(playoffs.read_bytes()))["1"]
    nhl_edge_season_rows({1: devils}, 2025, "team", game_type=3).write_parquet(path)
    report = review(path, "team", 2025, 3, _sidecar(tmp_path, {"pages": {"team": {"1": devils}}}))
    assert report["scope"] == "pages"


def test_duplicate_season_or_float_game_type_is_not_evidence(tmp_path: Path) -> None:
    source, rows = _season()
    path = tmp_path / "skater.parquet"
    rows.write_parquet(path)
    seasons = source["pages"]["skater"]["8478402"]["skater-detail"]["seasonsWithEdgeStats"]
    current = next(s for s in seasons if s["id"] == 20232024)
    seasons.append(current)
    with pytest.raises(ValueError, match="ambiguous"):
        review(path, "skater", 2024, 2, _sidecar(tmp_path, source))
    seasons.pop()
    current["gameTypes"] = [2.0, 3]
    with pytest.raises(ValueError, match="ambiguous"):
        review(path, "skater", 2024, 2, _sidecar(tmp_path, source))


def test_no_first_match_or_numeric_coercion_in_capture(tmp_path: Path) -> None:
    source, rows = _season()
    path = tmp_path / "skater.parquet"
    rows.write_parquet(path)
    bundle = source["pages"]["skater"]["8478402"]
    distances = bundle["skater-skating-distance-detail"]["skatingDistanceDetails"]
    all_strengths = next(row for row in distances if row["strengthCode"] == "all")
    distances.append(all_strengths)
    with pytest.raises(ValueError, match="duplicate skatingDistanceDetails"):
        review(path, "skater", 2024, 2, _sidecar(tmp_path, source))
    distances.pop()
    distances.remove(all_strengths)
    with pytest.raises(ValueError, match="missing skatingDistanceDetails"):
        review(path, "skater", 2024, 2, _sidecar(tmp_path, source))
    distances.append(all_strengths)
    speed = bundle["skater-skating-speed-detail"]["skatingSpeedDetails"]["maxSkatingSpeed"]
    speed["metric"] = str(speed["metric"])
    with pytest.raises(ValueError, match="capture type for top_speed"):
        review(path, "skater", 2024, 2, _sidecar(tmp_path, source))


@pytest.mark.parametrize(
    ("kind", "entity", "page", "field"),
    [("skater", "8478402", "sogSummary", "shots"), ("goalie", "8480313", "shotLocationSummary", "saves")],
)
def test_shot_page_must_match_owned_detail_summary(
    tmp_path: Path, kind: EdgeKind, entity: str, page: str, field: str
) -> None:
    source, rows = _season(kind)
    path = tmp_path / "rows.parquet"
    rows.write_parquet(path)
    totals = source["pages"][kind][entity][f"{kind}-detail"][page]
    next(row for row in totals if row["locationCode"] == "all")[field] += 1
    with pytest.raises(ValueError, match="detail summary"):
        review(path, kind, 2024, 2, _sidecar(tmp_path, source))


def test_goalie_club_decisions_and_skater_stints_are_independent(tmp_path: Path) -> None:
    path = tmp_path / "rows.parquet"
    source, rows = _season("goalie")
    rows.write_parquet(path)
    source["club_stats"]["VGK"]["goalies"][0]["losses"] -= 1
    with pytest.raises(ValueError, match="losses is"):
        review(path, "goalie", 2024, 2, _sidecar(tmp_path, source))
    source, rows = _season()
    rows.write_parquet(path)
    source["club_stats"]["PHI"]["skaters"][0]["points"] += 1
    source["club_stats"]["BUF"]["skaters"][0]["points"] -= 1
    with pytest.raises(ValueError, match="skater stint"):
        review(path, "skater", 2024, 2, _sidecar(tmp_path, source))


@pytest.mark.parametrize(
    ("kind", "field", "bad", "issue"),
    [
        ("goalie", "save_pct_5v5", 1.1, "save_pct_5v5"),
        ("skater", "oz_time_pct_pp", -0.01, "oz_time_pct_pp"),
        ("goalie", "goals_against_avg", -0.1, "goals_against_avg"),
        ("goalie", "losses", 99, "goalie decisions"),
        ("skater", "sog", 0, "skater sog"),
        ("team", "top_speed_rank", 0, "top_speed_rank"),
        ("team", "points", 0, "team points"),
    ],
)
def test_invalid_metrics_without_capture(
    tmp_path: Path, kind: EdgeKind, field: str, bad: int | float, issue: str
) -> None:
    _, rows = _season(kind)
    path = tmp_path / "rows.parquet"
    rows.with_columns(pl.lit(bad, dtype=rows.schema[field]).alias(field)).write_parquet(path)
    with pytest.raises(ValueError, match=issue):
        review(path, kind, 2024, 2)


def test_game_links_missing_or_belong_to_another_team(tmp_path: Path) -> None:
    source, rows = _season("team")
    path = tmp_path / "rows.parquet"
    rows.write_parquet(path)
    teams = source["pages"]["team"]
    page = "team-skating-distance-detail"
    teams["22"][page] = teams["15"][page]
    with pytest.raises(ValueError, match="wrong club"):
        review(path, "team", 2024, 2, _sidecar(tmp_path, source))
    for data in teams["22"].values():
        if data:
            for key in ("topSkatingSpeeds", "hardestShots", "skatingDistanceLast10"):
                data.pop(key, None)
    with pytest.raises(ValueError, match="no game links"):
        review(path, "team", 2024, 2, _sidecar(tmp_path, source))


def test_explicitly_unavailable_team_shot_page_preserves_nulls(tmp_path: Path) -> None:
    source, _ = _season("team")
    pages = source["pages"]["team"]
    pages["22"]["team-shot-location-detail"] = None
    rows = nhl_edge_season_rows({int(k): v for k, v in pages.items()}, 2024, "team")
    path = tmp_path / "team.parquet"
    assert rows.filter(team_id=22).select("sog", "goals").row(0) == (None, None)
    rows.write_parquet(path)
    assert review(path, "team", 2024, 2, _sidecar(tmp_path, source))["scope"] == "pages"
    total = next(line for line in pages["22"]["team-detail"]["sogSummary"] if line["locationCode"] == "all")
    total["shots"] = None
    with pytest.raises(ValueError, match="detail summary"):
        review(path, "team", 2024, 2, _sidecar(tmp_path, source))


@pytest.mark.parametrize(
    ("kind", "entity", "field", "value", "problem"),
    [
        ("team", 22, "goals_mid", None, "incomplete shot location"),
        ("team", 22, "goals", 2769, "goals exceed shots"),
        ("skater", 8478402, "goals_high", 86, "goals exceed shots"),
        ("goalie", 8480313, "saves_mid", 310, "saves disagree"),
        ("goalie", 8480313, "saves_high", None, "saves disagree"),
        ("goalie", 8480313, "save_pct", 0.908321, "save_pct differs"),
        ("skater", 8478402, "shooting_pct_high", 0.2236, "shooting_pct differs"),
        ("team", 22, "shooting_pct", None, "shooting_pct differs"),
        ("skater", 8477320, "shooting_pct_high", 0.0, "shooting_pct without shots"),
    ],
)
def test_location_totals_and_opportunities(tmp_path, kind, entity, field, value, problem):
    _, rows = _season(kind)
    key = "team_id" if kind == "team" else "player_id"
    row = rows.filter(pl.col(key) == entity)
    assert row.height == 1
    path = tmp_path / "location.parquet"
    row.with_columns(pl.lit(value, dtype=rows.schema[field]).alias(field)).write_parquet(path)
    with pytest.raises(ValueError, match=problem):
        review(path, kind, 2024, 2)


def test_unclassified_areas_can_have_goals_only_with_enough_shots(tmp_path):
    _, rows = _season()
    row = rows.filter(player_id=8478402)
    path = tmp_path / "location.parquet"
    # 80 shots and 4 goals fall outside the three named areas. The long
    # group has no goals, so changing its shot count preserves its 0% rate.
    assert row.select("sog", "sog_high", "sog_mid", "sog_long").row(0) == (263, 85, 87, 11)
    row.write_parquet(path)
    assert review(path, "skater", 2024, 2)["scope"] == "asset_only"
    row.with_columns(sog_long=pl.col("sog_long") + 80).write_parquet(path)
    with pytest.raises(ValueError, match="unclassified"):
        review(path, "skater", 2024, 2)


def test_fractional_location_counts_cannot_be_truncated_during_replay(tmp_path):
    source, rows = _season()
    path = tmp_path / "location.parquet"
    rows.write_parquet(path)
    totals = source["pages"]["skater"]["8478402"]["skater-shot-location-detail"]["shotLocationTotals"]
    next(row for row in totals if row["locationCode"] == "long")["sog"] += 0.5
    with pytest.raises(ValueError, match="invalid capture type for sog_long"):
        review(path, "skater", 2024, 2, _sidecar(tmp_path, source))


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("avg_shot_speed", 220.0, "avg_shot_speed exceeds"),
        ("distance_km_max_period", 10.0, "distance_km_max_period exceeds"),
        ("distance_km_max_game", 500.0, "distance_km_max_game exceeds"),
        ("distance_km_pp", 80.0, "strength distances exceed"),
        ("oz_time_pct_es", None, "incomplete zone"),
        ("dz_time_pct_pk", 0.2, "zone time_pk does not sum"),
    ],
)
def test_movement_requires_consistent_related_readings(tmp_path, field, value, reason):
    _, rows = _season()
    path = tmp_path / "season.parquet"
    rows.with_columns(
        pl.when(pl.col("player_id") == 8478402).then(value).otherwise(pl.col(field)).alias(field)
    ).write_parquet(path)
    with pytest.raises(ValueError, match=reason):
        review(path, "skater", 2024, 2)


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("games_above_900", 2, "exceed appearances"),
        ("shots_against_5v5", 36, "shots exceed total"),
        ("save_pct_5v5", 0.92, "inconsistent with counts"),  # nonintegral number of saves
        ("save_pct_5v5", 0.5, "inconsistent with counts"),  # 14 goals exceed all-strength goals
        ("save_pct_5v5", None, "incomplete 5v5"),
        ("shots_against_5v5", 0, "without shots"),
    ],
)
def test_goalie_strength_and_appearance_limits(tmp_path, field, value, reason):
    _, rows = _season("goalie")
    path = tmp_path / "goalie.parquet"
    rows.with_columns(
        pl.when(pl.col("player_id") == 8476876).then(value).otherwise(pl.col(field)).alias(field)
    ).write_parquet(path)
    with pytest.raises(ValueError, match=reason):
        review(path, "goalie", 2024, 2)


def test_fractional_five_on_five_shots_cannot_match_by_cast(tmp_path):
    source, rows = _season("goalie")
    path = tmp_path / "goalie.parquet"
    rows.write_parquet(path)
    page = source["pages"]["goalie"]["8476876"]["goalie-5v5-detail"]
    page["savePctg5v5Details"]["shots"]["value"] += 0.25
    with pytest.raises(ValueError, match="capture type for shots_against_5v5"):
        review(path, "goalie", 2024, 2, _sidecar(tmp_path, source))


def test_partial_goalie_rows_retain_a_diagnostic_without_relaxing_review(tmp_path, monkeypatch, capsys):
    import sys
    from tools.validation.nhl_edge_release import main

    file = tmp_path / "goalies.parquet"
    _, rows = _season("goalie")
    rows.write_parquet(file)
    monkeypatch.setattr(sys, "argv", ["nhl", "goalie", "2024", str(file), "--diagnose"])
    assert main() == 0
    assert json.loads(capsys.readouterr().out)["scope"] == "diagnostic_only"
    first = rows.head(1).with_columns(pl.lit(None, dtype=pl.Int64).alias("shots_against"))
    dup = rows.slice(1, 1)
    pl.concat([first] + [dup] * 12).write_parquet(file)
    assert main() == 1
    result = json.loads(capsys.readouterr().out)
    assert result["rows_checked"] == result["rejected_rows"] == 13
    assert result["by_reason"]["duplicate identity"] == 12
    assert result["missing_on_rejected_rows"]["shots_against"] == 1
    assert len(result["sample"]) == 10 and result["sample"][0]["input_row"] == 0
    with pytest.raises(ValueError):
        review(file, "goalie", 2024, 2)


@pytest.mark.parametrize("kind", ["team", "skater"])
@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("speed_bursts_20", None, "top_speed has incomplete"),
        ("shots_90_to_100_mph", None, "top_shot_speed has incomplete"),
        ("top_speed", None, "top_speed has incomplete"),
        ("top_speed", 26.0, "speed_bursts_18 exceeds"),
        ("top_shot_speed", 110.0, "shots_70_to_80_mph exceeds"),
    ],
)
def test_speed_band_coverage_and_units(kind, field, value, message, tmp_path):
    _, rows = _season(kind)
    path = tmp_path / "edge.parquet"
    if field == "top_shot_speed":
        rows = rows.with_columns(pl.lit(None, dtype=rows.schema["avg_shot_speed"]).alias("avg_shot_speed"))
    rows.with_columns(pl.lit(value, dtype=rows.schema[field]).alias(field)).write_parquet(path)
    with pytest.raises(ValueError, match=message):
        review(path, kind, 2024, 2)


@pytest.mark.parametrize("kind", ["skater", "goalie", "team"])
def test_rejected_rows_report_independent_arithmetic_without_zero_fill(kind):
    from tools.validation.nhl_edge_release import _diagnose

    _, rows = _season(kind)
    row = rows.head(1)
    if kind == "skater":
        row = row.with_columns(points=pl.col("points") + 2, sog=pl.lit(None))
        expected = {"points": 2, "sog": None}
    elif kind == "goalie":
        row = row.with_columns(
            losses=pl.col("games_played") + 1, wins=0, ot_losses=0, shots_against=pl.col("shots_against") - 1
        )
        expected = {"decisions": -1, "shots_against": -1}
    else:
        row = row.with_columns(wins=pl.col("wins") + 1)
        expected = {"decisions": -1, "standings": -2}
    result = _diagnose(row, kind, 2024, 2)
    assert result["rejected_rows"] == 1
    assert result["sample"][0]["residuals"] == expected
    assert result["inconsistent_counts"] == {k: 1 for k, v in expected.items() if v is not None}
    assert result["unverifiable_counts"] == {k: 1 for k, v in expected.items() if v is None}
    assert not _diagnose(rows, kind, 2024, 2)["inconsistent_counts"]


def test_capture_diagnostics_retain_valid_keys_beside_conflicts(tmp_path, monkeypatch, capsys):
    import sys
    from tools.validation.nhl_edge_release import main

    _, rows = _season("skater")
    path = tmp_path / "skaters.parquet"
    monkeypatch.setattr(sys, "argv", ["nhl", "skater", "2024", str(path), "--diagnose", "--capture", str(CAPTURE)])
    rows.reverse().write_parquet(path)
    assert main() == 0
    assert json.loads(capsys.readouterr().out)["comparison"]["compared"] == rows.height
    changed = rows.head(1).with_columns(points=pl.col("points") + 1)
    duplicate = rows.slice(1, 1)
    pl.concat(
        [changed, duplicate, duplicate, rows.head(1).with_columns(player_id=pl.lit(99999999, dtype=pl.Int64))]
    ).write_parquet(path)
    assert main() == 1
    report = json.loads(capsys.readouterr().out)["comparison"]
    assert report["compared"] == report["different"] == report["duplicate_identities"] == 1
    assert report["by_field"] == {"points": 1} and report["extra_sample"] == [99999999]
    assert report["missing"] == rows.height - 2
    rows.head(1).write_parquet(path)
    assert main() == 1
    result = json.loads(capsys.readouterr().out)
    assert result["rejected_rows"] == 0 and result["comparison"]["missing"] > 0
