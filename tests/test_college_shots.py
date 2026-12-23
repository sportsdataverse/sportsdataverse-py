"""The men's / women's college shot adapters of ``rolling_windows`` and ``metric_curves``, on real released rows.

The oracle is the box score of the same games. Provenance: the READMEs of ``tests/fixtures/rolling_windows`` and
``tests/fixtures/metric_curves``.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

import sportsdataverse
from sportsdataverse._common.espn_college_shots import college_shot_value
from sportsdataverse.analytics.metric_curves import (
    ATTEMPT_SCHEMA,
    BUCKET_EDGES,
    college_shot_attempts,
    metric_curves,
)
from sportsdataverse.analytics.rolling_windows import (
    COLLEGE_SHOT_COLUMNS,
    EVENT_SCHEMA,
    college_shot_events,
    rolling_windows,
)

FIX = Path(__file__).parent / "fixtures"
DOUBLED = 400585783  # 2014-15: ESPN logged the game twice (225 field-goal rows, 109 attempts in the box)
TIPS = 400586842  # 2014-15: a few equal rows that are real repeated tips
NON_D1 = 400585684  # 2014-15: team 2823 is not Division I


def _slice(name: str) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    league, season = name.split("_")
    read = lambda kind: pl.read_parquet(FIX / "rolling_windows" / f"{league}_{kind}_{season}_slice.parquet")  # noqa: E731
    return read("shots"), read("schedule"), read("team_box")


def _counts(events: pl.DataFrame) -> dict[tuple[int, int], tuple[int, float, int, float]]:
    out = events.group_by(pl.col("game_id", "team_id").cast(pl.Int64)).agg(
        *[
            f
            for unit in ("fga", "fg3a")
            for f in (
                (pl.col("window_unit") == unit).sum().alias(unit),
                pl.col("value").filter(pl.col("window_unit") == unit).sum().alias(f"{unit}_made"),
            )
        ]
    )
    return {(g, t): rest for g, t, *rest in out.rows()}


def _box(box: pl.DataFrame) -> dict[tuple[int, int], list[int]]:
    cols = [f"{k}_{s}" for k in ("field_goals", "three_point_field_goals") for s in ("attempted", "made")]
    return {(g, t): rest for g, t, *rest in box.select(pl.col("game_id", "team_id").cast(pl.Int64), *cols).rows()}


@pytest.mark.parametrize("name", ["mbb_2013", "wbb_2008"])
def test_events_match_the_box_where_espn_left_a_missed_three_at_zero_points(name):
    shots, schedule, box = _slice(name)
    missed = shots.filter(pl.col("type_text").str.contains("(?i)three") & (pl.col("score_value").fill_null(0) == 0))
    assert missed.height > 0
    events = college_shot_events(shots.select(COLLEGE_SHOT_COLUMNS), schedule)
    assert events.schema == pl.Schema(EVENT_SCHEMA)
    assert _counts(events) == _box(box)


def test_a_game_logged_twice_counts_once():
    shots, schedule, box = _slice("mbb_2015")
    raw = shots.filter((pl.col("game_id") == DOUBLED) & pl.col("type_text").str.contains("(?i)shot|dunk"))
    assert raw.height == 225
    got = {k: v for k, v in _counts(college_shot_events(shots, schedule)).items() if k[0] == DOUBLED}
    assert got == {k: v for k, v in _box(box).items() if k[0] == DOUBLED} and len(got) == 2


def test_repeated_tips_in_an_ordinary_game_are_kept():
    shots, schedule, _ = _slice("mbb_2015")
    counts = _counts(college_shot_events(shots, schedule))
    assert sum(v[0] for k, v in counts.items() if k[0] == TIPS) == 143  # every field-goal row of the game


def test_only_division_one_shooters_count():
    shots, schedule, box = _slice("mbb_2015")
    teams = {t for g, t in _counts(college_shot_events(shots, schedule)) if g == NON_D1}
    assert teams == {197} and {t for g, t in _box(box) if g == NON_D1} == {197, 2823}


def test_guards_and_empty_input():
    shots, schedule, _ = _slice("mbb_2013")
    assert college_shot_events(shots.head(0), schedule).schema == pl.Schema(EVENT_SCHEMA)
    with pytest.raises(ValueError):
        college_shot_events(shots, schedule.filter(pl.col("game_id") != shots["game_id"][0]))
    with pytest.raises(ValueError):
        college_shot_events(shots, pl.concat([schedule, schedule.head(1)]))
    with pytest.raises(TypeError):
        college_shot_events(shots.with_columns(pl.col("athlete_id_1").cast(pl.Float64)), schedule)


def test_events_feed_rolling_windows():
    events = college_shot_events(*_slice("mbb_2015")[:2])
    rw = rolling_windows(events, 2015, windows={"fga": (5,)})
    top = events.filter(pl.col("window_unit") == "fga")["entity_id"].value_counts(sort=True)["entity_id"][0]
    mine = events.filter((pl.col("entity_id") == top) & (pl.col("window_unit") == "fga")).sort("event_date", "seq")
    row = rw.filter((pl.col("entity_id") == top) & (pl.col("window_unit") == "fga")).row(0, named=True)
    assert row["n"] == 5 and row["cur"] == pytest.approx(mine["value"].tail(5).mean())


@pytest.fixture(scope="module")
def ncaa_shots() -> pl.DataFrame:
    return pl.read_parquet(FIX / "metric_curves" / "ncaa_wbb_shots_2026_slice.parquet")


def test_shot_chart_attempts_match_the_box(ncaa_shots):
    """ESPN box, field goals made-attempted: 270 22-48, 2711 19-51, 70 29-81, 302 31-66, 45 32-61."""
    att = college_shot_attempts(ncaa_shots, "wbb")
    assert att.schema == pl.Schema(ATTEMPT_SCHEMA)
    got = {t: (m, n) for t, m, n in att.group_by("team_id").agg(pl.col("success").sum(), pl.len()).rows()}
    assert got == {"270": (22, 48), "2711": (19, 51), "70": (29, 81), "302": (31, 66), "45": (32, 61)}
    assert att["id_source"].unique().to_list() == ["ncaa"] and att["x"].null_count() == 0


def test_a_shot_without_a_shooter_counts_for_the_team_only(ncaa_shots):
    att = college_shot_attempts(ncaa_shots, "wbb")
    assert att["player_id"].null_count() == 12
    curves = metric_curves(att, "wbb")
    n = dict(curves.group_by("entity_type").agg(pl.col("attempts").sum()).rows())
    top = BUCKET_EDGES["fg_pct_by_shot_distance"][-1]
    inside = att.filter(pl.col("x") < top)
    assert n["league"] == n["team"] == inside.height
    assert n["player"] == inside["player_id"].drop_nulls().len()
    assert curves["id_source"].unique().to_list() == ["ncaa"]


def test_shot_chart_guards(ncaa_shots):
    assert college_shot_attempts(ncaa_shots.head(0), "mbb").schema == pl.Schema(ATTEMPT_SCHEMA)
    with pytest.raises(ValueError, match="mbb"):
        college_shot_attempts(ncaa_shots, "nba")


def test_package_level_exports_and_reference_docs():
    assert sportsdataverse.college_shot_events is college_shot_events
    assert sportsdataverse.college_shot_attempts is college_shot_attempts
    reference = Path(__file__).parents[1] / "docs" / "docs" / "reference"
    pages = [reference / "python-helpers.md", *sorted((reference / "python-helpers").glob("*.md"))]
    doc = "\n".join(page.read_text(encoding="utf-8") for page in pages)
    for name in ("college_shot_events", "college_shot_attempts", "basketball_team_games", "basketball_percentiles"):
        assert f"{{#{name}}}" in doc, name


@pytest.mark.parametrize("name", ["mbb_2013", "mbb_2015", "wbb_2008"])
def test_the_shot_value_matches_the_box_on_makes_and_misses(name):
    """``college_shot_value`` against the team box; through 2013 a filter on ``score_value`` keeps the makes only."""
    shots, _, box = _slice(name)
    shots = shots.filter(pl.col("game_id").is_in([DOUBLED, TIPS]).not_()).with_columns(value=college_shot_value())
    made = pl.col("scoring_play") == True  # noqa: E712
    got = {
        (g, t): counts
        for g, t, *counts in shots.filter(pl.col("value").is_not_null())
        .group_by(pl.col("game_id", "team_id").cast(pl.Int64))
        .agg(a=pl.len(), m=made.sum(), a3=(pl.col("value") == 3).sum(), m3=((pl.col("value") == 3) & made).sum())
        .rows()
    }
    want = {k: v for k, v in _box(box).items() if k in got}
    assert len(got) >= 2 and got == want
    by_points = shots.filter(pl.col("score_value").is_in([2, 3]))
    if name == "mbb_2015":
        assert by_points.filter(pl.col("scoring_play") == False).height > 0  # noqa: E712
    else:
        assert by_points["scoring_play"].all()  # not one miss


def test_player_season_shot_splits_match_the_player_box_before_2014(monkeypatch):
    """The rim, mid-range and three attempts of a 2012-13 player add up to the box, misses included."""
    from sportsdataverse.mbb import mbb_player_value_constants as pvc

    shots, _, _ = _slice("mbb_2013")
    box = pl.read_parquet(FIX / "rolling_windows" / "mbb_player_box_2013_slice.parquet")
    monkeypatch.setattr(pvc, "_load_player_box", lambda seasons, league: box)
    monkeypatch.setattr(pvc, "_load_shots", lambda seasons, league: shots)
    got = pvc.aggregate_player_seasons([2013]).with_columns(fga=pl.sum_horizontal("fga_rim", "fga_mid", "fga_three"))
    off = got.filter(
        (pl.col("fga") != pl.col("field_goals_attempted"))
        | (pl.col("fga_three") != pl.col("three_point_field_goals_attempted"))
    )
    # ESPN's play-by-play credits player 62414's three attempts to a teammate with no minutes
    assert got.height == 19
    assert off["player_id"].to_list() == ["62414"]


def test_a_dunk_share_before_2014_counts_the_missed_rim_shots():
    from sportsdataverse.mbb.mbb_play_style import _shot_features

    shots, _, _ = _slice("mbb_2013")
    got = _shot_features(shots.with_columns(athlete_id_2=pl.lit(None, dtype=pl.Int32)))
    rim = shots.filter(pl.col("type_text").str.contains("(?i)dunk|lay ?up|tip"))
    assert rim.filter(pl.col("scoring_play") == False).height > 0  # noqa: E712
    want = {
        str(p): dunks / n
        for p, dunks, n in rim.group_by("athlete_id_1")
        .agg(pl.col("type_text").str.contains("(?i)dunk").sum(), pl.len())
        .rows()
    }
    assert {p: v for p, v in got.select("player_id", "dunk_share").rows() if p in want} == pytest.approx(want)
