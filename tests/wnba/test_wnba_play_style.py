"""NM-0406: WNBA player play-style archetypes (box + play-by-play + lineup-role features), on real captures.

Fixtures (``tests/fixtures/bb_play_style``, README there; none synthetic): the committed training corpus
(2006-2026 qualifying regular-season player-seasons) and one team's real 2025 box, play-by-play shot rows
and schedule rows, playoffs included so the regular-season filter is exercised. The stability gates are
the values the bundled artifact reports on the 2023-2026 holdout, truncated to two decimals; never lower
one to make a change pass.
"""

from __future__ import annotations

from functools import cache
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse._common import play_style as ps
from sportsdataverse.errors import SeasonNotFoundError
from sportsdataverse.wnba import wnba_play_style as wps

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_play_style"
GATES = {"holdout_ari": 0.50, "holdout_persistence": 0.68}  # observed 0.5030 / 0.6898
#: Smallest / largest archetype share in a holdout season (observed 0.1071 / 0.2429).
SHARE_GATES = (0.10, 0.25)
TRAIN = list(range(2006, 2023))
HOLDOUT = [2023, 2024, 2025, 2026]
#: The fixture team's 2025 qualifiers (Las Vegas, ESPN team 17).
TEAM_QUALIFIERS = 9


@cache
def _corpus() -> pl.DataFrame:
    return pl.read_parquet(FIX / "wnba_play_style_player.parquet")


@cache
def _team_box() -> pl.DataFrame:
    return pl.read_parquet(FIX / "wnba_player_box_2025_team.parquet")


@cache
def _team_shots() -> pl.DataFrame:
    return pl.read_parquet(FIX / "wnba_shots_2025_team.parquet")


@cache
def _team_schedule() -> pl.DataFrame:
    return pl.read_parquet(FIX / "wnba_schedule_2025_team.parquet")


def _team_features(monkeypatch, box=None, schedule=None, shots=None) -> pl.DataFrame:
    monkeypatch.setattr(wps, "load_wnba_player_boxscore", lambda seasons: _team_box() if box is None else box)
    monkeypatch.setattr(wps, "load_wnba_pbp", lambda seasons: _team_shots() if shots is None else shots)
    monkeypatch.setattr(wps, "load_wnba_schedule", lambda seasons: _team_schedule() if schedule is None else schedule)
    return wps.wnba_play_style_features(2025)


def test_team_features_reproduce_the_corpus(monkeypatch):
    """One team's real 2025 rows give its one-team players the corpus's features. A player traded in or out
    has the other team's games in her corpus row, so she is the one whose minutes differ and is left out."""
    feats = _team_features(monkeypatch)
    corpus = _corpus().filter((pl.col("season") == 2025) & (pl.col("team_id") == "17"))
    joined = corpus.join(feats, on=["player_id", "season"], suffix="_built")
    whole = joined.filter((pl.col("min") - pl.col("min_built")).abs() < 1e-6)
    assert whole.height >= 8 and joined.height - whole.height <= 1  # observed 8 / 1
    for c in wps.WNBA_PLAY_STYLE_FEATURES:
        np.testing.assert_allclose(whole[c].to_numpy(), whole[f"{c}_built"].round(6).to_numpy(), atol=1e-6, err_msg=c)


def test_features_are_hand_counts(monkeypatch):
    """For every qualifier of the team: regular-season starts, minutes per game, the box's three-point share,
    the play-by-play's rim share of its own field-goal attempts and the assisted share of made field goals,
    counted by hand. The fixture's shot-like rows that are not shooting plays (jump balls, shot-clock
    turnovers) and its playoff rows must not count."""
    feats = _team_features(monkeypatch)
    assert feats.height == TEAM_QUALIFIERS
    box = _team_box().filter((pl.col("season_type") == 2) & (pl.col("minutes") > 0))
    shots = _team_shots().filter(
        (pl.col("season_type") == 2) & pl.col("shooting_play") & ~pl.col("type_text").str.contains("(?i)free throw")
    )
    assert _team_box().filter(pl.col("season_type") == 3).height > 0  # the playoffs are in the fixture ...
    assert _team_shots().filter(~pl.col("shooting_play")).height > 100  # ... and rows that are not shots
    for row in feats.iter_rows(named=True):
        me = box.filter(pl.col("athlete_id").cast(pl.Utf8) == row["player_id"])
        mine = shots.filter(pl.col("athlete_id_1").cast(pl.Utf8) == row["player_id"])
        made = mine.filter(pl.col("scoring_play"))
        rim = mine.filter(pl.col("type_text").str.to_lowercase().str.contains("layup|lay up|dunk|tip")).height
        fga, fg3a = me["field_goals_attempted"].sum(), me["three_point_field_goals_attempted"].sum()
        assert row["min"] == pytest.approx(me["minutes"].sum())  # ... left out of the minutes
        assert row["starter_share"] == pytest.approx(me["starter"].cast(pl.Float64).mean())
        assert row["mpg_share"] == pytest.approx(me["minutes"].sum() / me.height / 40)
        assert row["three_share"] == pytest.approx(fg3a / fga)
        assert row["rim_share"] == pytest.approx(rim / mine.height)
        assert row["mid_share"] == pytest.approx(max(fga - fg3a - fga * rim / mine.height, 0) / fga)
        assert row["assisted_share"] == pytest.approx(made["athlete_id_2"].is_not_null().sum() / made.height)


def test_exhibition_games_leave_the_record(monkeypatch):
    """A game the schedule types ``CC`` or ``ALLSTAR`` drops out, and so does a ``STD`` game of a team with
    a sliver of the season's games (the guard for an All-Star game the schedule leaves untyped)."""
    box = _team_box().filter(pl.col("season_type") == 2)
    star = box.group_by("athlete_id").agg(pl.col("minutes").sum()).sort("minutes", descending=True)["athlete_id"][0]
    base = _team_features(monkeypatch).filter(pl.col("player_id") == str(star))["min"].item()
    mine = box.filter(pl.col("athlete_id") == star).sort("game_id")
    cup, allstar = mine["game_id"][0], mine["game_id"][1]
    sched = _team_schedule().with_columns(
        pl.when(pl.col("game_id") == cup)
        .then(pl.lit("CC"))
        .when(pl.col("game_id") == allstar)
        .then(pl.lit("ALLSTAR"))
        .otherwise(pl.col("type_abbreviation"))
        .alias("type_abbreviation")
    )
    typed = _team_features(monkeypatch, schedule=sched).filter(pl.col("player_id") == str(star))["min"].item()
    assert typed == pytest.approx(base - mine["minutes"][0] - mine["minutes"][1])
    # the box and the play-by-play both lose the two games: the same as never having read them
    gone = ~pl.col("game_id").is_in([cup, allstar])
    stripped = _team_features(monkeypatch, box=_team_box().filter(gone), shots=_team_shots().filter(gone))
    assert_frame_equal(_team_features(monkeypatch, schedule=sched).sort("player_id"), stripped.sort("player_id"))
    # an exhibition between two teams with no other game (98 and 99): the count rule drops it untyped. The
    # fixture is one team's box, so a second franchise (its rows under team 97, other athlete ids and no
    # minutes, so nobody new qualifies) keeps the season's median a franchise's; one team alone would leave
    # the two exhibition teams the median.
    team = _team_box()
    other = team.with_columns(
        pl.lit(97, dtype=team.schema["team_id"]).alias("team_id"),
        (pl.col("athlete_id") + 10**7).alias("athlete_id"),
        pl.lit(0.0, dtype=team.schema["minutes"]).alias("minutes"),
    )
    one_game = pl.concat(
        mine.head(1).with_columns(
            pl.lit(1, dtype=mine.schema["game_id"]).alias("game_id"),
            pl.lit(t, dtype=mine.schema["team_id"]).alias("team_id"),
        )
        for t in (98, 99)
    )
    padded = _team_features(monkeypatch, box=pl.concat([team, other, one_game]))
    assert padded.filter(pl.col("player_id") == str(star))["min"].item() == pytest.approx(base)


def test_a_traded_player_is_one_row_under_her_main_team(monkeypatch):
    """Two teams' rows for one player sum into one player-season, credited to the team with her most minutes
    (not the first team seen: the minority team's rows come first). Every player is traded after her fifth
    game, so a pick that ignores minutes goes wrong for some of the nine."""
    box = _team_box().filter(pl.col("season_type") == 2).sort("athlete_id", "game_id")
    nth = pl.int_range(pl.len()).over("athlete_id")
    traded = pl.concat(
        [
            box.filter(nth < 5),
            box.filter(nth >= 5).with_columns(pl.lit(99, dtype=box.schema["team_id"]).alias("team_id")),
        ]
    )
    expected = (
        traded.group_by("athlete_id", "team_id")
        .agg(pl.col("minutes").sum())
        .sort("minutes", descending=True)
        .unique("athlete_id", keep="first")
        .select(
            pl.col("athlete_id").cast(pl.String).alias("player_id"), pl.col("team_id").cast(pl.String).alias("want")
        )
    )
    feats = _team_features(monkeypatch, box=traded).join(expected, on="player_id")
    assert feats.height == TEAM_QUALIFIERS and feats["player_id"].n_unique() == TEAM_QUALIFIERS
    assert (feats["team_id"] == feats["want"]).all() and (feats["team_id"] == "99").sum() >= 8
    totals = box.group_by(pl.col("athlete_id").cast(pl.String).alias("player_id")).agg(
        pl.col("minutes").sum().alias("all")
    )
    assert feats.join(totals, on="player_id").select((pl.col("min") - pl.col("all")).abs().max()).item() < 1e-9


def test_a_shooting_play_is_an_attempt_unless_it_names_a_free_throw():
    """Real 2012-2018 rows of ESPN's odd types: the placeholder and turnover types carry attempts in their
    text and count; a clear-path free throw, a ``DelayTech Foul`` or ``Not Available`` row whose text is a
    free throw, and the shot-typed rows that are not shooting plays (a foul, a bad pass) do not."""
    shots = wps._shot_features(pl.read_parquet(FIX / "wnba_shot_types_2012_2018.parquet"))
    counted = dict(zip(shots["player_id"].to_list(), shots["pbp_fga"].to_list(), strict=True))
    assert counted == {p: 1.0 for p in ("581", "372", "819", "651", "2069162", "3142055", "783")}


def test_a_qualifier_without_play_by_play_shots_raises(monkeypatch):
    """No rim share is invented for a qualifier the play-by-play has no shots for, and a season with a box
    and no play-by-play is named, not a bare KeyError."""
    box = _team_box().filter(pl.col("season_type") == 2)
    star = box.group_by("athlete_id").agg(pl.col("minutes").sum()).sort("minutes", descending=True)["athlete_id"][0]
    with pytest.raises(ValueError, match="no play-by-play shots"):
        _team_features(monkeypatch, shots=_team_shots().filter(pl.col("athlete_id_1") != star))
    with pytest.raises(SeasonNotFoundError, match="2025"):
        _team_features(monkeypatch, shots=pl.DataFrame())
    with pytest.raises(SeasonNotFoundError, match="schedule"):  # no schedule: the exhibitions can't be told apart
        _team_features(monkeypatch, schedule=_team_schedule().head(0))


def test_edge_rows_neither_abort_nor_double(monkeypatch):
    """A repeated season is one season; a qualifier with no box attempts gets zero shot shares (not an
    error); a shooting play with a null type still counts when its text is not a free throw."""
    base = _team_features(monkeypatch)
    monkeypatch.setattr(wps, "load_wnba_player_boxscore", lambda seasons: _team_box())
    assert_frame_equal(wps.wnba_play_style_features([2025, 2025]).sort("player_id"), base.sort("player_id"))
    box = _team_box().filter(pl.col("season_type") == 2)
    star = box.group_by("athlete_id").agg(pl.col("minutes").sum()).sort("minutes", descending=True)["athlete_id"][0]
    shooters = [
        "field_goals_attempted",
        "field_goals_made",
        "three_point_field_goals_attempted",
        "three_point_field_goals_made",
    ]
    no_shots = _team_box().with_columns(
        [
            pl.when(pl.col("athlete_id") == star).then(0).otherwise(pl.col(c)).cast(_team_box().schema[c]).alias(c)
            for c in shooters
            if c in _team_box().columns
        ]
    )
    shots = _team_shots().filter(pl.col("athlete_id_1") != star)
    row = _team_features(monkeypatch, box=no_shots, shots=shots).filter(pl.col("player_id") == str(star))
    assert row.height == 1 and row.select("rim_share", "mid_share", "three_share").row(0) == (0.0, 0.0, 0.0)
    null_type = _team_shots().with_columns(
        pl.when(pl.col("shooting_play") & pl.col("type_text").str.contains("(?i)jump"))
        .then(None)
        .otherwise(pl.col("type_text"))
        .alias("type_text")
    )
    nulled = _team_features(monkeypatch, shots=null_type)
    assert_frame_equal(
        nulled.select("player_id", "three_share", "rim_share").sort("player_id"),
        base.select("player_id", "three_share", "rim_share").sort("player_id"),
    )


def test_rim_estimate_never_overruns_the_box_two_point_attempts(monkeypatch):
    """When the play-by-play's rim share would exceed the box's two-point attempts, the rim estimate is capped
    there: mid-range is zero and the three share stays the box's own threes over its attempts."""
    box = _team_box()
    reg = box.filter(pl.col("season_type") == 2)
    star = reg.group_by("athlete_id").agg(pl.col("minutes").sum()).sort("minutes", descending=True)["athlete_id"][0]
    fga, three = "field_goals_attempted", "three_point_field_goals_attempted"
    # every attempt but one a three: the play-by-play's rim attempts overrun the one two-pointer left
    skewed = box.with_columns(
        pl.when((pl.col("athlete_id") == star) & (pl.col(fga) > 0))
        .then(pl.col(fga) - 1)
        .otherwise(pl.col(three))
        .cast(box.schema[three])
        .alias(three)
    )
    row = _team_features(monkeypatch, box=skewed).filter(pl.col("player_id") == str(star))
    totals = skewed.filter((pl.col("athlete_id") == star) & (pl.col("season_type") == 2)).select(
        pl.col(fga).sum(), pl.col(three).sum()
    )
    want = totals[three][0] / totals[fga][0]
    assert row.height == 1
    assert row["mid_share"][0] == 0.0
    assert row["three_share"][0] == pytest.approx(want)
    assert row["rim_share"][0] == pytest.approx(1 - want)


def test_the_qualifier_is_relative_to_its_own_season(monkeypatch):
    """A season with half the minutes everywhere qualifies the same players: the cut is a quarter of that
    season's most minutes, not of every season's."""

    def relabel(df: pl.DataFrame) -> pl.DataFrame:
        return df.with_columns(pl.lit(2024, dtype=df.schema["season"]).alias("season"))

    half = relabel(_team_box()).with_columns(pl.col("minutes") / 2)
    box, shots = pl.concat([half, _team_box()]), pl.concat([relabel(_team_shots()), _team_shots()])
    monkeypatch.setattr(wps, "load_wnba_player_boxscore", lambda seasons: box.filter(pl.col("season").is_in(seasons)))
    monkeypatch.setattr(wps, "load_wnba_pbp", lambda seasons: shots.filter(pl.col("season").is_in(seasons)))
    sched = pl.concat([relabel(_team_schedule()), _team_schedule()])
    monkeypatch.setattr(wps, "load_wnba_schedule", lambda seasons: sched.filter(pl.col("season").is_in(seasons)))
    feats = wps.wnba_play_style_features([2024, 2025])
    by = {s: set(feats.filter(pl.col("season") == s)["player_id"].to_list()) for s in (2024, 2025)}
    assert len(by[2025]) == TEAM_QUALIFIERS and by[2024] == by[2025]


def test_seasons_before_2006_raise():
    with pytest.raises(SeasonNotFoundError):
        wps.wnba_play_style_features([2005, 2006])


def test_artifact_is_the_fit_of_the_committed_corpus():
    art = wps._artifact()
    assert art["train_seasons"] == TRAIN and art["holdout_seasons"] == HOLDOUT
    assert art["feature_cols"] == list(wps.WNBA_PLAY_STYLE_FEATURES) and "dunk_share" not in art["feature_cols"]
    best = max(art["k_sweep"], key=lambda r: (r["score"], -r["k"]))
    assert art["k"] == best["k"]  # the training-only score's argmax, ties to the smaller k
    for row in art["k_sweep"]:  # every k of the sweep, so the argmax is not taken on trust
        sc = ps.selection_score(
            _corpus(), art["feature_cols"], k=row["k"], train_seasons=TRAIN, entity="player_id", seed=art["seed"]
        )
        assert sc["score"] == pytest.approx(row["score"], abs=1e-4), row["k"]
    refit = ps.fit_play_style(
        _corpus(),
        art["feature_cols"],
        k=art["k"],
        train_seasons=TRAIN,
        phrases=wps.WNBA_PLAY_STYLE_PHRASES,
        seed=art["seed"],
    )
    np.testing.assert_allclose(refit["centers"], art["centers"], atol=1e-9)
    assert refit["labels"] == art["labels"]


def test_stability_gates_on_the_holdout():
    art = wps._artifact()
    rep = ps.stability_report(_corpus(), art, entity="player_id", holdout_seasons=HOLDOUT, n_boot=1, n_ci=0)
    for metric, gate in GATES.items():
        assert rep[metric] == pytest.approx(art["stability"][metric], abs=1e-4)
        assert rep[metric] >= gate, metric
    assert rep["holdout_persistence"] > 2 * rep["holdout_chance_persistence"]
    assert rep["n_persistence_pairs"] >= 330  # observed 332
    assert rep["holdout_ari"] > rep["null_holdout_ari"] == pytest.approx(art["stability"]["null_holdout_ari"], abs=1e-4)
    assert SHARE_GATES[0] <= rep["min_share"] and rep["max_share"] <= SHARE_GATES[1]
    # an artifact check (both numbers are the fit's): the holdout ARI interval clears the no-structure null
    assert art["stability"]["holdout_ari_ci"][0] > art["stability"]["null_holdout_ari"]


def test_public_frame_carries_the_stats_id(monkeypatch):
    """Every qualifier keeps its archetype; ``wnba_player_id`` is the crosswalk's best match (the lower-
    confidence row comes first), null without one. The stand-in has the release's dtypes."""
    corpus = _corpus().filter(pl.col("season") == 2025)
    a, b = corpus["player_id"][0], corpus["player_id"][1]
    xw = pl.DataFrame(
        {
            "season": [2025, 2025, 2025],
            "espn_athlete_id": [int(a), int(a), 0],
            "wnba_player_id": [1, 1628932, 2],
            "match_confidence": [0.93, 1.0, 1.0],
        },
        schema={
            "season": pl.Int32,
            "espn_athlete_id": pl.Int32,
            "wnba_player_id": pl.Int64,
            "match_confidence": pl.Float64,
        },
    )
    monkeypatch.setattr(wps, "wnba_play_style_features", lambda seasons: corpus)
    monkeypatch.setattr(wps, "load_wnba_player_crosswalk", lambda seasons: xw)
    out = wps.wnba_play_styles(2025)
    assert out.columns == ["player_id", "wnba_player_id", "season", "team_id", "player", "min", *ps.ASSIGN_SCHEMA]
    assert out.height == corpus.height and out["archetype"].null_count() == 0
    assert out.filter(pl.col("player_id") == a)["wnba_player_id"].item() == 1628932
    assert out.filter(pl.col("player_id") == b)["wnba_player_id"].item() is None
    assert out["wnba_player_id"].drop_nulls().is_unique().all()
    monkeypatch.undo()
    monkeypatch.setattr(wps, "load_wnba_player_boxscore", lambda seasons: pl.DataFrame())
    feats = wps.wnba_play_style_features(2026)
    assert feats.height == 0 and feats.columns == [
        "player_id",
        "season",
        "team_id",
        "player",
        "min",
        *wps.WNBA_PLAY_STYLE_FEATURES,
    ]
    empty = wps.wnba_play_styles(2026)
    assert empty.height == 0 and empty.columns == out.columns and empty.schema == out.schema
