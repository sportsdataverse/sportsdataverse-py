"""Lineup points and minutes add up to the box score on the five games the published tables got wrong.

Fixtures (``tests/fixtures/nba_lineup_totals``, README there; none synthetic): the raw stats.nba.com
``playbyplayv3``, ``gamerotation``, ``boxscoretraditionalv3`` and (where the rotation is rejected)
``boxscoretraditionalv3_period`` payloads of five 2025-26 / 2026-27 games, copied gzipped from the
hoopR-nba-stats-raw store. Each game goes through the path hoopR-nba-stats-data's
``process/from_raw.py`` publishes it with (enhanced pbp, the rotation lineups else the quarter-box
ones, possessions), then through :func:`nba_impact_rows`.

* ``0022500232`` (MIN-DEN) and ``0022600101`` (GSW-MEM): the pbp files wrong running scores on
  single rows; points taken as the score delta put DEN 68 / 52 short and GSW 2 short.
* ``0022500595`` (DET), ``0022500314`` (CHI) and ``0022600138`` (MIL): the quarter-box lineups
  held one player in two slots for 386 / 42 / 146 s (a bench technical read as a period starter;
  accented names the ``SUB:`` strings write in ASCII), and the five-man units lost the stretch.

The box score is the oracle: :data:`BOX` is stats.nba.com's final, asserted equal to the payload's.
"""

from __future__ import annotations

import gzip
import json
import logging
import warnings
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse._common.game_impact import game_lineups_used, lineup_totals_check
from sportsdataverse.errors import LineupTotalsWarning
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_game_flow import nba_score_rows
from sportsdataverse.nba.nba_game_impact import nba_impact_rows, nba_lineup_totals_check
from sportsdataverse.nba.nba_lineups import (
    _boxscore_name_map,
    _fold_name,
    _resolve_sub_in,
    _shows_on_court,
    boxscore_home_away,
    parse_rotation_resultsets,
    players_on_court_from_pbp,
    players_on_court_from_quarter_boxscores,
    players_on_court_from_rotation,
)
from sportsdataverse.nba.nba_possessions import attach_possession_lineups, build_possessions
from tests.lineup_warnings import IMPACT_SHORT_GAMES, LINEUP_SEASONS_SHORT_GAMES

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "nba_lineup_totals"
IMPACT = Path(__file__).resolve().parents[1] / "fixtures" / "bb_game_impact"
#: game_id -> (season, lineup source the publisher used, (home, home pts), (away, away pts)).
BOX = {
    "0022500232": (2026, "rotation", ("MIN", 112), ("DEN", 123)),
    "0022600101": (2027, "rotation", ("GSW", 108), ("MEM", 111)),
    "0022500595": (2026, "quarter_box", ("DET", 121), ("IND", 78)),
    "0022500314": (2026, "quarter_box", ("ORL", 125), ("CHI", 120)),
    "0022600138": (2027, "quarter_box", ("MIL", 100), ("HOU", 132)),
}
#: Regulation only: none of the five went to overtime.
GAME_SECONDS = 2880.0
_SIDES = {side: [f"{side}_player_{i}" for i in range(1, 6)] for side in ("home", "away")}


def _raw(game_id: str, endpoint: str) -> dict:
    return json.loads(gzip.decompress((FIX / game_id / f"{endpoint}.json.gz").read_bytes()))


def _build(game_id: str) -> dict:
    """The game's pbp, lineups, possessions and schedule row, built as the publisher builds them."""
    season, _, _, _ = BOX[game_id]
    enh = enhanced_pbp_from_payload(_raw(game_id, "playbyplayv3"))
    box = _raw(game_id, "boxscoretraditionalv3")
    home, away = boxscore_home_away(box)
    rotation = parse_rotation_resultsets(_raw(game_id, "gamerotation"))
    lineups = players_on_court_from_rotation(enh, rotation, home_team_id=home, away_team_id=away, league_id="00")
    source = "rotation"
    if lineups.is_empty():  # the rotation's stints are off five players' game time: rejected
        periods = {int(k): v for k, v in _raw(game_id, "boxscoretraditionalv3_period").items()}
        lineups = players_on_court_from_quarter_boxscores(enh, periods, box, home_team_id=home, away_team_id=away)
        source = "quarter_box"
    poss = attach_possession_lineups(build_possessions(enh), lineups, enh, home_team_id=home)
    teams = box["boxScoreTraditional"]
    schedule = pl.DataFrame(
        {
            "game_id": [game_id],
            "season": [season],
            "season_type": ["regular-season"],
            "home_team_id": [home],
            "away_team_id": [away],
            "home_pts": [teams["homeTeam"]["statistics"]["points"]],
            "away_pts": [teams["awayTeam"]["statistics"]["points"]],
        }
    )
    return {
        "pbp": enh.with_columns(pl.lit(season).alias("season")),
        "lineups": lineups,
        "possessions": poss.with_columns(pl.lit(season).alias("season")),
        "schedule": schedule,
        "source": source,
        "box": box,
        "tricodes": (teams["homeTeam"]["teamTricode"], teams["awayTeam"]["teamTricode"]),
    }


def _rows(game: dict) -> pl.DataFrame:
    return nba_impact_rows(game["pbp"], game["lineups"], game["possessions"], game["schedule"])


@pytest.mark.parametrize("game_id", list(BOX))
def test_the_fixture_is_the_published_path(game_id: str) -> None:
    game = _build(game_id)
    _, source, (home_code, home_pts), (away_code, away_pts) = BOX[game_id]
    assert game["source"] == source
    assert game["tricodes"] == (home_code, away_code)
    assert game["schedule"].select("home_pts", "away_pts").row(0) == (home_pts, away_pts)


@pytest.mark.parametrize("game_id", list(BOX))
def test_every_action_has_five_distinct_players_a_side(game_id: str) -> None:
    lineups = _build(game_id)["lineups"]
    assert lineups.height > 400
    for side, slots in _SIDES.items():
        known = pl.concat_list(slots).list.drop_nulls()
        assert lineups.filter(known.list.n_unique() != 5).height == 0, side
        assert lineups.filter(known.list.len() != 5).height == 0, side


@pytest.mark.parametrize("game_id", list(BOX))
def test_lineup_points_and_minutes_match_the_box_score(game_id: str) -> None:
    game = _build(game_id)
    rows = _rows(game)  # a LineupTotalsWarning here is an error (pytest.ini)
    assert nba_lineup_totals_check(rows, game["schedule"]).height == 0
    units = (
        game_lineups_used(rows, player_dtype=pl.Int64())
        .group_by("team_id")
        .agg(pl.col("pts", "opp_pts", "poss", "opp_poss", "seconds").sum())
    )
    sched = game["schedule"].row(0, named=True)
    box = {sched["home_team_id"]: sched["home_pts"], sched["away_team_id"]: sched["away_pts"]}
    poss = game["possessions"].group_by(pl.col("offense_team_id").cast(pl.Int64).alias("team_id")).len("team_poss")
    units = units.join(poss, on="team_id", how="left", validate="1:1")
    assert units.height == 2
    for team in units.iter_rows(named=True):
        (opp,) = set(box) - {team["team_id"]}
        assert team["pts"] == box[team["team_id"]], team
        assert team["opp_pts"] == box[opp], team
        assert team["seconds"] == pytest.approx(GAME_SECONDS), team
        assert team["poss"] == team["team_poss"], team


@pytest.mark.parametrize(
    ("game_id", "action", "score"), [("0022500232", 511, ("55", "60")), ("0022600101", 191, ("108", "111"))]
)
def test_points_ignore_the_misfiled_running_score(game_id: str, action: int, score: tuple[str, str]) -> None:
    game = _build(game_id)
    # The trap is in the source: a row carries a score far from the game's at that moment.
    row = game["pbp"].filter(pl.col("action_number") == action).select("score_home", "score_away").row(0)
    assert tuple(sorted(row)) == tuple(sorted(score))
    rows = _rows(game).filter(pl.col("seconds").is_not_null())
    for side in ("home", "away"):
        assert rows[f"{side}_pts"].min() >= 0
        assert rows[f"{side}_pts"].max() <= 3
    flow = nba_score_rows(game["pbp"], game["schedule"])
    for side in ("home", "away"):
        assert (flow[f"{side}_score"].diff().drop_nulls() >= 0).all(), side
    final = flow.sort("order").select("home_score", "away_score").row(-1)
    assert final == game["schedule"].select("home_pts", "away_pts").row(0)


def test_bench_technical_is_not_an_appearance() -> None:
    # 0022500595: Stewart's technical at the 3rd quarter's opening tick, from the bench.
    pbp = _build("0022500595")["pbp"]
    technical = pbp.filter(pl.col("action_number") == 427).to_dicts()[0]
    assert technical["description"].startswith("Stewart T.FOUL")
    assert not _shows_on_court(technical)
    shot = pbp.filter(pl.col("action_number") == 429).to_dicts()[0]
    assert _shows_on_court(shot)


@pytest.mark.parametrize(("game_id", "action", "player"), [("0022500314", 635, 202696), ("0022600138", 622, 1642881)])
def test_accented_names_resolve_from_ascii_substitutions(game_id: str, action: int, player: int) -> None:
    game = _build(game_id)
    sub = game["pbp"].filter(pl.col("action_number") == action).to_dicts()[0]
    names = _boxscore_name_map(game["box"])[int(sub["team_id"])]
    resolved = _resolve_sub_in(sub["description"], names, [])
    assert resolved == player, sub["description"]  # Vučević, Bogoljub Marković


def test_the_check_names_games_that_do_not_add_up() -> None:
    # The committed BB-D6 corpus keeps two published games whose lineups list fewer than five
    # distinct players (tests/fixtures/bb_game_impact/README.md, "Known gaps").
    read = {
        name: pl.read_parquet(IMPACT / f"nba_{name}_2025.parquet")
        for name in ("pbp", "game_lineups", "possessions", "schedule")
    }
    with pytest.warns(LineupTotalsWarning, match=", ".join(IMPACT_SHORT_GAMES) + "$"):
        rows = nba_impact_rows(read["pbp"], read["game_lineups"], read["possessions"], read["schedule"])
    off = nba_lineup_totals_check(rows, read["schedule"])
    assert sorted(off["game_id"]) == list(IMPACT_SHORT_GAMES)
    assert (off["unit_seconds"] < off["team_seconds"]).all()


def test_an_integer_game_id_in_the_finals_is_refused() -> None:
    # 22500232 has lost its leading zeros and would match no game, so the box check would pass silently.
    game = _build("0022500232")
    rows = _rows(game)
    finals = pl.DataFrame({"game_id": [22500232], "team_id": [game["schedule"]["home_team_id"][0]], "pts": [112]})
    with pytest.raises(TypeError, match="finals.game_id must be String"):
        lineup_totals_check(rows, finals)


def test_a_period_with_no_closing_row_still_fills_its_clock() -> None:
    # Drop Q4's 0:00 period-end row (action 721): its last action is then a turnover at 0:10.1.
    game = _build("0022500232")
    pbp = game["pbp"].filter(pl.col("action_number") != 721)
    assert pbp.filter(pl.col("period") == 4)["seconds_remaining"].min() == pytest.approx(10.1)
    rows = nba_impact_rows(pbp, game["lineups"], game["possessions"], game["schedule"])
    seconds = game_lineups_used(rows, player_dtype=pl.Int64()).group_by("team_id").agg(pl.col("seconds").sum())
    assert seconds.height == 2
    assert seconds["seconds"].to_list() == pytest.approx([GAME_SECONDS, GAME_SECONDS])


@pytest.mark.parametrize(
    ("corpus", "lg", "season", "league_id", "regulation", "period_len"),
    [
        ("bb_game_impact", "nba", 2025, "00", 4, 720.0),  # two overtime games
        ("bb_lineup_seasons", "wnba", 2005, "10", 2, 1200.0),  # two 20-minute halves, one overtime game
    ],
)
def test_game_seconds_are_the_game_length_with_or_without_closing_rows(
    corpus: str, lg: str, season: int, league_id: str, regulation: int, period_len: float
) -> None:
    fx = Path(__file__).resolve().parents[1] / "fixtures" / corpus
    read = {n: pl.read_parquet(fx / f"{lg}_{n}_{season}.parquet") for n in ("pbp", "game_lineups", "possessions")}
    read["schedule"] = pl.read_parquet(fx / f"{lg}_schedule_{season}.parquet")
    periods = read["pbp"].group_by("game_id").agg(pl.col("period").max().alias("periods"))
    length = {g: regulation * period_len + max(p - regulation, 0) * 300.0 for g, p in periods.iter_rows()}
    assert max(periods["periods"]) > regulation  # an overtime game is in the corpus
    closing = (pl.col("event_type") == "period") & (pl.col("seconds_remaining").cast(pl.Float64) == 0)
    assert read["pbp"].filter(closing).height >= len(length) * regulation
    for pbp in (read["pbp"], read["pbp"].filter(closing == False)):  # noqa: E712
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", LineupTotalsWarning)  # the corpus's short games: asserted elsewhere
            rows = nba_impact_rows(
                pbp, read["game_lineups"], read["possessions"], read["schedule"], league_id=league_id
            )
        totals = dict(rows.group_by("game_id").agg(pl.col("seconds").sum()).iter_rows())
        assert totals == pytest.approx(length)


def test_finals_without_a_game_id_raise_the_documented_error() -> None:
    game = _build("0022500232")
    finals = pl.DataFrame({"team_id": [game["schedule"]["home_team_id"][0]], "pts": [112]})
    rows = _rows(game)
    with pytest.raises(pl.exceptions.ColumnNotFoundError, match="finals lacks game_id"):
        lineup_totals_check(rows, finals)
    with pytest.raises(pl.exceptions.ColumnNotFoundError, match="finals lacks game_id, team_id, pts"):
        lineup_totals_check(rows, pl.DataFrame())  # an empty frame is checked too


@pytest.mark.parametrize("game_id", ["0022500314", "0022600138"])
def test_a_folded_name_miss_is_recovered(game_id: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """The CHI / MIL miss (an ASCII ``SUB:`` name for an accented player) no longer depends on the folding.

    Without it the player who went off kept the slot, and once back he left 7 and 20 short rows. The incoming
    player's own later substitution and plays now name him, so the lineups are the same either way.
    """
    folded = _build(game_id)["lineups"]
    monkeypatch.setattr("sportsdataverse.nba.nba_lineups._fold_name", lambda name: str(name).lower())
    assert_frame_equal(_build(game_id)["lineups"], folded)


def test_the_pbp_producer_seats_no_bench_technical() -> None:
    # The same game through players_on_court_from_pbp (the producer without quarter boxes).
    game = _build("0022500595")
    home, away = boxscore_home_away(game["box"])
    lineups = players_on_court_from_pbp(game["pbp"].drop("season"), game["box"], home_team_id=home, away_team_id=away)
    assert lineups.height == game["lineups"].height
    for side, slots in _SIDES.items():
        known = pl.concat_list(slots).list.drop_nulls()
        assert lineups.filter(known.list.n_unique() != 5).height == 0, side


def test_fold_name_strips_accents() -> None:
    assert [_fold_name(n) for n in ("Vučević", "Marković", "Jokić", "Dončić", "Šarić")] == [
        "vucevic",
        "markovic",
        "jokic",
        "doncic",
        "saric",
    ]


@pytest.mark.parametrize("lg", list(LINEUP_SEASONS_SHORT_GAMES))
def test_the_check_names_exactly_the_short_games_of_the_lineup_seasons_corpus(lg: str) -> None:
    fx = Path(__file__).resolve().parents[1] / "fixtures" / "bb_lineup_seasons"
    read = {
        n: pl.read_parquet(fx / f"{lg}_{n}_2025.parquet") for n in ("pbp", "game_lineups", "possessions", "schedule")
    }
    with pytest.warns(LineupTotalsWarning):
        rows = nba_impact_rows(
            read["pbp"],
            read["game_lineups"],
            read["possessions"],
            read["schedule"],
            league_id="00" if lg == "nba" else "10",
        )
    off = nba_lineup_totals_check(rows, read["schedule"])
    assert sorted(off["game_id"]) == list(LINEUP_SEASONS_SHORT_GAMES[lg])
    assert (off["unit_seconds"] < off["team_seconds"]).all()


def test_a_bench_player_seated_twice_leaves_a_flagged_short_stretch(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # Undo the technical-foul rule, as before the fix: Stewart starts the 3rd from the bench, so
    # "SUB: Stewart FOR ..." brings in a player already on the floor. His slot goes vacant instead.
    monkeypatch.setattr("sportsdataverse.nba.nba_lineups._shows_on_court", lambda row: True)
    with caplog.at_level(logging.WARNING, logger="sportsdataverse.nba.nba_lineups"):
        game = _build("0022500595")
    lineups = game["lineups"]
    for s, slots in _SIDES.items():
        known = pl.concat_list(slots).list.drop_nulls()
        assert lineups.filter(known.list.n_unique() != known.list.len()).height == 0, s
        assert lineups.filter(known.list.len() < 5).height == (9 if s == "home" else 0), s
    assert any(
        "fewer than five known players on 9 actions of game 0022500595" in r.getMessage() for r in caplog.records
    )
    with pytest.warns(LineupTotalsWarning, match="0022500595"):
        _rows(game)


def test_rotation_missing_trailing_cell_preserves_the_supplied_fields():
    raw = _raw("0022500232", "gamerotation")
    team = raw["resultSets"][0]
    original = parse_rotation_resultsets(raw)[team["name"]][0]
    team["rowSet"][0].pop()
    partial = parse_rotation_resultsets(raw)[team["name"]][0]
    assert partial == {key: original[key] for key in team["headers"][:-1]}


def test_prediction_requires_one_coefficient_per_design_column():
    from dataclasses import replace

    import numpy as np

    from sportsdataverse.nba.nba_model_validation import RidgeRapmModel, predict_points
    from sportsdataverse.nba.nba_rapm import build_rapm_design

    design, target, _ = build_rapm_design(_build("0022500232")["possessions"])
    fit = RidgeRapmModel().fit(design, target)
    expected = np.asarray(design @ fit.coef) + fit.intercept
    assert expected.shape == target.shape and len(target) > 0
    np.testing.assert_array_equal(predict_points(design, fit), expected)
    for bad in (fit.coef[:-1], fit.coef[:, None]):
        with pytest.raises(ValueError, match="one coefficient"):
            predict_points(design, replace(fit, coef=bad))
