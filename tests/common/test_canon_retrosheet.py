"""The Retrosheet map of the shared play-by-play record, on five real games."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.canon_adapt_retrosheet import retrosheet_map, retrosheet_record
from sportsdataverse._common.canon_vocab import canonical_vocab

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_retrosheet" / "parsed"
SERIES, SEVEN = "retrosheet:BOS197510210", "retrosheet:CHN202105042"
BASES = (1, 2, 3)


@pytest.fixture(scope="module")
def plays() -> pl.DataFrame:
    return pl.read_parquet(FIX / "plays.parquet").with_columns(
        event_key=pl.concat_str(pl.lit("retrosheet:"), "gid", pl.lit(":"), "pn")
    )


@pytest.fixture(scope="module")
def games() -> pl.DataFrame:
    return pl.read_parquet(FIX / "games.parquet")


@pytest.fixture(scope="module")
def record(plays, games) -> dict[str, pl.DataFrame]:
    return retrosheet_record(plays.drop("event_key"), games)


def _totals(plays: pl.DataFrame, moves: pl.DataFrame, moved: pl.Expr, source: pl.Expr) -> pl.DataFrame:
    """The plays where the movements don't add up to what the source says."""
    ours = moves.group_by("event_key").agg(ours=moved)
    both = plays.select("event_key", "event", theirs=source.cast(pl.Int64)).join(ours, on="event_key", how="left")
    return both.filter(pl.col("ours").fill_null(0) != pl.col("theirs"))


def test_every_source_column_has_a_place_or_a_reason(plays, games):
    mapped = retrosheet_map()
    assert set(mapped["plays"]) == set(plays.columns) - {"event_key"}
    assert set(mapped["games"]) == set(games.columns)
    assert all(mapped[table][column] for table in ("plays", "games") for column in mapped[table])


def test_only_the_games_with_plays_come_back(record, plays):
    assert record["games"].height == plays["gid"].n_unique() == 5
    for name in ("events", "game_officials", "baseball_plays", "baseball_lineup_stints"):
        assert set(record[name]["game_key"]) == set(record["games"]["game_key"]), name


def test_every_play_is_one_event_of_a_known_type(record, plays):
    events = record["events"]
    assert events["event_key"].n_unique() == events.height == plays.height
    assert "unknown" not in set(events["event_type"]) | set(events["event_family"])
    assert "unknown" not in set(record["games"]["season_type"])
    assert events.group_by("game_key").agg(pl.col("event_seq").max() == pl.len())["event_seq"].all()


@pytest.mark.parametrize(
    ("moved", "source"),
    [
        (pl.col("is_out").sum(), pl.col("outs_post") - pl.col("outs_pre")),
        (pl.col("is_scoring").sum(), pl.col("runs")),
        (pl.col("earned").sum(), pl.col("er") + pl.col("tur")),
        (pl.col("rbi").sum(), pl.col("rbi")),
    ],
    ids=["outs", "runs", "earned", "rbi"],
)
def test_runner_movements_add_up_to_the_play(record, plays, moved, source):
    assert _totals(plays, record["baseball_runner_movements"], moved, source).rows() == []


def test_moving_the_runners_gives_the_bases_after_each_play(record):
    rows = record["baseball_plays"].join(record["events"].select("event_key", "game_key"), on="event_key")
    last = set(record["events"].group_by("game_key").agg(pl.col("event_key").last())["event_key"])
    moves: dict[str, list[dict]] = {}
    for move in record["baseball_runner_movements"].iter_rows(named=True):
        moves.setdefault(move["event_key"], []).append(move)
    checked = 0
    for row in rows.iter_rows(named=True):
        if row["outs_after"] == 3 or row["event_key"] in last:
            continue  # the source empties the bases at the end of a half
        bases = {b: row[f"b{b}_before"] for b in BASES if row[f"b{b}_before"]}
        gone = moves.get(row["event_key"], [])
        for move in gone:
            bases.pop(move["start_base"], None)
        bases |= {move["end_base"]: move["runner_key"] for move in gone if move["end_base"] in BASES}
        assert bases == {b: row[f"b{b}_after"] for b in BASES if row[f"b{b}_after"]}, row["event_key"]
        checked += 1
    assert checked > 300


def test_the_score_runs_to_the_final(record):
    last = record["events"].group_by("game_key").agg(pl.col("home_score_after", "away_score_after").last())
    both = last.join(record["games"].select("game_key", "home_final", "away_final"), on="game_key")
    assert both["home_score_after"].to_list() == both["home_final"].to_list()
    assert both["away_score_after"].to_list() == both["away_final"].to_list()


def test_every_out_has_one_putout(record):
    people = record["event_participants"]
    putouts = people.filter(pl.col("role") == "putout").group_by("game_key").agg(pl.col("count").sum())
    outs = record["baseball_plays"].group_by("game_key").agg((pl.col("outs_after") - pl.col("outs_before")).sum())
    assert dict(putouts.iter_rows()) == dict(outs.iter_rows())
    assert people["player_key"].null_count() == 0


def test_pitches_add_up_to_the_count_of_each_plate_appearance(record, plays):
    pitches = record["baseball_pitches"]
    assert "unknown" not in set(pitches["result"])
    ours = pitches.filter("is_pitch").group_by("event_key").len()
    both = plays.filter(pl.col("nump") > 0).join(ours, on="event_key", how="left")
    assert both.height and both.filter(pl.col("len") != pl.col("nump")).height == 0


def test_fisks_home_run(record):
    event = record["events"].filter(pl.col("game_key") == SERIES).tail(1).row(0, named=True)
    assert (event["event_type"], event["points"], event["half"]) == ("home_run", 1, "bottom")
    move = record["baseball_runner_movements"].filter(pl.col("event_key") == event["event_key"]).row(0, named=True)
    assert (move["runner_key"], move["start_base"], move["end_base"]) == ("retrosheet:fiskc001", 0, 4)
    assert move["earned"] and move["rbi"] and not move["is_out"]


def test_a_steal_of_home_and_the_automatic_runner(record):
    moves = record["baseball_runner_movements"]
    steal = moves.filter(pl.col("movement_reason").str.contains("home") & pl.col("is_scoring"))
    assert steal.height == 1 and steal["start_base"].to_list() == [3]
    assert dict(record["games"].select("game_key", "extra_inning_rule").iter_rows())[SEVEN] == "runner_on_2b"
    of_game = (
        record["events"]
        .filter(pl.col("possession_key").str.contains(f"{SEVEN}:8:"))
        .group_by("possession_key", maintain_order=True)
    )
    first = of_game.agg(pl.col("event_key").first())["event_key"].to_list()
    bases = record["baseball_plays"].filter(pl.col("event_key").is_in(first))
    assert len(first) == 2 and bases["b2_before"].null_count() == 0


def test_half_innings_give_the_line_score(record):
    """The sixth game of the 1975 World Series, as every newspaper printed it."""
    halves = record["possessions"].filter(pl.col("game_key") == SERIES)
    line = {team[0]: rows["points"].to_list() for team, rows in halves.group_by("team_key", maintain_order=True)}
    assert line == {
        "retrosheet:CIN": [0, 0, 0, 0, 3, 0, 2, 1, 0, 0, 0, 0],
        "retrosheet:BOS": [3, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 1],
    }
    assert halves["possession_seq"].to_list() == list(range(1, 25))
    assert halves["start_period"].to_list() == halves["end_period"].to_list() == [n // 2 + 1 for n in range(24)]
    assert halves["end_type"].to_list() == ["three_outs"] * 23 + ["end_of_game"]
    assert (halves["team_key"] != halves["opp_team_key"]).all()


def test_half_innings_hold_every_event_once(record):
    events, halves = record["events"], record["possessions"]
    assert halves["possession_key"].is_unique().all() and halves["n_events"].sum() == events.height
    assert set(halves["end_type"]) == set(canonical_vocab("baseball")["possession_ends"])
    spans = events.group_by("possession_key").agg(
        first=pl.col("event_key").sort_by("event_seq").first(),
        final=pl.col("event_key").sort_by("event_seq").last(),
        runs=pl.col("points").sum(),
    )
    both = halves.join(spans, on="possession_key", how="full")
    assert both.height == halves.height
    assert both["start_event_key"].equals(both["first"].alias("start_event_key"))
    assert both["end_event_key"].equals(both["final"].alias("end_event_key"))
    assert both["points"].to_list() == both["runs"].to_list()


def test_lineup_stints_cover_the_game_without_a_gap(record):
    stints = record["baseball_lineup_stints"]
    starters = stints.filter(pl.col("stint") == 1).group_by("game_key", "team_key", "place").len()
    assert set(starters["len"]) == {9} and starters.height == 5 * 2 * 2
    fisk = stints.filter(pl.col("game_key") == SERIES, pl.col("player_key") == "retrosheet:fiskc001")
    assert sorted(fisk["place"]) == ["field", "order"] and set(fisk["position"]) == {2}


def test_no_plays_give_every_table_with_no_rows(record, plays, games):
    empty = retrosheet_record(plays.drop("event_key").clear(), games)
    assert set(empty) == set(record)
    for name, table in empty.items():
        assert table.height == 0 and table.schema == record[name].schema, name
