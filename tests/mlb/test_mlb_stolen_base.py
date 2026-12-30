import datetime as dt
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mlb.mlb_stolen_base import (
    _STATSAPI_ATTEMPTS,
    _steal_pitch,
    mlb_stolen_base_value,
    predict_sb_success,
    sb_attempts_from_pitches,
    sb_attempts_from_statsapi,
    sb_success_surface,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_fielding"


def _pitches_with_des():
    # Real-capture des shape: attempts are narrated as a trailing clause on
    # a DIFFERENT batter's terminal pitch, not their own `events` value.
    return pl.DataFrame(
        {
            "des": [
                "Someone strikes out swinging. Runner A steals (3) 2nd base.",
                "Someone walks. Runner B caught stealing 2nd, catcher C to second baseman D to catcher C.",
                "Someone flies out.",
            ],
            "fielder_2": [9, 9, 9],
            "on_1b": [100.0, 200.0, None],
            "on_2b": [None, None, None],
            "on_3b": [None, None, None],
        }
    )


def test_sb_attempts_from_pitches_success_and_caught():
    out = sb_attempts_from_pitches(_pitches_with_des())
    assert out.schema["runner_id"] == pl.Utf8
    assert set(out.columns) == {"game_date", "runner_id", "catcher_id", "base", "outcome"}
    assert out.height == 2
    success_row = out.filter(pl.col("outcome") == "success").row(0, named=True)
    caught_row = out.filter(pl.col("outcome") == "caught").row(0, named=True)
    assert success_row["runner_id"] == "100"
    assert success_row["base"] == "2B"
    assert caught_row["runner_id"] == "200"
    assert caught_row["catcher_id"] == "9"


def test_sb_attempts_from_pitches_empty_input():
    out = sb_attempts_from_pitches(pl.DataFrame(schema={"des": pl.Utf8}))
    assert out.height == 0
    assert set(out.columns) == {"game_date", "runner_id", "catcher_id", "base", "outcome"}


def _sb_inputs():
    att = pl.DataFrame(
        {
            "runner_id": ["1", "1", "1", "1"],
            "catcher_id": ["9", "9", "9", "9"],
            "base": ["2B"] * 4,
            "outcome": ["success", "success", "success", "caught"],
        }
    )
    spd = pl.DataFrame({"runner_id": ["1"], "sprint_speed": [29.0]})
    pop = pl.DataFrame({"catcher_id": ["9"], "pop_2b_sba": [2.0]})
    return att, spd, pop


def test_sb_surface_laplace():
    att, spd, pop = _sb_inputs()
    s = sb_success_surface(att, spd, pop, alpha=2.0)
    assert s.height == 1
    row = s.row(0, named=True)
    # 3 successes / 4 attempts, Laplace(2): (3+2)/(4+4) = 0.625
    assert abs(row["p_success"] - 0.625) < 1e-9


def test_sb_surface_empty_and_dtype_guard():
    att, spd, pop = _sb_inputs()
    assert att.schema["runner_id"] == spd.schema["runner_id"]
    assert att.schema["catcher_id"] == pop.schema["catcher_id"]
    s = sb_success_surface(pl.DataFrame(schema={"runner_id": pl.Utf8}), spd, pop)
    assert s.height == 0
    assert set(s.columns) == {"speed_b", "pop_b", "base", "p_success", "n"}


def test_stolen_base_value_schema_and_empty():
    att, spd, pop = _sb_inputs()
    out = mlb_stolen_base_value(att, spd, pop)
    assert out.schema["runner_id"] == pl.Utf8
    assert set(out.columns) == {"runner_id", "attempts", "p_success_mean", "sb_run_value", "sb_runs_above_expected"}
    row = out.row(0, named=True)
    assert row["attempts"] == 4
    # three steals and one caught, at a modeled success rate of 0.625
    assert abs(row["sb_run_value"] - (3 * 0.175 - 0.467)) < 1e-9
    assert abs(row["sb_runs_above_expected"] - (row["sb_run_value"] - 4 * (0.625 * 0.175 - 0.375 * 0.467))) < 1e-9

    empty = mlb_stolen_base_value(pl.DataFrame(schema={"runner_id": pl.Utf8}), spd, pop)
    assert empty.height == 0
    assert set(empty.columns) == {"runner_id", "attempts", "p_success_mean", "sb_run_value", "sb_runs_above_expected"}


def test_predict_sb_success_as_of_boundary_excludes_future():
    history = pl.DataFrame(
        {
            "game_date": [dt.date(2024, 6, 1), dt.date(2024, 6, 2)],
            "outcome": ["caught", "caught"],
            "sprint_speed": [29.0, 29.0],
            "pop_2b_sba": [2.0, 2.0],
            "base": ["2B", "2B"],
        }
    )
    upcoming = pl.DataFrame({"runner_id": ["1"], "sprint_speed": [29.0], "pop_2b_sba": [2.0], "base": ["2B"]})

    before = predict_sb_success(upcoming, history, cutoff_date=dt.date(2024, 6, 15))

    # Appending a future (post-cutoff) success must NOT change the surface --
    # the boundary excludes it entirely, not just down-weight it.
    history_with_future = pl.concat(
        [
            history,
            pl.DataFrame(
                {
                    "game_date": [dt.date(2024, 6, 20)],
                    "outcome": ["success"],
                    "sprint_speed": [29.0],
                    "pop_2b_sba": [2.0],
                    "base": ["2B"],
                }
            ),
        ]
    )
    after = predict_sb_success(upcoming, history_with_future, cutoff_date=dt.date(2024, 6, 15))

    assert before.row(0, named=True)["p_success"] == after.row(0, named=True)["p_success"]
    # All-caught history -> low (Laplace-smoothed, not zero) success probability.
    assert before.row(0, named=True)["p_success"] < 0.5


# --- sb_attempts_from_statsapi: real plays from five 2019 games ----------------------


def _statsapi() -> "tuple[dict[int, dict], pl.DataFrame]":
    feeds = json.loads((FIXTURES / "statsapi_steals_2019.json").read_text(encoding="utf-8"))
    return {int(k): v for k, v in feeds.items()}, pl.read_parquet(FIXTURES / "statsapi_steals_2019_pitches.parquet")


def test_statsapi_attempts_cover_every_steal_and_nothing_else():
    feeds, pitches = _statsapi()
    out = sb_attempts_from_statsapi(feeds.items(), pitches)
    runners = [r["details"] for f in feeds.values() for p in f["liveData"]["plays"]["allPlays"] for r in p["runners"]]
    tried = [r for r in runners if r["movementReason"] in {f"r_{e}" for e in _STATSAPI_ATTEMPTS}]
    assert out.height == len(tried) == 22
    # the runner who moved up on the throw carries the steal's eventType too, and is no attempt
    moved = [r for r in runners if r["eventType"] in _STATSAPI_ATTEMPTS and r not in tried]
    assert [r["movementReason"] for r in moved] == ["r_adv_play"]
    assert str(moved[0]["runner"]["id"]) not in out.filter(game_pk=564934)["runner_id"].to_list()
    assert not any("pickoff" in r["eventType"] for r in tried) and any(
        "pickoff" in (r["eventType"] or "") for r in runners
    )
    assert out.drop("pitch_number").null_count().sum_horizontal().item() == 0
    assert out.schema["game_date"] == pl.Date and out.schema["catcher_id"] == pl.Utf8


def test_statsapi_attempts_land_on_the_pitch_the_runner_left_on():
    """The runner stands on the base before the one they tried on that pitch, and it is no foul."""
    feeds, pitches = _statsapi()
    out = sb_attempts_from_statsapi(feeds.items(), pitches)
    joined = out.drop_nulls("pitch_number").join(pitches, on=["game_pk", "at_bat_number", "pitch_number"], how="left")
    left = (
        pl.when(pl.col("base") == "2B").then("on_1b").when(pl.col("base") == "3B").then("on_2b").otherwise("on_3b")
    ).cast(pl.Int64)
    assert joined.select(left.cast(pl.Utf8) == pl.col("runner_id")).to_series().all()
    assert not joined["description"].is_in(["foul", "hit_into_play"]).any()
    assert (joined["pitcher_id"] == joined["pitcher"].cast(pl.Int64).cast(pl.Utf8)).all()
    # caught on the pitch that ended the plate appearance
    assert out.filter(game_pk=565027, at_bat_number=23)["pitch_number"].item() == 6


def test_a_steal_on_a_pickoff_throw_is_not_the_catchers():
    """Game 565032: gone on a throw to first after pitch 4, before pitch 5."""
    feeds, pitches = _statsapi()
    out = sb_attempts_from_statsapi(feeds.items(), pitches).filter(game_pk=565032, at_bat_number=34)
    assert out.select("base", "outcome", "pitch_number", "catcher_throw").rows() == [("2B", "success", None, False)]


def test_a_steal_is_never_put_on_an_entry_that_was_no_pitch():
    """The entry before the steal decides, past other actions; a numbered automatic ball is no pitch."""
    pitch, other, auto = {"type": "pitch", "pitchNumber": 2}, {"type": "action"}, {"type": "no_pitch", "pitchNumber": 3}
    assert _steal_pitch([pitch, other, other], 2) == 2
    assert _steal_pitch([pitch, auto, other], 2) is None
    assert _steal_pitch([other, pitch], 0) is None
    assert _steal_pitch([pitch], None) is None


def test_catcher_throw_is_the_lead_runner_with_third_empty():
    feeds, pitches = _statsapi()
    out = sb_attempts_from_statsapi(feeds.items(), pitches)
    kept = out.filter("catcher_throw")
    assert kept["base"].value_counts().sort("base").rows() == [("2B", 10), ("3B", 5)]
    # both runners of the 80th plate appearance went; only the lead one, trying third, counts
    assert out.filter(at_bat_number=80).select("base", "catcher_throw").rows() == [("3B", True), ("2B", False)]
    # first and third: the catcher held the ball
    assert out.filter(game_pk=566807, at_bat_number=30)["catcher_throw"].to_list() == [False, False]
    # a reliever finishing the plate appearance did not throw the pitch the runner went on
    feeds[565709]["liveData"]["plays"]["allPlays"][0]["matchup"]["pitcher"]["id"] = 1
    assert sb_attempts_from_statsapi(feeds.items(), pitches)["pitcher_id"].equals(out["pitcher_id"])
    # caught without the catcher touching it (pitcher to second): not the catcher's doing
    play = next(p for p in feeds[566807]["liveData"]["plays"]["allPlays"] if p["about"]["atBatIndex"] == 47)
    for runner in play["runners"]:
        runner["credits"] = [c for c in runner["credits"] if c["position"]["abbreviation"] != "C"]
    again = sb_attempts_from_statsapi(feeds.items(), pitches)
    assert again.filter(game_pk=566807, at_bat_number=48)["catcher_throw"].to_list() == [False]


def test_statsapi_attempts_follow_the_pitches_given():
    feeds, pitches = _statsapi()
    one = pitches.filter(pl.col("game_pk") == 565027)
    assert sb_attempts_from_statsapi(feeds.items(), one)["game_pk"].unique().to_list() == [565027]
    # a missing pitch still finds its catcher from the plate appearance
    short = one.filter(~((pl.col("at_bat_number") == 55) & (pl.col("pitch_number") == 4)))
    assert sb_attempts_from_statsapi(feeds.items(), short).filter(at_bat_number=55)["catcher_id"].item() == "543877"
    # ... the one catching at its end, when the catcher changed during it
    changed = short.with_columns(
        pl.when((pl.col("at_bat_number") == 55) & (pl.col("pitch_number") == 1))
        .then(1)
        .otherwise("fielder_2")
        .alias("fielder_2")
    )
    assert sb_attempts_from_statsapi(feeds.items(), changed).filter(at_bat_number=55)["catcher_id"].item() == "543877"
    # but it does not count: nothing says third was empty
    assert not sb_attempts_from_statsapi(feeds.items(), short).filter(at_bat_number=55)["catcher_throw"].item()
    # a pitch listed twice does not list its steal twice
    assert sb_attempts_from_statsapi(feeds.items(), pl.concat([pitches, pitches])).equals(
        sb_attempts_from_statsapi(feeds.items(), pitches)
    )
    # no pitch at all in the plate appearance: kept, but no catcher to credit
    none = one.filter(pl.col("at_bat_number") != 55)
    lost = sb_attempts_from_statsapi(feeds.items(), none).filter(at_bat_number=55)
    assert lost.select("catcher_id", "catcher_throw").rows() == [(None, False)]
    # the play-by-play payload is the same plays without the live feed around them
    bare = {pk: feed["liveData"]["plays"] for pk, feed in feeds.items()}
    full = sb_attempts_from_statsapi(feeds.items(), pitches)
    assert sb_attempts_from_statsapi(bare.items(), pitches).equals(full)
    for empty in (sb_attempts_from_statsapi([], pitches), sb_attempts_from_statsapi(feeds.items(), pitches.clear())):
        assert empty.height == 0 and empty.schema == full.schema


def test_predict_sb_success_warns_when_the_history_crosses_the_2023_steal_rules(recwarn):
    def history(*days: dt.date) -> pl.DataFrame:
        n = len(days)
        return pl.DataFrame(
            {
                "game_date": list(days),
                "outcome": ["success"] * n,
                "sprint_speed": [29.0] * n,
                "pop_2b_sba": [2.0] * n,
                "base": ["2B"] * n,
            }
        )

    upcoming = pl.DataFrame({"runner_id": ["1"], "sprint_speed": [29.0], "pop_2b_sba": [2.0], "base": ["2B"]})
    with pytest.warns(UserWarning, match="1 of 2 history attempts are from before the 2023 stolen-base rules"):
        predict_sb_success(upcoming, history(dt.date(2022, 9, 1), dt.date(2023, 4, 1)), cutoff_date=dt.date(2023, 5, 1))
    recwarn.clear()
    predict_sb_success(upcoming, history(dt.date(2023, 3, 30), dt.date(2023, 4, 1)), cutoff_date=dt.date(2023, 5, 1))
    predict_sb_success(upcoming, history(dt.date(2022, 8, 1), dt.date(2022, 9, 1)), cutoff_date=dt.date(2022, 9, 5))
    assert not recwarn.list


def test_case_insensitive_steal_descriptions_keep_runner_and_base():
    pitches = pl.read_parquet("tests/fixtures/mlb_pitching/pitches_2024-06-15.parquet")
    expected = sb_attempts_from_pitches(pitches)
    assert sorted(expected["runner_id"]) == ["663728", "670770"]
    assert sb_attempts_from_pitches(pitches.with_columns(pl.col("des").str.to_uppercase())).equals(expected)
    blank = pitches.with_columns(pl.lit(None).alias("des"))
    assert sb_attempts_from_pitches(blank).is_empty()
