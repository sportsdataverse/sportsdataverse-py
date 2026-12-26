"""The injury and career-length tables on real rows, against answers read off the source files by hand."""

import json
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from tools.models.injury_and_career_study import study, tables

FIXTURE = Path(__file__).parents[1] / "fixtures/injury_and_career_study"
PAUL, GEORGE = 101108, 202331
JORDAN, CARTER, GINOBILI, JAMES = 893, 1713, 1938, 2544


@pytest.fixture(scope="module")
def folder(tmp_path_factory):
    """The fixture laid out the way the study reads its downloads: one file a season."""
    out = tmp_path_factory.mktemp("injury")
    logs = pl.read_parquet(FIXTURE / "game_logs.parquet")
    born = pl.read_parquet(FIXTURE / "rosters.parquet")
    for season in range(1997, 2027):
        logs.filter(pl.col("season") == season).write_parquet(out / f"gl_{season}.parquet")
        born.write_parquet(out / f"ro_{season}.parquet")
    pl.read_parquet(FIXTURE / "schedule_2022.parquet").write_parquet(out / "sc_2022.parquet")
    pl.read_parquet(FIXTURE / "injury_report_2022.parquet").write_parquet(out / "ir_2022.parquet")
    for stem, name in (("ni", "nfl_injuries"), ("wr", "nfl_weekly_rosters")):
        for season, rows in pl.read_parquet(FIXTURE / f"{name}.parquet").group_by("season"):
            rows.write_parquet(out / f"{stem}_{season[0]}.parquet")
    return out


def test_a_broken_thumb_is_one_absence_of_fifteen_games(folder):
    rows = tables.return_rows(folder, range(2022, 2023)).filter(pl.col("who") == PAUL)
    thumb = rows.filter(pl.col("date") < date(2022, 3, 24))
    assert thumb["missed"].to_list() == list(range(1, 16))
    # Hurt February 16, out from February 24, back on March 24.
    assert (thumb["date"][0], thumb["date"][-1]) == (date(2022, 2, 24), date(2022, 3, 23))
    assert thumb["y"].to_list() == [False] * 14 + [True]
    assert thumb["back_in_five"].to_list() == [False] * 10 + [True] * 5
    assert set(thumb["kind"]) == {"fracture"} and set(thumb["part"]) == {"arm_hand"}
    assert thumb["idle"].to_list() == [(d - date(2022, 2, 16)).days for d in thumb["date"]]


def test_an_absence_at_the_last_game_has_no_outcome(folder):
    rows = tables.return_rows(folder, range(2022, 2023)).filter(pl.col("who") == PAUL)
    last = rows.filter(pl.col("date") == date(2022, 4, 10))
    assert last["y"].to_list() == [None] and last["games_left"].to_list() == [0]


def test_only_the_game_before_a_long_absence_counts_as_the_injury(folder):
    rows = tables.workload_rows(folder, range(2022, 2023))
    hurt = rows.filter(pl.col("y")).select("who", "date").rows()
    assert sorted(hurt) == [(PAUL, date(2022, 2, 16)), (GEORGE, date(2021, 12, 6)), (GEORGE, date(2021, 12, 22))]


def test_workload_before_a_game_leaves_the_game_out(folder):
    logs = pl.read_parquet(FIXTURE / "game_logs.parquet").filter(
        pl.col("player_id") == GEORGE, pl.col("season") == 2022, pl.col("season_type") == tables.REGULAR
    )
    logs = logs.with_columns(pl.col("game_date").cast(pl.String).str.slice(0, 10).str.to_date())
    (row,) = (
        tables.workload_rows(folder, range(2022, 2023))
        .filter(pl.col("who") == GEORGE, pl.col("date") == date(2021, 12, 22))
        .rows(named=True)
    )
    week = logs.filter(pl.col("game_date").is_between(date(2021, 12, 15), date(2021, 12, 21)))
    assert row["minutes7_before"] == pytest.approx(week["min"].sum()) and row["games7_before"] == week.height
    before = logs.filter(pl.col("game_date") < date(2021, 12, 22)).sort("game_date").tail(10)
    assert row["recent_before"] == pytest.approx(before["min"].mean())
    # His elbow bruise two weeks earlier: one absence, five games.
    assert (row["absences"], row["games_missed"]) == (1, 5)


def test_a_career_ends_when_neither_of_the_next_two_seasons_is_played(folder):
    # The other two players' logs hold one season only.
    rows = tables.career_rows(folder).filter(pl.col("who").is_in([JORDAN, CARTER, GINOBILI, JAMES]))
    ends = rows.filter(pl.col("y")).select("who", "season").rows()
    # Jordan's three years away count as an ending; he came back in 2002 and left again in 2003.
    assert sorted(ends) == [(JORDAN, 1998), (JORDAN, 2003), (CARTER, 2020), (GINOBILI, 2018)]
    assert not rows.filter(pl.col("who") == JAMES)["y"].any()
    back = rows.filter(pl.col("who") == JORDAN, pl.col("season") == 2002).row(0, named=True)
    assert (back["returning"], back["minutes_change"], back["seasons_before"]) == (False, 0.0, 2)


def test_a_week_without_an_inactive_list_is_dropped(folder):
    rows = tables.nfl_rows(folder, range(2019, 2020))
    assert sorted(set(rows["week"])) == [8, 9]
    # Week 8: seven listed as out or questionable and four with no status. The six ruled out sat.
    week = rows.filter(pl.col("week") == 8)
    assert week.height == 11
    assert week.filter(pl.col("status") == "out")["y"].to_list() == [False] * 6
    mahomes = rows.filter(pl.col("who") == "00-0033873", pl.col("week") == 9).row(0, named=True)
    assert (mahomes["position"], mahomes["status"], mahomes["practice"]) == ("QB", "questionable", "limited")
    assert mahomes["inactive_before"] and not mahomes["y"]


def test_a_note_is_no_game_status(folder):
    rows = tables.nfl_rows(folder, range(2024, 2025))
    noted = rows.filter(pl.col("who").is_in(["00-0036416", "00-0031040", "00-0037307"]))
    assert noted["status"].to_list() == ["none"] * 3 and noted["y"].all()
    # One listed player went on injured reserve, so he is neither active nor inactive.
    assert "00-0034777" not in set(rows["who"])
    study.table_d(rows)


@pytest.mark.parametrize(
    ("text", "kind", "part"),
    [
        ("Right Thumb; Avulsion fracture", "fracture", "arm_hand"),
        ("Right Elbow; Ulnar Collateral Ligament Tear", "tear", "arm_hand"),
        ("Left Knee; Surgery - ACL tear", "surgery", "knee"),
        ("Illness; Non-Covid", "illness", "other"),
    ],
)
def test_injury_words(text, kind, part):
    d = pl.DataFrame({"t": [text]}).select(
        k=tables.first_match(pl.col("t"), tables.KINDS), p=tables.first_match(pl.col("t"), tables.PARTS)
    )
    assert d.row(0) == (kind, part)


def test_the_scored_results_say_what_the_write_up_says():
    r = json.loads((Path(study.__file__).parent / "result.json").read_text())
    for name, wins in (("a_return", True), ("b_history", True), ("b_load", False), ("c_career", True), ("d_nfl", True)):
        assert r[name]["test"]["log_loss"]["passes"] is wins, name
    worst = {k: max(abs(t["predicted"] - t["seen"]) for t in r[k]["test"]["tenths"]) for k in r if "test" in r[k]}
    assert worst["a_return"] > 0.05 and worst["c_career"] > 0.05 and worst["d_nfl"] <= 0.05


def test_resampling_keeps_a_player_together():
    who = np.repeat(np.arange(40), 25)
    better = np.repeat(np.linspace(-0.3, 0.1, 40), 25)
    out = study.compare(better, np.zeros(1000), who)
    # Rows of one player move together, so the error is that of 40 players, not of 1,000 rows.
    assert out["difference"] == pytest.approx(-0.1)
    assert out["se"] == pytest.approx(np.linspace(-0.3, 0.1, 40).std() / np.sqrt(40), rel=0.2)
