"""The men's ratings against T-Rank by date (``tools/models/mbb_prediction/torvik_comparison.py``, ACC-2026-0269).

Real rows only: the committed slice of T-Rank's 2025 daily file, and the committed 2024 and 2025 men's schedules. The full
season files are not committed, so the result itself is not checked here.
"""

from __future__ import annotations

import datetime
import zipfile
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.mbb.mbb_college_season import college_teams
from sportsdataverse.mbb.torvik_timemachine import _read_bundle
from tools.models.mbb_prediction import torvik_comparison as tc

FIX = Path(__file__).resolve().parents[1] / "fixtures"
SLICE = FIX / "torvik_timemachine" / "2025_team_results_daily_slice.zip"
AUBURN, DUKE, HOUSTON = "2", "150", "248"


@pytest.fixture(scope="module")
def teams() -> pl.DataFrame:
    return pl.read_parquet(FIX / "crosswalk_basketball" / "mbb_team_crosswalk_2026.parquet")


@pytest.fixture(scope="module")
def daily(teams: pl.DataFrame) -> pl.DataFrame:
    return tc.daily_ratings(SLICE, teams)


@pytest.fixture(scope="module")
def seasons() -> dict[int, pl.DataFrame]:
    """Finished 2024 and 2025 games with two gaps made from earlier results only: mean margin and win rate to date."""
    out = {}
    for year in (2024, 2025):
        g = pl.read_parquet(FIX / "bb_college_season" / f"mbb_schedule_{year}.parquet").filter(
            pl.col("completed") & (pl.col("home_score") != pl.col("away_score"))
        )
        g = g.with_columns((pl.col("home_score") - pl.col("away_score")).cast(pl.Float64).alias("margin"))
        sides = pl.concat(
            g.select("date", pl.col(f"{s}_team_id").alias("team_id"), (pl.col("margin") * sign).alias("m"))
            for s, sign in (("home", 1), ("away", -1))
        )
        day = sides.group_by("team_id", "date").agg(
            pl.len().alias("n"), pl.col("m").sum(), (pl.col("m") > 0).sum().cast(pl.Float64).alias("w")
        )
        before = day.sort("team_id", "date").with_columns(
            (pl.col(c).cum_sum().over("team_id") - pl.col(c)).alias(c) for c in ("n", "m", "w")
        )
        rate = before.select("team_id", "date", *(pl.col(c) / pl.col("n") for c in ("m", "w"))).fill_nan(None)
        for s in ("home", "away"):
            names = {"team_id": f"{s}_team_id", "m": f"{s}_m", "w": f"{s}_w"}
            g = g.join(rate.rename(names), on=[f"{s}_team_id", "date"], how="left")
        out[year] = g.with_columns(
            (pl.col("home_m") - pl.col("away_m")).alias("today"), (pl.col("home_w") - pl.col("away_w")).alias("torvik")
        ).drop_nulls(["today", "torvik"])
        assert out[year].height > 5000
    return out


def _game(date: datetime.date, home: str, away: str) -> pl.DataFrame:
    return pl.DataFrame({"game_id": ["g"], "date": [date], "home_team_id": [home], "away_team_id": [away]})


def test_every_name_gets_its_team(teams: pl.DataFrame) -> None:
    names = [
        "Duke",
        "N.C. State",
        "Connecticut",
        "Michigan St.",
        "Michigan",
        "Miami FL",
        "Miami OH",
        "Texas A&M Commerce",
    ]
    ids = tc.team_ids(names, teams)
    place = dict(teams.select(pl.col("espn_team_id").cast(pl.Utf8), "espn_location").iter_rows())
    assert [place[ids[n]] for n in names] == [
        "Duke", "NC State", "UConn", "Michigan State", "Michigan", "Miami", "Miami (OH)", "East Texas A&M",
    ]  # fmt: skip
    assert tc.team_ids(["Not A School"], teams) == {}


def test_a_name_without_a_team_stops_the_run(teams: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="Houston"):
        tc.daily_ratings(SLICE, teams.filter(pl.col("espn_team_id") != int(HOUSTON)))


def test_a_team_that_never_played_is_left_out(teams: pl.DataFrame, tmp_path: Path) -> None:
    """The preseason rows of the slice alone (all 0-0): an unknown name there is a team of another season, not a gap."""
    raw = _read_bundle(SLICE.read_bytes(), "slice").filter(pl.col("date") == datetime.date(2024, 11, 1))
    path = tmp_path / "2025_team_results_daily.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("2025_team_results_daily.csv", raw.with_columns(pl.col("date").dt.strftime("%Y%m%d")).write_csv())
    assert set(tc.daily_ratings(path, teams)["team_id"]) == {AUBURN, DUKE, HOUSTON}
    fewer = teams.filter(pl.col("espn_team_id") != int(HOUSTON))
    assert set(tc.daily_ratings(path, fewer)["team_id"]) == {AUBURN, DUKE}


def test_the_game_day_row_is_never_read(daily: pl.DataFrame) -> None:
    """Auburn has rows for January 31 and February 1, 2025. A February 1 game reads January 31's."""
    raw = _read_bundle(SLICE.read_bytes(), "slice")
    em = {(t, d): o - x for t, d, o, x in raw.select("team", "date", "adjoe", "adjde").iter_rows()}
    jan31, feb1 = datetime.date(2025, 1, 31), datetime.date(2025, 2, 1)
    g = tc.before_game(_game(feb1, AUBURN, HOUSTON), daily)
    assert g["home_rated_on"].item() == g["away_rated_on"].item() == jan31
    assert g["torvik"].item() == pytest.approx(em["Auburn", jan31] - em["Houston", jan31])
    after = tc.before_game(_game(datetime.date(2025, 2, 2), AUBURN, HOUSTON), daily)
    assert after["home_rated_on"].item() == feb1
    assert after["torvik"].item() == pytest.approx(em["Auburn", feb1] - em["Houston", feb1])
    assert after["torvik"].item() != pytest.approx(g["torvik"].item())


def test_an_old_row_is_not_used(daily: pl.DataFrame) -> None:
    """The slice leaves out Duke's February 1 row; its January 31 one serves through February 3 and no longer."""
    used = {
        d: tc.before_game(_game(datetime.date(2025, 2, d), DUKE, AUBURN), daily)["home_em"].null_count() == 0
        for d in (1, 2, 3, 4)
    }
    assert used == {1: True, 2: True, 3: True, 4: False}


def _finished(year: int) -> pl.DataFrame:
    return pl.read_parquet(FIX / "bb_college_season" / f"mbb_schedule_{year}.parquet").filter("completed")


def test_every_finished_game_counts_as_t_ranks_record_does(daily: pl.DataFrame) -> None:
    """T-Rank's records on real days equal our counts, and a game against a team outside Division I counts.

    Observed: Auburn, Duke and Houston on January 31, 2025, 20 games each. On opening day 2024-25 T-Rank has 314 teams with one
    game (``torvik_ratings_daily``'s docstring); our schedule has 314 Division I teams playing, 232 of them each other.
    """
    finished = _finished(2025)
    feb1 = finished.filter(pl.col("date") == datetime.date(2025, 2, 1))
    at = tc.played_before(feb1, finished)
    ours = dict(
        [*at.select("home_team_id", "home_before").iter_rows(), *at.select("away_team_id", "away_before").iter_rows()]
    )
    rows = daily.filter(pl.col("rated_on") == datetime.date(2025, 1, 31)).select("team_id", "counted")
    assert rows.height == 3
    for team, counted in rows.iter_rows():
        assert ours[team] == counted, team

    d1 = set(college_teams(finished)["team_id"].to_list())
    first = finished.filter(pl.col("date") == finished["date"].min())
    playing = [t for s in ("home", "away") for t in first[f"{s}_team_id"].to_list() if t in d1]
    second = finished.filter(pl.col("date") > finished["date"].min())
    after = tc.played_before(second, finished)
    once: dict[str, int] = {}
    for s in ("home", "away"):
        for team, date, n in after.sort("date").select(f"{s}_team_id", "date", f"{s}_before").iter_rows():
            once[team] = min(once.get(team, 99), n)
    assert len(set(playing)) == 314
    assert all(once[t] == 1 for t in playing if t in once)


def test_the_comparison_is_fair_to_both_sides(seasons: dict[int, pl.DataFrame]) -> None:
    """Swapping the two ratings flips the sign, the size of a rating does not matter, and only the fit season sets a scale."""
    fit, test = seasons[2024], seasons[2025]
    a = tc.compare(fit, test)
    b = tc.compare(fit, test, ours="torvik", other="today")
    assert a["ours_minus_other"]["change"] == pytest.approx(-b["ours_minus_other"]["change"], abs=1e-5)
    tripled = tc.compare(*(g.with_columns(pl.col("torvik") * 3.0) for g in (fit, test)))
    assert tripled["ours_minus_other"] == a["ours_minus_other"]
    assert tc.compare(fit, test.head(1000))["scale"] == a["scale"]
    # the numbers are these games': one version's log loss worked out again by hand
    s = tc.fit_scale(fit, ("today",))
    p = s.prob(test.select("today").to_numpy(), (~test["neutral_site"].to_numpy()).astype(float))
    y = test["margin"].to_numpy() > 0
    assert a["log_loss"]["today"] == pytest.approx(-np.mean(np.log(np.where(y, p, 1 - p))), abs=1e-5)
    assert sum(v["games"] for v in a["by_part"].values()) == test.height
    # a better rating is called better: both teams' margins against the home team's alone, on the same games
    half = [g.with_columns(pl.col("home_m").alias("torvik")) for g in (fit, test)]
    assert tc.compare(*half)["ours_minus_other"]["verdict"] == "better"
    assert tc.compare(*half, ours="torvik", other="today")["ours_minus_other"]["verdict"] == "worse"
    # T-Rank stands in for itself: no difference, and a mix adds nothing
    same = tc.compare(*(g.with_columns(pl.col("today").alias("torvik")) for g in (fit, test)))
    assert same["ours_minus_other"]["change"] == 0 and same["ours_minus_other"]["verdict"] == "no clear difference"


def test_the_range_treats_a_day_as_one_unit(seasons: dict[int, pl.DataFrame]) -> None:
    fit, test = seasons[2024], seasons[2025]
    at_home = (~test["neutral_site"].to_numpy()).astype(float)
    won = test["margin"].to_numpy() > 0
    loss = {}
    for c in ("today", "torvik"):
        p = tc.fit_scale(fit, (c,)).prob(test.select(c).to_numpy(), at_home)
        loss[c] = -np.log(np.where(won, p, 1 - p))
    d = loss["today"] - loss["torvik"]
    off = (
        pl.DataFrame({"date": test["date"], "d": d - d.mean()}).group_by("date").agg(pl.col("d").sum())["d"].to_numpy()
    )
    se = np.sqrt(len(off) / (len(off) - 1) * (off**2).sum()) / len(d)
    low, high = tc.compare(fit, test)["ours_minus_other"]["range"]
    assert high - low == pytest.approx(2 * 1.959964 * se, abs=2e-5)
    assert high - low != pytest.approx(2 * 1.959964 * d.std() / np.sqrt(len(d)), abs=2e-5)


def test_the_report_counts_rows_that_know_more_or_less(
    seasons: dict[int, pl.DataFrame], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Real 2024 and 2025 games with day-before rows, then three groups moved: a game ahead, a game behind and an old row."""
    monkeypatch.setattr(tc, "FIT", 2024)
    monkeypatch.setattr(tc, "TEST", (2025,))
    frames = {}
    for year, g in seasons.items():
        g = tc.played_before(g, _finished(year)).with_row_index("i")
        i = pl.col("i")
        frames[year] = g.with_columns(
            (pl.col("home_before") + i.is_between(0, 9)).alias("home_counted"),
            (pl.col("away_before") - i.is_between(10, 29)).alias("away_counted"),
            (pl.col("date") - pl.duration(days=1)).cast(pl.Date).alias("home_rated_on"),
            (pl.col("date") - pl.when(i.is_between(30, 34)).then(3).otherwise(1) * pl.duration(days=1))
            .cast(pl.Date)
            .alias("away_rated_on"),
        )
    out = tc.run(frames)
    for row, year in zip(out["coverage"], (2024, 2025), strict=True):
        assert row["games"] == row["with_torvik"] == frames[year].height
        assert (row["ahead"], row["behind"], row["old_row"]) == (10, 20, 5)
    assert out["result"]["ours_minus_other"]["games"] == frames[2025].height
    assert out["same_games"]["ours_minus_other"]["games"] == frames[2025].height - 35


def test_the_result_stays_out_of_the_repository(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    out = tc.REPO / "tools" / "models" / "torvik.json"
    argv = ["x", "--bundles", str(tmp_path), "--dir", str(tmp_path), "--out", str(out)]
    monkeypatch.setattr("sys.argv", argv)
    with pytest.raises(SystemExit, match="outside this repository"):
        tc.main()
    assert not out.exists()


def test_home_and_neutral_probability_follow_the_fitted_margin(seasons):
    import statistics

    columns = ("today", "torvik")
    scale = tc.fit_scale(seasons[2024], columns)
    gaps, at_home, _ = tc._arrays(seasons[2025], columns)
    assert set(at_home) == {0.0, 1.0}
    expected = [
        a * scale.points[0] + b * scale.points[1] + scale.home * h for (a, b), h in zip(gaps, at_home, strict=True)
    ]
    normal = statistics.NormalDist(0, scale.spread)
    np.testing.assert_allclose(scale.margin(gaps, at_home), expected, atol=1e-12, rtol=0)
    np.testing.assert_allclose(scale.prob(gaps, at_home), [normal.cdf(v) for v in expected], atol=1e-12, rtol=0)
    with pytest.raises(ValueError, match="venue flag"):
        scale.margin(gaps, at_home[:, None])
