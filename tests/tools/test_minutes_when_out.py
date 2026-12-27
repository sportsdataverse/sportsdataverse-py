"""``tools/models/minutes_when_out/study.py``: which games count, how minutes are shared and the pass rule."""

from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from tools.models.minutes_when_out import study as m

STAR, TWIN, OTHER, BENCH, HURT = 1, 2, 3, 4, 5


def _grid(listed: bool = True, overtime: bool = False) -> pl.DataFrame:
    """Twelve games: the star plays ten, then misses two; one regular is out hurt in the last two as well."""
    rows = []
    for n in range(12):
        gone = n >= 10
        minutes = {STAR: None if gone else 36.0, TWIN: 40.0 if gone else 30.0, OTHER: 30.0, BENCH: 2.0, HURT: 20.0}
        if gone:
            minutes[HURT] = None
        minutes[99] = 240.0 + 25 * overtime - sum(v or 0 for v in minutes.values())
        for who, value in minutes.items():
            out = gone and who in (STAR, HURT)
            rows.append((2020, 7, who, n, date(2020, 1, 1) + timedelta(days=n), value, out and (listed or who == HURT)))
    schema = ["season", "team_id", "player_id", "n", "date", "minutes", "listed_out"]
    grid = pl.DataFrame(rows, schema=schema, orient="row")
    return grid.with_columns(played=pl.col("minutes").is_not_null(), out_any_reason=pl.col("listed_out"))


def _rates() -> pl.DataFrame:
    per = {STAR: (0.3, 0.2, 0.1), TWIN: (0.3, 0.2, 0.1), OTHER: (0.0, 0.0, 0.3), BENCH: (0.1, 0.1, 0.1)}
    per |= {HURT: (0.1, 0.1, 0.1), 99: (0.1, 0.1, 0.2)}
    rows = [(2020, who, date(2019, 12, 31), *v) for who, v in per.items()]
    return pl.DataFrame(rows, schema=["season", "player_id", "date", *m.STATS], orient="row")


ONE = dict.fromkeys(m.STATS, 1.0)


def test_only_the_first_missed_game_counts() -> None:
    d = m.cases(_grid(), _rates(), ONE)
    assert set(d["n"]) == {10}
    assert set(d["player_id"]) == {TWIN, OTHER, 99}  # not the hurt regular, not the 2-minute player
    twin = d.filter(pl.col("player_id") == TWIN).row(0, named=True)
    assert twin["ref"] == 30.0 and twin["actual"] == 40.0
    assert twin["likeness"] == d["likeness"].max()
    assert d["likeness"].mean() == pytest.approx(0, abs=1e-12) and d["likeness"].std() == pytest.approx(1)


def test_unlisted_absences_and_overtime_are_left_out() -> None:
    assert m.cases(_grid(listed=False), _rates(), ONE).filter(pl.col("player_id") == TWIN).is_empty()
    assert m.cases(_grid(overtime=True), _rates(), ONE).is_empty()


def test_a_teammate_out_for_another_reason_is_not_forecast() -> None:
    rested = pl.col("out_any_reason") | ((pl.col("player_id") == OTHER) & (pl.col("n") == 10))
    d = m.cases(_grid().with_columns(out_any_reason=rested), _rates(), ONE)
    assert set(d["player_id"]) == {TWIN, 99}


def test_rates_stop_the_day_before() -> None:
    logs = pl.DataFrame(
        {"season": [2020] * 2, "player_id": [1] * 2, "date": [date(2020, 1, 1), date(2020, 1, 3)], "minutes": [10.0, 30.0],
         "fg3a": [1, 7], "ast": [2, 2], "reb": [0, 4]}
    )  # fmt: skip
    r = m.season_rates(logs).sort("date")
    assert r["fg3a"].to_list() == [0.1, 0.2]
    assert r["date"].to_list() == [date(2020, 1, 1), date(2020, 1, 3)]


def _block(ref: list[float], actual: list[float], likeness: list[float]) -> m.Block:
    grids = [np.array([v], dtype=float) for v in (ref, actual, likeness)]
    return m.Block(*grids, there=np.ones((1, len(ref)), bool), season=np.array([2023]), group=np.array([0]))


def test_missing_minutes_are_shared_up_to_the_cap() -> None:
    b = _block([38.0, 30.0, 30.0, 30.0, 30.0, 30.0, 30.0], [0.0] * 7, [0.0] * 7)
    even = m.forecast(b, 0.0, 0.0, 0.0)
    assert even.sum() == pytest.approx(240) and np.allclose(even[0, 1:], 30 + (22 - 22 / 7) / 6)
    full = m.forecast(_block([38.0, 30.0], [0.0] * 2, [0.0] * 2), 1.0, 0.0, 0.0)
    assert np.allclose(full, 42.0)
    over = m.forecast(_block([43.0, 20.0], [0.0] * 2, [0.0] * 2), 1.0, 1.0, 0.0)
    assert over[0, 0] == 42.0  # an average above the cap is held to it


def test_likeness_moves_minutes_to_the_likely_one() -> None:
    b = _block([35.0] * 6 + [20.0], [0.0] * 7, [1.0, -1.0, 0.0, 0.0, 0.0, 0.0, 0.0])
    f = m.forecast(b, 0.0, 1.0, 0.5)
    assert f[0, 0] > f[0, 2] > f[0, 1] and f.sum() == pytest.approx(240)


def _many(edge: float) -> tuple[m.Block, np.ndarray, np.ndarray]:
    rng = np.random.default_rng(0)
    actual = rng.normal(25, 5, (300, 8))
    there = np.ones_like(actual, bool)
    season = np.repeat([2023, 2024, 2025], 100)
    b = m.Block(actual + 4, actual, rng.normal(size=actual.shape), there, season, np.arange(300) // 10)
    return b, actual + 2, actual + 2 - edge


def test_pass_needs_a_twentieth_of_the_plain_gain() -> None:
    good, small, worse = (m.compare(*_many(e), draws=200) for e in (0.2, 0.05, -0.1))
    assert good["passes"] and good["share_of_plain_gain"] == pytest.approx(0.1)
    assert small["checks"]["range_above_zero"] and not small["passes"]
    assert not worse["checks"]["range_above_zero"] and not worse["checks"]["better_every_season"]


def test_a_missing_season_stops_the_study() -> None:
    b = _many(0.2)[0]
    assert m.whole(b, range(2023, 2026)) is b
    with pytest.raises(SystemExit, match="2022"):
        m.whole(b, range(2022, 2026))


@pytest.mark.parametrize("step", ["tune", "score"])
def test_a_scored_report_is_never_changed(step: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    out = tmp_path / "result.json"
    out.write_text('{"tuned": {}, "scored": {}}')
    monkeypatch.setattr("sys.argv", ["study.py", step, "--out", str(out), "--work", str(tmp_path)])
    with pytest.raises(SystemExit, match="already scored"):
        m.main()
    assert out.read_text() == '{"tuned": {}, "scored": {}}'
