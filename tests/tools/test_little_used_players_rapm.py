"""``tools/models/little_used_players_rapm/study.py``: the split, the three fits and the pass rule."""

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_rapm import RAPM_PENALTY, build_rapm_design, ridge_rapm_coef
from tools.models.little_used_players_rapm import study as s


def _season(games: int = 40, each: int = 60) -> s.Season:
    """Two teams of seven; players 6 and 13 come in for one possession a game."""
    rng = np.random.default_rng(3)
    n = games * each
    side = np.where(np.arange(n) % 2 == 0, 1.0, -1.0)
    home = np.tile(np.arange(5), (n, 1))
    home[np.arange(n) % each == 0, 4] = 6
    swap = rng.random(n) < 0.4
    home[swap, 0] = 5
    away = home + 7
    offense = np.where(side[:, None] > 0, home, away)
    defense = np.where(side[:, None] > 0, away, home)
    game = np.repeat(np.arange(games), each)
    day = np.array([f"2010-01-{1 + g // 2:02d}" for g in game])
    points = rng.poisson(1.0 + 0.5 * (offense == 0).any(axis=1)).astype(float)
    return s.Season(game, day, side, points, offense, defense)


def test_split_keeps_dates_whole_and_in_order() -> None:
    season = _season()
    train = s.split(season)
    assert train.mean() == pytest.approx(0.75, abs=0.03)
    assert max(set(season.day[train])) < min(set(season.day[~train]))


def test_usage_is_the_average_share_of_the_games_he_was_in() -> None:
    season = _season()
    share = s.usage(season, s.split(season), 14)
    assert share[1] == pytest.approx(1.0)
    assert share[6] == pytest.approx(1 / 60)
    assert np.isnan(s.usage(season, np.zeros(len(season.game), bool) | (season.offense == 0).any(axis=1), 15)[14])


def test_own_columns_give_the_shipped_fit() -> None:
    season = _season()
    train = s.split(season)
    test, pred = s.predict(season, "nba", [("own", 0.0, 0.0)])
    slots = {f"off_player_{i + 1}": season.offense[:, i] for i in range(5)}
    slots |= {f"def_player_{i + 1}": season.defense[:, i] for i in range(5)}
    d = pl.DataFrame(slots | {"points": season.points})
    x, y, _ = build_rapm_design(d.filter(pl.Series(train)))
    coef = ridge_rapm_coef(x, y, RAPM_PENALTY["00"])
    whole, _, _ = build_rapm_design(d)  # every player is in both parts, so the columns match
    want = y.mean() + whole[~train] @ coef - np.asarray(x.mean(axis=0)).ravel() @ coef
    assert np.allclose(pred["own"], want)
    assert (test == ~train).all()


def test_flags_count_the_left_out_players() -> None:
    season = _season()
    keep = np.ones(14, bool)
    keep[[6, 13]] = False
    flags = s.flag_columns(season, keep).toarray()
    first = np.arange(len(season.game)) % 60 == 0
    assert (flags[first][:, [0, 5]] == 1).all() and flags[first].sum() == 2 * first.sum()
    assert flags[~first].sum() == 0
    assert (s.player_columns(season, keep).sum(axis=1).A1[first] == 8).all()


def test_misses_are_margins_of_the_first_team() -> None:
    season = s.Season(
        np.zeros(3, int), np.array(["d"] * 3), np.array([1.0, 1.0, -1.0]), np.array([2.0, 0.0, 3.0]), *([None] * 2)
    )  # type: ignore[arg-type]
    row = s.misses(season, np.ones(3, bool), {"a": np.ones(3)}).row(0, named=True)
    assert row == {"game": 0, "a": (1 - 1) - 2.0}


def _games(edge: float, bad: int = 0) -> pl.DataFrame:
    rng = np.random.default_rng(0)
    parts = []
    for i in range(6):
        own = rng.normal(0, 12, 300)
        gain = -edge if i < bad else edge
        parts.append(
            pl.DataFrame(
                {
                    "season": [2011 + i] * 300,
                    "mean": own * 1.2,
                    "own": own,
                    "out": own,
                    "flags": own * np.sqrt(1 - gain),
                }
            )
        )
    return pl.concat(parts)


def test_pass_needs_range_seasons_and_size() -> None:
    assert s.judge(_games(0.05), draws=200)["passed"]
    assert s.judge(_games(0.05, bad=2), draws=200)["checks"]["two_thirds_of_seasons"]
    assert not s.judge(_games(0.05, bad=3), draws=200)["checks"]["two_thirds_of_seasons"]
    small = s.judge(_games(0.01), draws=200)
    assert small["checks"]["range_above_zero"] and not small["checks"]["worth_it"] and not small["passed"]
    assert not s.judge(_games(-0.05), draws=200)["checks"]["range_above_zero"]


def test_the_three_parts_add_up_to_the_gain() -> None:
    season = _season()
    halves = s.halves(season, "nba", 0.2, 0.5)
    whole = s.misses(season, *s.predict(season, "nba", [("own", 0.0, 0.0), ("flags", 0.2, 0.5)]))
    assert np.allclose(halves["own_without"] + halves["own_with"], whole["own"])
    flags = whole[s.name("flags", 0.2, 0.5)]
    assert np.allclose(halves["flags_without"] + halves["flags_with"], flags)
    parts = s.where(halves)
    assert sum(p["gain"] for p in parts.values()) == pytest.approx(float((whole["own"] ** 2 - flags**2).mean()))
    assert halves["own_with"].abs().max() > 0


@pytest.mark.parametrize("step", ["tune", "score"])
def test_a_scored_report_is_never_changed(step: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    out = tmp_path / "result.json"
    out.write_text('{"nba": {"scored": {}}}')
    monkeypatch.setattr("sys.argv", ["study.py", step, "--league", "nba", "--out", str(out), "--work", str(tmp_path)])
    with pytest.raises(SystemExit, match="already scored"):
        s.main()
    assert out.read_text() == '{"nba": {"scored": {}}}'
