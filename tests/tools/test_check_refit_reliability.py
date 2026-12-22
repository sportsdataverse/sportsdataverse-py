"""``tools/check_refit_reliability.py``: hand-worked numbers, planted answers and the committed results."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))

import check_refit_reliability as crr  # noqa: E402


def _possessions(n_games: int = 60, seed: int = 0, spread: float = 0.0) -> pl.DataFrame:
    """Two-team games among four 7-player teams; ``spread`` is the SD of true scoring talent per possession."""
    rng = np.random.default_rng(seed)
    talent = rng.normal(0, spread, 28)
    rows = []
    for g in range(n_games):
        a, b = rng.choice(4, 2, replace=False)
        for k in range(120):
            o, d = (a, b) if k % 2 else (b, a)
            off, dfn = (rng.choice(7, 5, replace=False) + 7 * t for t in (o, d))
            rows.append(
                [
                    f"00219{g:05d}",
                    int(o),
                    int(d),
                    float(rng.normal(1.1 + talent[off].sum(), 1.1)),
                    *off.tolist(),
                    *dfn.tolist(),
                ]
            )
    cols = ["game_id", "offense_team_id", "defense_team_id", "points", *crr.OFF, *crr.DEF]
    return pl.DataFrame(rows, schema=cols, orient="row")


def test_halves_are_equal_disjoint_and_repeatable():
    games = [f"g{i}" for i in range(11)]
    plain = crr.alternate(games)
    assert [plain[g] for g in games[:4]] == [0, 1, 0, 1]
    shuffled = crr.alternate(games, seed=3)
    assert shuffled == crr.alternate(games, seed=3) != plain
    assert sorted(shuffled) == sorted(games) and sum(shuffled.values()) == 5
    with pytest.raises(ValueError, match="both halves"):
        crr.alternate(["g1", "g1"])


def test_every_season_has_one_era():
    assert crr.era("nba", 2015) != crr.era("nba", 2016)
    assert [crr.era("mbb", y)[:4] for y in (2011, 2015, 2016, 2019, 2020, 2026)] == [
        "2011", "2011", "2016", "2016", "2020", "2020"
    ]  # fmt: skip


def test_paired_r_is_pearson_and_resamples_keep_players_whole():
    v = np.random.default_rng(1).normal(size=(50, 4))
    r = crr.paired_r(v)
    assert r == pytest.approx([np.corrcoef(v[:, 0], v[:, 1])[0, 1], np.corrcoef(v[:, 2], v[:, 3])[0, 1]])
    idx = np.random.default_rng(2).integers(0, 50, (3, 50))
    assert crr.paired_r(v, idx)[1] == pytest.approx(crr.paired_r(v[idx[1]]))


def test_compare_finds_shared_error_and_is_silent_without_it():
    rng = np.random.default_rng(5)
    true, shared = rng.normal(size=(2, 400))
    noise = rng.normal(size=(4, 400))
    refit = [true + noise[0], true + noise[1]]
    inflated = crr.compare(np.stack([true + shared + noise[2], true + shared + noise[3], *refit], axis=1))
    assert inflated["change"] < -0.1 and crr.moved(inflated) == "down"
    same = crr.compare(np.stack([*refit, *refit], axis=1))
    assert same["change"] == 0 and crr.moved(same) == "no"
    assert crr.moved(crr.compare(np.zeros((5, 4)))) == "no data"


@pytest.mark.parametrize(
    ("a", "b", "want"),
    [
        ((-0.2, -0.3, -0.1), (-0.1, -0.2, -0.01), "moved down"),
        ((0.2, 0.1, 0.3), (0.05, 0.01, 0.1), "moved up"),
        ((0.01, -0.1, 0.1), (-0.049, -0.06, -0.01), "did not move"),
        ((-0.2, -0.3, -0.1), (-0.2, -0.5, 0.1), "unclear"),
        ((-0.2, -0.3, -0.1), (0.2, 0.1, 0.3), "unclear"),
        ((float("nan"),) * 3, (0.2, 0.1, 0.3), "no data"),
    ],
)
def test_verdict_needs_both_test_seasons(a, b, want):
    rows = [dict(zip(("change", "change_lo", "change_hi"), x, strict=True)) for x in (a, b)]
    assert crr.verdict(*rows) == want


def test_rapm_fit_is_the_package_fit():
    from sportsdataverse.nba.nba_rapm import nba_rapm

    poss = _possessions(spread=0.05)
    mine = crr.fit_rapm(poss, "00").ratings().sort("player_id")
    pkg = pl.DataFrame(nba_rapm(poss, league_id="00")).sort("player_id")
    assert mine["o_rapm"].to_numpy() == pytest.approx(pkg["o_rapm"].to_numpy())
    assert mine["d_rapm"].to_numpy() == pytest.approx(pkg["d_rapm"].to_numpy())


def test_once_rapm_adds_the_mean_residual_on_court():
    fit = crr.fit_rapm(_possessions(8), "00")
    rows = np.arange(len(fit.y)) < 200
    pid = fit.pids[0]
    on = (fit.X[rows][:, 0].toarray().ravel() if hasattr(fit.X, "toarray") else fit.X[rows][:, 0]) > 0
    want = fit.ratings()["o_rapm"][0] + 100 * fit.resid[rows][on].mean()
    got = crr.once_rapm(fit, rows).filter(pl.col("player_id") == pid)["o_rapm"][0]
    assert got == pytest.approx(want)


def test_talent_is_the_shrunk_make_rate_over_the_table():
    shots = pl.DataFrame({"player_id": [1, 1, 1, 2], "cell": ["a", "a", "b", "b"], "made": [1.0, 0.0, 1.0, 0.0]})
    table = pl.DataFrame({"cell": ["a", "b"], "p": [0.5, 0.25]})
    out = dict(crr.talent(shots, table, k=10).select("player_id", "v").iter_rows())
    assert out == pytest.approx({1: (0.5 - 0.5 + 0.75) / 13, 2: -0.25 / 11})


def test_shot_season_finds_planted_skill_and_no_placebo_skill():
    rng = np.random.default_rng(7)
    n = 60_000
    player, game = rng.integers(0, 150, n), rng.integers(0, 200, n)
    skill = rng.normal(0, 0.08, 150)
    shots = pl.DataFrame(
        {
            "game_id": game, "player_id": player, "cell": rng.choice(["a", "b"], n),
            "made": rng.random(n) < 0.45 + skill[player],
        }
    )  # fmt: skip
    s = crr.summarize(crr.shot_season(shots, "nba", "NBA Stats", 2019), n_boot=50)
    r = dict(s.select("metric", "r_refit").iter_rows())
    assert r["shooter"] > 0.6 and abs(r["placebo_shooter"]) < 0.25


def test_war_halves_do_not_depend_on_how_many_games_a_team_drew():
    """Eight games in one half and four in the other, otherwise alike: the same WAR."""
    points = pl.col("points").round().clip(0)
    one = _possessions(1).with_columns(points, points.alias("ftm"), fg2m=pl.lit(0), fg3m=pl.lit(0))
    games = [one.with_columns(pl.lit(f"00219{g:05d}").alias("game_id")) for g in range(12)]
    poss = pl.concat(games)
    d = crr.ProData("nba", 2019, poss, pl.DataFrame(), pl.DataFrame(), pl.DataFrame())
    parts = [pl.concat(games[:8]), pl.concat(games[8:])]
    rating = pl.DataFrame(
        {"player_id": range(28), "v": np.linspace(-3, 3, 28)}, schema_overrides={"player_id": pl.Int64}
    )
    a, b = crr._war_halves(d, parts, [rating, rating], boot=False)
    j = a.join(b, on="player_id", suffix="_b")
    assert j.height > 10 and j["v"].to_numpy() == pytest.approx(j["v_b"].to_numpy())


def test_stint_residuals_are_the_raw_rate_when_every_rating_is_zero():
    ids = [f"p{i}" for i in range(10)]
    st = pl.DataFrame(
        {
            "off_ids": [ids[:5], ids[5:]],
            "def_ids": [ids[5:], ids[:5]],
            "is_home_offense": [True, False],
            "pts": [12, 9],
            "n_poss": [10, 10],
        }
    )
    flat = pl.DataFrame({"player_id": ids, "orapm": [0.0] * 10, "drapm": [0.0] * 10})
    out = crr._stint_resid(st, flat, {"intercept": 100.0, "hca": 2.0}).sort("player_id")
    assert out["y_o"].to_list() == [120.0] * 5 + [90.0] * 5
    assert out["e_o"].to_list() == [18.0] * 5 + [-8.0] * 5  # 120 - 100 - 2 and 90 - 100 + 2
    assert out["e_d"].to_list() == [-8.0] * 5 + [18.0] * 5


def test_test_seasons_are_scored_together_and_once(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(crr, "RESULTS", tmp_path)
    monkeypatch.setattr(crr, "run", lambda *a, **k: calls.append(a[1]))

    def go(*seasons: str, score: bool = True) -> None:
        extra = ["--score"] if score else []
        crr.main(["run", "--league", "mbb", "--seasons", *seasons, "--data", ".", "--out", str(tmp_path), *extra])

    with pytest.raises(SystemExit, match="pass --score"):
        go("2025", "2026", score=False)
    for alone in (["2025"], ["2024", "2025", "2026"]):
        with pytest.raises(SystemExit, match="together and alone"):
            go(*alone)
    go("2025", "2026")
    assert calls == [[2025, 2026]] and list(json.loads((tmp_path / "scored.json").read_text())) == ["mbb"]
    with pytest.raises(SystemExit, match="scored once"):
        go("2025", "2026")
    go("2023", score=False)
    assert calls[-1] == [2023]
