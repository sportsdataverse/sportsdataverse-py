"""``tools/check_refit_reliability.py``: hand-worked numbers, planted answers and the committed results."""

from __future__ import annotations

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


def test_once_rapm_adds_the_mean_residual_on_each_side():
    poss = _possessions(8)
    fit = crr.fit_rapm(poss, "00")
    rows = np.arange(len(fit.y)) < 200
    pid = fit.pids[0]
    got = crr.once_rapm(fit, rows).filter(pl.col("player_id") == pid)
    season = fit.ratings().filter(pl.col("player_id") == pid)
    for cols, name, sign in ((crr.OFF, "o_rapm", 1), (crr.DEF, "d_rapm", -1)):
        on = rows & poss.select(pl.any_horizontal(pl.col(cols) == pid)).to_series().to_numpy()
        # points above the fit help the scorer and count against the defender, whose rating is points saved
        assert got[name][0] == pytest.approx(season[name][0] + sign * 100 * fit.resid[on].mean())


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
            "game_id": game, "game_date": "2019-01-01", "player_id": player, "cell": rng.choice(["a", "b"], n),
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


def _pro(poss: pl.DataFrame, seed: int = 0) -> crr.ProData:
    """The season around ``poss``: box lines for everyone who played, team lines that add up, player facts."""
    rng = np.random.default_rng(seed)
    played = [
        poss.select("game_id", pl.col(f"{side}_team_id").alias("team_id"), pl.concat_list(cols).alias("player_id"))
        for side, cols in (("offense", crr.OFF), ("defense", crr.DEF))
    ]
    players = pl.concat(played).explode("player_id", empty_as_null=False).group_by("game_id", "team_id", "player_id")
    players = players.len("min").sort("game_id", "team_id", "player_id").with_columns(pl.col("min").cast(pl.Float64))
    stats = ["pts", "fg3m", "fga", "fta", "ast", "oreb", "dreb", "stl", "blk", "tov", "pf"]
    skill = np.random.default_rng(99).uniform(1, 6, (28, len(stats)))
    lines = rng.poisson(skill[players["player_id"].to_numpy()]).astype(float)
    players = players.with_columns(pl.Series(s, lines[:, i]) for i, s in enumerate(stats))
    teams = players.group_by("game_id", "team_id").agg(pl.col("min", *stats).sum())
    bio = pl.DataFrame(
        {"player_id": range(28), "height_in": [78.0] * 28, "position_num": [3.0] * 28, "age": [27.0] * 28}
    )
    return crr.ProData("nba", 2019, poss, players, teams, bio.with_columns(pl.col("player_id").cast(pl.Int64)))


def _season(seed: int, change: bool) -> crr.ProData:
    """One season; ``change`` rewrites every score and box line of half 1's games and nothing else."""
    base = _possessions(40, seed, spread=0.05)
    second = pl.col("game_id").is_in(
        [g for g, h in crr.alternate(base["game_id"].unique().sort().to_list()).items() if h]
    )
    points = pl.col("points").round().clip(0)
    if change:
        points = pl.when(second).then((3 - points).clip(0)).otherwise(points).alias("points")
    made = (pl.col("points") >= 2).cast(pl.Int64)
    lost = (pl.col("points") == 0).cast(pl.Int64)  # a possession without points is a turnover
    poss = base.with_columns(points, pl.lit("2019-01-01").alias("game_date")).with_columns(
        fg2a=1 - lost, tov=lost, fg2m=made, ftm=pl.col("points") - 2 * made, fta=pl.col("points") - 2 * made
    )
    poss = poss.with_columns(pl.lit(0).alias(c) for c in ("fg3a", "fg3m", "oreb", "dreb"))
    d = _pro(poss)
    for name in ("players", "teams") if change else ():
        f = getattr(d, name)
        num = [c for c in f.columns if c not in ("game_id", "team_id", "player_id", "min")]
        setattr(
            d, name, f.with_columns(pl.when(second).then(pl.col(c) * 2 + 1).otherwise(pl.col(c)).alias(c) for c in num)
        )
    return d


def _moves(a: pl.DataFrame, b: pl.DataFrame) -> pl.DataFrame:
    """Largest change of each column of each metric between two fits of the same players."""
    cols = ["once_0", "refit_0", "refit_1"]
    j = a.join(b, on=["player_id", "metric", "part"], suffix="_b", validate="1:1")
    assert j.height == a.height == b.height
    return j.group_by("metric").agg((pl.col(c) - pl.col(f"{c}_b")).abs().max() for c in cols)


def test_a_refit_never_sees_the_other_half(monkeypatch):
    """Rewriting half 1, in this season and the one before, moves every metric but half 0's own refit."""
    from sportsdataverse.nba.nba_box_prior import BOX_PRIOR_FEATURES, BOX_PRIOR_FOLDS, BoxPriorModel

    k = (BOX_PRIOR_FOLDS, len(BOX_PRIOR_FEATURES))
    model = BoxPriorModel(
        feature_names=BOX_PRIOR_FEATURES, season=2019, train_seasons=[2018], o_coef=np.full(k, 0.1),
        o_intercept=np.zeros(BOX_PRIOR_FOLDS), d_coef=np.full(k, 0.1), d_intercept=np.zeros(BOX_PRIOR_FOLDS),
    )  # fmt: skip
    monkeypatch.setattr(crr, "_box_model", lambda *a: model)
    monkeypatch.setattr(crr, "N_WAR_BOOT", 20)
    war, real = [], crr._war_halves
    monkeypatch.setattr(crr, "_war_halves", lambda *a, **k: war.append(real(*a, **k)) or war[-1])
    fits = []
    for change in (False, True):
        prev = crr.prior_spm(_season(1, change), None)
        fits.append(crr.pro_season(_season(2, change), prev, Path(".")))
    moves = {r[0]: r[1:] for r in _moves(*fits).iter_rows()}
    # the placebo shuffles points across the whole season, so it is not a refit of real data
    assert set(moves) - {"placebo_rapm"} == {"rapm", "net_on", "spm", "adj_rapm", "reml_rapm", "factor", "war"}
    for metric in sorted(set(moves) - {"placebo_rapm"}):
        once, refit_0, refit_1 = moves[metric]
        assert refit_0 < 1e-9, f"{metric}: half 0's refit moved by {refit_0}"
        assert refit_1 > 1e-3, f"{metric}: half 1 did not change, so this test proves nothing"
        assert (once < 1e-9) == (metric == "net_on"), f"{metric}: the shared fit should move with half 1"
    rows = fits[0].filter(pl.col("metric") == "war")
    for pair, name in ((war[0], "se_once"), (war[1], "se")):  # a 90% range is 2 x 1.645 standard errors wide
        for h in (0, 1):
            w = pair[h].with_columns(pl.col("player_id").cast(pl.Utf8))
            j = rows.join(w, on="player_id", validate="1:1")
            assert j.height == rows.height
            assert (j["war_hi"] - j["war_lo"]).to_numpy() == pytest.approx(
                3.2897 * j[f"{name}_{h}"].to_numpy(), rel=1e-4
            )


def test_a_college_refit_never_sees_the_other_half():
    slots = {f"{s}_player_{i}": f"{h}_{i}_id" for s, h in (("off", "home"), ("def", "away")) for i in range(1, 6)}
    base = _possessions(40, 3, spread=0.05).select(
        pl.col("game_id").str.slice(5).cast(pl.Int64).alias("contest_id"),
        pl.col("offense_team_id").cast(pl.Utf8).alias("home"), pl.col("defense_team_id").cast(pl.Utf8).alias("away"),
        pl.col("offense_team_id").cast(pl.Utf8).alias("poss_team"), pl.col("points").round().clip(0).cast(pl.Int64).alias("pts"),
        *[pl.col(a).cast(pl.Utf8).alias(b) for a, b in slots.items()],
    )  # fmt: skip
    half = crr.alternate(base["contest_id"].unique().sort().to_list())
    second = pl.col("contest_id").is_in([g for g, h in half.items() if h == 1])
    changed = base.with_columns(pl.when(second).then(3 - pl.col("pts")).otherwise(pl.col("pts")).alias("pts"))
    fits = [crr.college_season(f, "mbb", 2019, placebo=False) for f in (base, changed)]
    moves = {r[0]: r[1:] for r in _moves(*fits).iter_rows()}
    once, refit_0, refit_1 = moves["rapm"]
    assert refit_0 < 1e-9 and refit_1 > 1e-3 and once > 1e-3
    assert moves["net_on"][1] < 1e-9


def test_a_college_defender_loses_the_points_scored_above_the_fit(monkeypatch):
    """Residuals of +3 on offense and +5 on defense: the first helps a rating, the second hurts it."""
    slots = {f"{s}_player_{i}": f"{h}_{i}_id" for s, h in (("off", "home"), ("def", "away")) for i in range(1, 6)}
    base = _possessions(12, 3).select(
        pl.col("game_id").str.slice(5).cast(pl.Int64).alias("contest_id"),
        pl.col("offense_team_id").cast(pl.Utf8).alias("home"), pl.col("defense_team_id").cast(pl.Utf8).alias("away"),
        pl.col("offense_team_id").cast(pl.Utf8).alias("poss_team"), pl.col("points").round().clip(0).cast(pl.Int64).alias("pts"),
        *[pl.col(a).cast(pl.Utf8).alias(b) for a, b in slots.items()],
    )  # fmt: skip
    real, fits = crr._stint_resid, []
    for e_o, e_d in ((0.0, 0.0), (3.0, 5.0)):
        monkeypatch.setattr(
            crr, "_stint_resid", lambda *a, o=e_o, d=e_d: real(*a).with_columns(e_o=pl.lit(o), e_d=pl.lit(d))
        )
        fits.append(crr.college_season(base, "mbb", 2019, placebo=False).filter(pl.col("metric") == "rapm"))
    j = fits[1].join(fits[0], on=["player_id", "part"], suffix="_b", validate="1:1")
    for part, want in (("off", 3), ("def", -5), ("total", -2)):
        g = j.filter(pl.col("part") == part)
        assert g.height and (g["once_0"] - g["once_0_b"]).to_numpy() == pytest.approx(want)


def test_a_shooters_refit_never_sees_the_other_half():
    rng = np.random.default_rng(4)
    n = 4000
    shots = pl.DataFrame(
        {
            "game_id": rng.integers(0, 40, n), "game_date": "2019-01-01", "player_id": rng.integers(0, 20, n),
            "cell": rng.choice(["a", "b"], n), "made": rng.random(n) < 0.5,
        }
    )  # fmt: skip
    changed = shots.with_columns(pl.when(pl.col("game_id") % 2 == 1).then(True).otherwise(pl.col("made")).alias("made"))
    fits = [crr.shot_season(s, "nba", "NBA Stats", 2019) for s in (shots, changed)]
    once, refit_0, refit_1 = {r[0]: r[1:] for r in _moves(*fits).iter_rows()}["shooter"]
    assert refit_0 < 1e-12 and once > 1e-3 and refit_1 > 1e-3


def test_a_part_is_counted_on_its_own_side_and_the_minimum_on_both():
    df = pl.DataFrame({"player_id": ["1"] * 3, "part": ["off", "d_efg", "total"]})
    n = pl.DataFrame({"player_id": ["1"], "o_0": [10.0], "o_1": [20.0], "d_0": [3.0], "d_1": [4.0]})
    out = crr._tag(df, n, "nba", "NBA Stats", 2019, None)
    assert out.select("n_0", "n_1", "poss_0", "poss_1").rows() == [(10, 20, 13, 24), (3, 4, 13, 24), (13, 24, 13, 24)]


def test_shots_are_regular_season_and_unlocated_ones_get_their_own_cell(tmp_path):
    espn = tmp_path / "hoopR-dev/hoopR-nba-data/nba"
    for folder in ("shots", "schedules"):
        (espn / folder / "parquet").mkdir(parents=True)
    pl.DataFrame(
        {
            "game_id": [1, 1, 2], "athlete_id_1": [7, 7, 7], "type_text": ["Jump Shot", "Free Throw - 1 of 2", "Dunk Shot"],
            "coordinate_x_raw": [25, 25, 25], "coordinate_y_raw": [10, 10, 1], "scoring_play": [True, True, False],
        }
    ).write_parquet(espn / "shots/parquet/shots_2019.parquet")  # fmt: skip
    sched = pl.DataFrame({"game_id": [1, 2], "season_type": [2, 3], "game_date": ["2019-01-02", "2019-05-02"]})
    sched.write_parquet(espn / "schedules/parquet/nba_schedule_2019.parquet")
    s = crr.load_shots(tmp_path, "nba", "ESPN", 2019)
    assert s.select("game_id", "game_date").rows() == [(1, "2019-01-02")]  # no free throw, no playoff game

    stats = tmp_path / "hoopR-dev/hoopR-nba-stats-data/nba_stats"
    for folder in ("shots", "player_game_logs"):
        (stats / folder / "parquet").mkdir(parents=True)
    logs = pl.DataFrame({"game_id": ["0020900001"], "game_date": ["2009-11-01"]})
    for y in (2010, 2019):
        pl.DataFrame(
            {
                "game_id": ["0020900001", "0020900001", "0040900001"], "person_id": [1, 1, 1], "shot_value": [2, 2, 2],
                "shot_distance": [0, 0, 0], "x_legacy": [0, 5, 0], "y_legacy": [0, 5, 0], "shot_result": ["Made"] * 3,
            }
        ).write_parquet(stats / f"shots/parquet/shots_{y}.parquet")  # fmt: skip
        logs.write_parquet(stats / f"player_game_logs/parquet/player_game_logs_{y}.parquet")
    assert crr.load_shots(tmp_path, "nba", "NBA Stats", 2010)["cell"].to_list() == ["2|unlocated", "2|0"]
    assert crr.load_shots(tmp_path, "nba", "NBA Stats", 2019)["cell"].to_list() == ["2|0", "2|0"]


def test_an_early_college_miss_takes_its_value_from_the_shot_type(tmp_path):
    folder = tmp_path / "hoopR-dev/hoopR-mbb-data/mbb/shots/parquet"
    folder.mkdir(parents=True)
    pl.DataFrame(
        {
            "game_id": [1] * 5, "athlete_id_1": [7] * 5, "scoring_play": [True, False, False, False, True],
            "type_text": ["JumpShot", "JumpShot", "Three Point Jump Shot", "End Game", "MadeFreeThrow"],
            "score_value": [2, 0, 0, 0, 1],
        }
    ).write_parquet(folder / "shots_2010.parquet")  # fmt: skip
    s = crr.load_shots(tmp_path, "mbb", "ESPN", 2010)
    assert s.select("cell", "made").rows() == [("jump|2", True), ("jump|2", False), ("jump|3", False)]


def _players(season: int = 2019, n: int = 200) -> pl.DataFrame:
    v = np.random.default_rng(season).normal(size=(n, 4))
    return pl.DataFrame(v, schema=["once_0", "once_1", "refit_0", "refit_1"], orient="row").with_columns(
        player_id=pl.Series(range(n)).cast(pl.Utf8), metric=pl.lit("rapm"), part=pl.lit("total"), league=pl.lit("mbb"),
        provider=pl.lit("NCAA"), season=pl.lit(season, pl.Int64), split=pl.lit("alternate"),
        n_0=pl.lit(900.0), n_1=pl.lit(900.0), poss_0=pl.lit(900.0), poss_1=pl.lit(900.0),
    )  # fmt: skip


def test_every_cell_of_the_grid_has_a_number_or_a_reason():
    s = crr.fill_grid(crr.summarize(_players(), n_boot=20))
    assert s["status"].null_count() == 0 and s["era"].null_count() == 0
    assert s.filter(pl.col("status") == "tested").height == 1
    assert s.select(crr.KEYS).is_duplicated().sum() == 0

    def why(*key: object) -> str:
        league, provider, season, metric = key
        return s.filter(
            (pl.col("league") == league) & (pl.col("provider") == provider)
            & (pl.col("season") == season) & (pl.col("metric") == metric)
        )["status"][0]  # fmt: skip

    assert why("nba", "NBA Stats", 1997, "war").startswith("no data")
    assert why("nba", "ESPN", 2019, "rapm") == "no data: ESPN files carry no lineups"
    assert why("mbb", "NCAA", 2010, "rapm").startswith("no data: no possessions before 2010")
    assert why("wbb", "NCAA", 2018, "shooter") == "no data: NCAA shots start in 2019"
    assert why("mbb", "ESPN", 2004, "shooter") == "no data: no ESPN shot file for this season"
    assert why("nba", "NBA Stats", 2018, "rapm") == "not tested: not fitted"
    assert why("nba", "NBA Stats", 2026, "rapm") == "not tested: not scored yet"
    v = crr.verdicts(s)
    assert v["verdict"].null_count() == 0
    with pytest.raises(ValueError, match="grid lacks"):
        crr.fill_grid(crr.summarize(_players().with_columns(metric=pl.lit("typo")), n_boot=20))


def test_a_player_needs_the_minimum_in_both_halves():
    p = _players().with_columns(poss_1=pl.when(pl.int_range(pl.len()) < 60).then(549.0).otherwise(550.0))
    s = crr.summarize(p, n_boot=5)
    assert s.select("players", "players_all").row(0) == (140, 200)
    v = p[60:].select("refit_0", "refit_1").to_numpy()
    assert s["r_refit"][0] == pytest.approx(np.corrcoef(v.T)[0, 1])


def test_curves_use_the_refit_and_the_smaller_half():
    n = 600
    rng = np.random.default_rng(3)
    size = np.linspace(100, 1000, n)
    v = rng.normal(size=n)
    p = _players(n=n).with_columns(
        refit_0=pl.Series(v), refit_1=pl.Series(v), n_0=pl.Series(size), n_1=pl.Series(3 * size)
    )
    c = crr.curves(p)
    pts = [tuple(map(float, x.split(":"))) for x in c["curve"][0].split(";")]
    assert [r for _, r, _ in pts] == pytest.approx([1.0] * 12)  # the refit halves are equal; the once halves are noise
    assert pts[0][0] < 200 and 900 < pts[-1][0] <= 1000  # the smaller half, not the larger (300 to 3,000)


def test_war_coverage_by_hand():
    """Halves 2 apart with standard errors 1 and 1: z is 1.41, inside 1.645. At 3 apart, z is 2.12, outside."""
    n = 40
    p = _players(n=n).with_columns(
        metric=pl.lit("war"), league=pl.lit("nba"), poss_0=pl.lit(1600.0), poss_1=pl.lit(1600.0),
        refit_0=pl.lit(0.0), refit_1=pl.when(pl.int_range(pl.len()) < 10).then(3.0).otherwise(2.0),
        once_0=pl.lit(0.0), once_1=pl.lit(0.5), se_0=pl.lit(1.0), se_1=pl.lit(1.0),
        se_once_0=pl.lit(1.0), se_once_1=pl.lit(1.0),
    )  # fmt: skip
    w = crr.war_coverage(p, n_boot=50).row(0, named=True)
    assert (w["refit_coverage"], w["fixed_rating_coverage"], w["players"]) == (0.75, 1.0, n)
    assert w["refit_z_sd"] > 0 == pytest.approx(w["fixed_rating_z_sd"])


def test_prior_checks_find_games_shared_through_the_prior():
    """Next season's half ``h`` carries last season's half ``h`` noise; plain RAPM carries none."""
    rng = np.random.default_rng(8)
    n = 4000
    skill = rng.normal(size=n)
    noise = rng.normal(size=(2, n))
    frames = []
    for season, carried in ((2018, 0.0), (2019, 1.0)):
        for metric in ("adj_rapm", "rapm"):
            half = [skill + noise[h] * (carried if season == 2019 else 1.0) * (metric == "adj_rapm") for h in (0, 1)]
            v = {f"{k}_{h}": pl.Series(half[h] + rng.normal(size=n)) for k in ("once", "refit") for h in (0, 1)}
            frames.append(
                _players(season, n).with_columns(
                    metric=pl.lit(metric), league=pl.lit("nba"), poss_0=pl.lit(1600.0), poss_1=pl.lit(1600.0), **v
                )
            )
    out = crr.prior_checks(pl.concat(frames))
    assert out["status"].to_list() == ["no data for year over year: no adjusted RAPM the season before", "tested"]
    r = out.row(1, named=True)
    assert r["adj_rapm_same_half"] > r["adj_rapm_other_half"] + 0.2
    assert r["rapm_same_half"] == pytest.approx(r["rapm_other_half"], abs=0.05)
    assert r["full_prior"] == pytest.approx(r["half_prior"], abs=0.05)


def test_a_random_split_is_a_point_and_carries_no_range_or_flag():
    s = crr.summarize(_players().with_columns(split=pl.lit("random 1")), n_boot=50)
    assert s.select("moved", "change_lo", "change_hi", "refit_lo", "refit_hi").row(0) == (None,) * 5
    m = crr.main_split(crr.fill_grid(pl.concat([s, crr.summarize(_players(), n_boot=5)], how="diagonal_relaxed")))
    row = m.filter(pl.col("status") == "tested")
    assert row.select("random_splits", "random_lo", "random_hi").row(0) == (1, s["change"][0], s["change"][0])
    assert s["r_refit_full"][0] == pytest.approx(2 * s["r_refit"][0] / (1 + s["r_refit"][0]))


def test_minimums_compare_like_with_like():
    row = {"league": "nba", "provider": "NBA Stats", "era": "e", "span": "test"}
    curve = pl.DataFrame(
        [
            row | {"metric": "rapm", "part": "total", "half_signal_n": 3100.0, "curve": "1000:0.3:50;2000:0.4:50"},
            row | {"metric": "factor", "part": "o_efg", "half_signal_n": 200.0, "curve": "100:0.4:50;300:0.6:50"},
            row | {"metric": "factor", "part": "o_tov", "half_signal_n": float("inf"), "curve": ""},
            row | {"metric": "shooter", "part": "total", "half_signal_n": 100.0, "curve": "50:0.6:50"},
        ]
    )
    m = crr.minimums(curve)
    assert m.select("minimum", "half_signal", "r_at_minimum").rows() == [
        (3100.0, 3100.0, 0.5), (400.0, 400.0, 0.5), (400.0, float("inf"), 0.0)
    ]  # fmt: skip
    assert m.select("largest_n", "observed_n").rows() == [(2000, None), (600, 400), (None, None)]
    assert crr.first_half([(50, 0.6), (80, 0.4)]) == 50


def test_checks_flag_a_live_placebo_and_a_narrow_range():
    s = pl.DataFrame(
        {
            "league": "nba", "provider": "NBA Stats", "metric": "placebo_rapm", "part": ["off", "def"], "era": "e",
            "split": "alternate", "status": "tested", "r_refit": [0.05, -0.2],
        }
    )  # fmt: skip
    war = pl.DataFrame(
        {"league": ["nba"] * 2 + ["wnba"] * 2, "season": [2025, 2026] * 2, "refit_coverage": [0.5, 0.6, 0.9, 0.8]}
    )
    assert crr.checks(s, war)["result"].to_list() == ["pass", "fail", "too narrow", "unclear"]


def test_a_player_file_from_other_code_is_refused(tmp_path):
    f = tmp_path / "nba_ratings_2019.parquet"
    crr._cached(f, lambda: pl.DataFrame({"a": [1]}))
    crr._cached(f, lambda: pytest.fail("built twice"))
    pl.DataFrame({"a": [1]}).write_parquet(f, metadata={"code": "older"})
    with pytest.raises(SystemExit, match="other code"):
        crr._cached(f, lambda: pl.DataFrame({"a": [2]}))
    assert crr.code_id("ratings") != crr.code_id("shots")


def test_test_seasons_are_scored_together_and_once(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(crr, "RESULTS", tmp_path)
    monkeypatch.setattr(crr, "_committed", lambda league: "abc")
    monkeypatch.setattr(crr, "run", lambda *a, **k: calls.append(a[1]))

    def go(*seasons: str, score: bool = True, out: str = "x") -> None:
        extra = ["--score"] if score else []
        crr.main(["run", "--league", "mbb", "--seasons", *seasons, "--data", ".", "--out", out, *extra])

    with pytest.raises(SystemExit, match="pass --score"):
        go("2025", "2026", score=False)
    for alone in (["2025"], ["2024", "2025", "2026"]):
        with pytest.raises(SystemExit, match="together and alone"):
            go(*alone)

    def crash(*a: object, **k: object) -> None:
        raise FileNotFoundError("no input")

    with monkeypatch.context() as m, pytest.raises(FileNotFoundError):
        m.setattr(crr, "run", crash)
        go("2025", "2026")
    assert not crr._finished("mbb")
    with pytest.raises(SystemExit, match="other code or another --out"):
        go("2025", "2026", out="elsewhere")
    go("2025", "2026")  # a crash can be finished, on the same code and folder
    assert calls == [[2025, 2026]] and crr._finished("mbb")
    with pytest.raises(SystemExit, match="scored once"):
        go("2025", "2026")
    go("2023", score=False)
    assert calls[-1] == [2023]


def test_scoring_needs_the_earlier_results_committed(tmp_path, monkeypatch):
    monkeypatch.setattr(crr, "RESULTS", tmp_path)
    with pytest.raises(SystemExit, match="commit the tool and the results"):
        crr.start_scoring("mbb", tmp_path)
    assert not list(tmp_path.glob("scored_*"))


@pytest.mark.skipif(not (crr.RESULTS / "summary.csv").exists(), reason="no committed results")
def test_the_committed_results_are_complete_and_their_verdicts_follow():
    s = pl.read_csv(crr.RESULTS / "summary.csv", infer_schema_length=None)
    key = [k for k in crr.KEYS if k != "split"]
    grid = crr.fill_grid(crr.summarize(_players(), n_boot=2)).select(key)
    assert s.height == grid.height and s.join(grid, on=key, how="anti").is_empty()
    assert s["status"].null_count() == 0
    tested = s.filter(pl.col("status") == "tested")
    assert tested.select("r_once", "r_refit", "change", "moved", "players").null_count().sum_horizontal().item() == 0
    assert not tested["r_refit"].is_nan().any()

    v = pl.read_csv(crr.RESULTS / "verdicts.csv", infer_schema_length=None)
    assert v["verdict"].null_count() == 0
    for row in v.iter_rows(named=True):
        a, b = ({c: row[f"{c}_{y}"] for c in ("change", "change_lo", "change_hi")} for y in crr.TEST_SEASONS)
        if row["verdict"].startswith(("no data", "not tested")):  # these say why there is no verdict
            continue
        assert row["verdict"] == crr.verdict(a, b), row
        cell = s.filter(
            (pl.col("league") == row["league"]) & (pl.col("provider") == row["provider"])
            & (pl.col("metric") == row["metric"]) & (pl.col("part") == row["part"])
        )  # fmt: skip
        for y, want in zip(crr.TEST_SEASONS, (a, b), strict=True):
            assert cell.filter(pl.col("season") == y).select(*want).row(0, named=True) == want
        early = cell.filter((pl.col("season") < crr.TEST_SEASONS[0]) & (pl.col("status") == "tested"))["moved"]
        assert [(early == m).sum() for m in ("up", "down")] == [row["early_moved_up"], row["early_moved_down"]]
