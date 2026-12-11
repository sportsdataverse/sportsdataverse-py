"""Offline checks on ``tools/models/nfl_prediction/fit_pregame.py``: lineage, leakage and the fit itself."""

import importlib.util
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nfl.nfl_prediction_constants import get_constants

SCRIPT = Path(__file__).resolve().parents[2] / "tools" / "models" / "nfl_prediction" / "fit_pregame.py"


@pytest.fixture(scope="module")
def fp():
    spec = importlib.util.spec_from_file_location("fit_pregame", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_reproduces_nfl_constants_from_committed_fixtures(fp):
    """The script re-derives every NFL_CONSTANTS['modern'] value (the fit whose script was lost)."""
    lost = fp.reproduce_lost_fit()
    cfg = get_constants("modern")
    # the whole mapping, so a dropped constant fails too
    keys = {"hfa", "margin_sd", "points_per_net", "avg_total", "total_scale"}
    assert set(lost) == keys
    assert {k: round(v, 4) for k, v in lost.items()} == {k: getattr(cfg, k) for k in keys}


def test_constants_match_the_committed_fit(fp):
    """The shipped constants are the ones pregame_constants.json (from `run`) records, sha256 included.

    The json pins the script's hash too, so any byte change to fit_pregame.py (a reformat included) fails here until
    `run` is repeated: the committed constants always come from the committed code.
    """
    import hashlib
    import json

    from sportsdataverse.nfl.nfl_prediction_constants import NFL_SUMMARY_PREDICTION

    path = SCRIPT.with_name("pregame_constants.json")
    text = path.read_bytes()
    assert hashlib.sha256(text).hexdigest() == path.with_name(path.name + ".sha256").read_text().split()[0]
    fit = json.loads(text)
    s = fit["summaries"]["constants"]
    assert NFL_SUMMARY_PREDICTION == {
        "slope_by_games": s["slope_by_games"],
        "hfa_points": s["hfa"],
        "win_prob_sd": s["win_prob_sd"],
    }
    assert fit["gates"]["failed"] == []
    # the json is this script's output: same code, gates, buckets (the script hash survives a squash merge; HEAD not)
    assert not fit["provenance"]["script_modified_vs_head"]
    assert fit["provenance"]["script_sha256_12"] == fp.CODE_TAG
    assert fit["gates"]["limits"] == {k: list(v) for k, v in fp.GATES.items()}
    assert fit["game_buckets"] == [list(b) for b in fp.GAME_BUCKETS]
    assert fp.MIN_PRIOR_GAMES == fp.GAME_BUCKETS[0][0] == 4
    cfg = get_constants("modern")
    assert {k: getattr(cfg, k) for k in fit["lost_2023_fit_reproduced"]} == fit["lost_2023_fit_reproduced"]


def test_fit_constants_recovers_known_coefficients(fp):
    rng = np.random.default_rng(0)
    n = 40000  # HFA standard error about 0.1
    diff, home = rng.normal(0, 0.15, n), rng.integers(0, 2, n).astype(float)
    margin = 22.0 * diff + 2.5 * home + rng.normal(0, 13.0, n)
    c = fp.fit_constants(pl.DataFrame({"diff": diff, "home": home, "margin": margin}), totals=False, buckets=False)
    assert c["points_per_net"] == pytest.approx(22.0, abs=1.5)
    assert c["hfa"] == pytest.approx(2.5, abs=0.6)
    assert c["margin_sd"] == pytest.approx(13.0, abs=0.4)
    # the margin's noise is normal here, so the ML probit scale of the winners is that same SD
    assert c["win_prob_sd"] == pytest.approx(13.0, abs=1.0)


def test_probit_scale_is_the_winners_ml_scale_not_the_residual_sd(fp):
    """Winners drawn from Phi(mu / 8) with a fat, non-normal margin: the ML scale finds 8, the residual SD does not."""
    rng = np.random.default_rng(5)
    n = 40000
    mu = rng.normal(0, 6, n)
    won = rng.uniform(size=n) < fp.norm.cdf(mu / 8.0)
    margin = np.where(won, 1.0, -1.0) * rng.choice([3.0, 7.0, 10.0, 14.0, 21.0, 35.0], n)
    sd = fp.probit_scale(mu, margin)
    assert sd == pytest.approx(8.0, abs=0.5)
    assert abs(sd - (margin - mu).std()) > 3
    # a tie has no winner and changes nothing
    assert fp.probit_scale(np.append(mu, 5.0), np.append(margin, 0.0)) == sd
    # fit_constants ships that scale (not the residual SD) as win_prob_sd
    c = fp.fit_constants(pl.DataFrame({"diff": mu, "home": np.zeros(n), "margin": margin}), totals=False, buckets=False)
    assert abs(c["win_prob_sd"] - c["margin_sd"]) > 3
    with pytest.raises(RuntimeError, match="search bound"):
        fp.probit_scale(mu, np.where(mu > 0, 1.0, -1.0))  # a perfect separator pushes the scale to the floor


@pytest.mark.parametrize("window", [None, 5])
def test_train_seasons_are_strictly_earlier(fp, window):
    for test in range(2011, 2026):
        seasons = fp.train_seasons(test, 2006, window)
        assert seasons and max(seasons) == test - 1 and min(seasons) >= 2006
        if window:
            assert len(seasons) <= window


def _games(seasons):
    rng = np.random.default_rng(1)
    rows = [
        {"season": s, "week": w, "diff": float(rng.normal(0, 0.15)), "home": 1.0}
        for s in seasons
        for w in range(3, 19)
        for _ in range(8)
    ]
    df = pl.DataFrame(rows)
    return df.with_columns(
        margin=20 * pl.col("diff") + 2.0 + pl.Series(rng.normal(0, 13, df.height)),
        spread_line=pl.lit(None, dtype=pl.Float64),
    )


def test_walk_forward_never_sees_the_test_or_later_seasons(fp):
    """Changing a later season's results leaves every earlier season's walk-forward prediction unchanged."""
    df = _games(range(2006, 2013))
    base = fp.walk_forward(df, [2010, 2011], 2006, None, totals=False, buckets=False)
    shocked = df.with_columns(
        margin=pl.when(pl.col("season") >= 2011).then(pl.col("margin") + 50).otherwise(pl.col("margin"))
    )
    again = fp.walk_forward(shocked, [2010, 2011], 2006, None, totals=False, buckets=False)
    a, b = base.filter(pl.col("season") == 2010), again.filter(pl.col("season") == 2010)
    assert np.allclose(a["pred_margin"].to_numpy(), b["pred_margin"].to_numpy())
    # 2011's own results do not move 2011's constants either
    assert base.filter(pl.col("season") == 2011)["hfa"][0] == again.filter(pl.col("season") == 2011)["hfa"][0]
    # and the win-probability scale is fit on training seasons only: the shock flips 2011's winners, not its p_home
    for season in (2010, 2011):
        pa, pb = (f.filter(pl.col("season") == season)["p_home"].to_numpy() for f in (base, again))
        assert np.allclose(pa, pb)


def test_attach_takes_only_ratings_built_before_the_game(fp):
    """A rating with cutoff c is built from weeks < c; a week-w game may use c <= w only, never a later one."""
    games = pl.DataFrame({"game_id": ["g"], "season": [2024], "week": [6], "home_team": ["A"], "away_team": ["B"]})
    ratings = pl.DataFrame(
        {
            "season": [2024] * 6,
            "cutoff": [5, 6, 7, 5, 6, 7],
            "team": ["A", "A", "A", "B", "B", "B"],
            "net": [0.1, 0.2, 99.0, -0.1, -0.2, -99.0],
        }
    )
    out = fp.attach(games, ratings)
    assert out["h_cutoff"][0] == 6 and out["a_cutoff"][0] == 6
    assert out["diff"][0] == pytest.approx(0.4)


def test_calibration_slope_is_one_on_calibrated_probabilities(fp):
    rng = np.random.default_rng(2)
    p = rng.uniform(0.05, 0.95, 20000)
    y = (rng.uniform(size=p.size) < p).astype(float)
    a, b = fp.calibration_slope(y, p)
    assert b == pytest.approx(1.0, abs=0.08) and a == pytest.approx(0.0, abs=0.06)
    # overconfident probabilities (logit doubled) read as a slope of about 0.5: below 1 is overconfident
    z = np.log(p / (1 - p))
    _, b2 = fp.calibration_slope(y, 1 / (1 + np.exp(-2 * z)))
    assert b2 == pytest.approx(0.5, abs=0.05)


def test_attach_refuses_a_rating_on_games_not_yet_played(fp):
    """A rating counting more games than the team had played before the game (an inclusive cutoff) is a leak."""
    games = pl.DataFrame(
        {
            "game_id": ["g"],
            "season": [2024],
            "week": [6],
            "home_team": ["A"],
            "away_team": ["B"],
            "post": [False],
            "home_team_prior_all": [5],
            "away_team_prior_all": [5],
        }
    )
    ratings = pl.DataFrame(
        {"season": [2024, 2024], "cutoff": [6, 6], "team": ["A", "B"], "net": [0.1, 0.0], "n": [5, 6]}
    )
    with pytest.raises(RuntimeError, match="leak"):
        fp.attach(games, ratings)
    with pytest.raises(RuntimeError, match="leak"):  # the home side alone
        fp.attach(games, ratings.with_columns(n=pl.Series([6, 5])))
    assert fp.attach(games, ratings.with_columns(n=pl.lit(5, dtype=pl.Int64)))["k"][0] == 5
    # a playoff game: the spine rating also counts the team's earlier playoff game, which _prior_all includes
    playoff = games.with_columns(
        week=pl.lit(20), post=pl.lit(True), home_team_prior_all=pl.lit(6), away_team_prior_all=pl.lit(6)
    )
    assert fp.attach(playoff, ratings.with_columns(n=pl.lit(6, dtype=pl.Int64)))["k"][0] == 6
    with pytest.raises(RuntimeError, match="leak"):
        fp.attach(playoff, ratings.with_columns(n=pl.lit(7, dtype=pl.Int64)))


def test_attach_skips_a_missing_cutoff_and_other_seasons(fp):
    """No cutoff-6 rating: a week-6 game falls back to cutoff 5, never 7, and never another season's row."""
    games = pl.DataFrame({"game_id": ["g"], "season": [2024], "week": [6], "home_team": ["A"], "away_team": ["B"]})
    ratings = pl.DataFrame(
        {
            "season": [2024, 2024, 2023, 2024, 2024],
            "cutoff": [5, 7, 6, 5, 7],
            "team": ["A", "A", "A", "B", "B"],
            "net": [0.1, 99.0, 50.0, -0.1, -99.0],
            "n": [4, 6, 5, 3, 6],
        }
    )
    out = fp.attach(games, ratings)
    assert out["h_cutoff"][0] == 5 and out["a_cutoff"][0] == 5
    assert out["diff"][0] == pytest.approx(0.2) and out["k"][0] == 3


def test_attach_refuses_mismatched_team_dtypes(fp):
    games = pl.DataFrame({"game_id": ["g"], "season": [2024], "week": [6], "home_team": [1], "away_team": [2]})
    ratings = pl.DataFrame({"season": [2024], "cutoff": [5], "team": ["1"], "net": [0.1]})
    with pytest.raises(TypeError):
        fp.attach(games, ratings)


def test_load_games_keeps_only_games_with_enough_earlier_games_each(fp, monkeypatch):
    """Both teams need MIN_PRIOR_GAMES earlier REG games (2 here); relocated codes map to today's; unplayed games drop."""
    import sportsdataverse.nfl as nfl

    monkeypatch.setattr(fp, "MIN_PRIOR_GAMES", 2)

    rows = [  # (week, game_type, home, away, result)
        (1, "REG", "STL", "A", 3),
        (2, "REG", "STL", "B", 7),
        (2, "REG", "A", "C", -3),
        (3, "REG", "STL", "A", 1),  # kept: 2 and 2
        (3, "REG", "C", "D", 4),  # dropped: C has 1, D has 0
        (4, "REG", "A", "B", None),  # not played
        (20, "POST", "STL", "A", 10),  # kept: playoffs see all REG games
    ]
    sched = pl.DataFrame(
        {
            "game_id": [f"g{i}" for i in range(len(rows))],
            "season": [2006] * len(rows),
            "week": [r[0] for r in rows],
            "game_type": [r[1] for r in rows],
            "home_team": [r[2] for r in rows],
            "away_team": [r[3] for r in rows],
            "location": ["Home"] * len(rows),
            "result": [r[4] for r in rows],
            "total": [40] * len(rows),
            "spread_line": [1.5] * len(rows),
            "total_line": [44.0] * len(rows),
        }
    )
    monkeypatch.setattr(nfl, "load_nfl_schedule", lambda seasons: sched)
    g = fp.load_games([2006]).sort("week")
    assert g["game_id"].to_list() == ["g3", "g6"]
    assert g["home_team"].to_list() == ["LA", "LA"] and g["post"].to_list() == [False, True]
    g6 = g.filter(pl.col("game_id") == "g6")
    assert g6["home_team_prior"][0] == 3 and g6["home_team_prior_all"][0] == 3


def test_summaries_ratings_use_only_earlier_weeks(fp, monkeypatch):
    """Shifting EPA from week D on moves no rating with cutoff <= D, and does move a later one."""
    import sportsdataverse.nfl as nfl

    pbp = pl.read_parquet(fp.FIXTURES / "pbp_2023_sample.parquet").with_columns(
        qtr=pl.lit(1), score_differential=pl.lit(0), down=pl.lit(1), season_type=pl.lit("REG"), location=pl.lit("Home")
    )
    shifted = pbp.with_columns(epa=pl.when(pl.col("week") >= 6).then(pl.col("epa") + 1.0).otherwise(pl.col("epa")))
    monkeypatch.setattr(nfl, "load_nfl_model_pbp", lambda seasons: pbp)
    base = fp.summaries_ratings(2023, [6, 9], check_published=False)
    monkeypatch.setattr(nfl, "load_nfl_model_pbp", lambda seasons: shifted)
    again = fp.summaries_ratings(2023, [6, 9], check_published=False)
    j = base.join(again, on=["cutoff", "team"], suffix="_s")
    early, late = j.filter(pl.col("cutoff") == 6), j.filter(pl.col("cutoff") == 9)
    assert early.height == 32 and np.allclose(early["net"].to_numpy(), early["net_s"].to_numpy())
    assert not np.allclose(late["net"].to_numpy(), late["net_s"].to_numpy())
    assert early["n"].max() <= 5 and late["n"].max() <= 8


def test_bucket_fit_recovers_a_slope_per_games_bucket(fp):
    """One slope per games bucket of the weaker rating, shared HFA, and predict applies each game's own slope."""
    rng = np.random.default_rng(3)
    n = 60000
    k = rng.integers(fp.GAME_BUCKETS[0][0], 17, n)
    labels = [fp.bucket_label(*b) for b in fp.GAME_BUCKETS]
    truth = dict(zip(labels, 10.0 + 6.0 * np.arange(len(labels)), strict=True))
    which = np.select([(k >= lo) & (k <= hi) for lo, hi in fp.GAME_BUCKETS], range(len(labels)))
    slope = np.array(list(truth.values()))[which]
    diff, home = rng.normal(0, 0.3, n), rng.integers(0, 2, n).astype(float)  # slope SE about 0.4
    df = pl.DataFrame({"diff": diff, "home": home, "k": k, "margin": slope * diff + 2.0 * home + rng.normal(0, 13, n)})
    c = fp.fit_constants(df, totals=False, buckets=True)
    for b, v in truth.items():
        assert c["slope_by_games"][b] == pytest.approx(v, abs=1.5), b
    assert c["hfa"] == pytest.approx(2.0, abs=0.4)
    p = fp.predict(df.with_columns(spread_line=pl.lit(None, dtype=pl.Float64)), c)
    expect = np.array([c["slope_by_games"][b] for b in labels])[which]
    assert np.allclose(p["pred_margin"].to_numpy(), expect * diff + c["hfa"] * home)
    assert p["p_market"].null_count() == n


def test_window_rule_keeps_the_default_on_a_tie(fp):
    """The trailing window wins only when its paired log-loss gain is clearly below zero."""
    rng = np.random.default_rng(4)
    n = 4000
    base = pl.DataFrame(
        {
            "game_id": [str(i) for i in range(n)],
            "season": rng.integers(2011, 2026, n),
            "week": rng.integers(3, 19, n),
            "margin": rng.choice([-7.0, 7.0], n),
            "p_home": rng.uniform(0.3, 0.7, n),
        }
    )
    same = base.with_columns(pl.col("p_home") + 0.0)
    assert fp.choose_window({"expanding": base, "trailing5": same})[0] == "expanding"
    y = (base["margin"] > 0).to_numpy()
    sharp = base.with_columns(p_home=pl.Series(np.where(y, 0.8, 0.2)))
    assert fp.choose_window({"expanding": base, "trailing5": sharp})[0] == "trailing5"


@pytest.mark.parametrize(("ci", "expect"), [([-0.003, 0.001], "expanding"), ([-0.003, -0.0005], "trailing5")])
def test_window_rule_reads_the_ci_not_the_point_estimate(fp, monkeypatch, ci, expect):
    """A trailing window better on average (-0.001) but with a CI straddling zero does not replace the default."""
    monkeypatch.setattr(
        fp, "paired_log_loss", lambda a, b: {"games": 1, "dlog_loss": -0.001, "ci95": ci, "ci_below_zero": ci[1] < 0}
    )
    assert fp.choose_window({"expanding": None, "trailing5": None})[0] == expect


def _passing():
    wf = {
        "mae_market": 10.0,
        "mae_hfa_only": 11.0,
        "mae_hfa_only_market_games": 11.0,
        "dmae_vs_hfa_only_ci95": [-1.0, -0.5],
        "cal_slope": 1.0,
    }
    return {
        "constants": {
            "hfa": 2.0,
            "margin_sd": 13.5,
            "win_prob_sd": 12.8,
            "slope_by_games": {"4-5": 18.0, "6-8": 22.0, "9-99": 29.0},
        },
        "window": "expanding",
        "walk_forward": {"expanding": wf},
        "by_games": {"games_4-5": {"cal_slope": 1.1}, "games_9-99": {"cal_slope": 0.9}, "playoffs": {"cal_slope": 2.0}},
    }


@pytest.mark.parametrize(
    ("path", "value", "needle"),
    [
        (("by_games", "games_4-5", "cal_slope"), 0.5, "games_4-5 calibration slope"),
        (("walk_forward", "expanding", "cal_slope"), 1.5, "pooled calibration slope"),
        (("constants", "hfa"), 5.0, "hfa"),
        (("constants", "margin_sd"), 9.0, "margin_sd"),
        (("constants", "win_prob_sd"), 20.0, "win_prob_sd"),
        (("walk_forward", "expanding", "mae_market"), 12.0, "market MAE"),
        (("walk_forward", "expanding", "dmae_vs_hfa_only_ci95"), [-1.0, 0.1], "no better than HFA-only"),
        (("constants", "slope_by_games", "6-8"), -1.0, "non-positive slope"),
    ],
)
def test_check_gates_fails_each_broken_fit(fp, path, value, needle):
    """Each gate fails on its own broken input; playoffs are reported, never gated."""
    assert fp.check_gates(_passing()) == []
    r = _passing()
    node = r
    for key in path[:-1]:
        node = node[key]
    node[path[-1]] = value
    fails = fp.check_gates(r)
    assert len(fails) == 1 and needle in fails[0]


@pytest.mark.parametrize("passing", [True, False])
def test_run_writes_constants_only_when_the_gates_pass(fp, monkeypatch, tmp_path, passing):
    """A failed gate writes only the dry-run json and exits 1; a pass writes the constants and their sha256."""
    result = _passing()
    if not passing:
        result["by_games"]["games_4-5"]["cal_slope"] = 0.5
    out = tmp_path / "pregame_constants.json"
    monkeypatch.setattr(fp, "OUT_JSON", out)
    monkeypatch.setattr(fp, "reproduce_lost_fit", lambda: {})
    monkeypatch.setattr(fp, "provenance", lambda: {})
    monkeypatch.setattr(fp, "run_input", lambda kind, args: result)
    rc = fp.main(["run", "--inputs", "summaries", "--work", str(tmp_path / "work"), "--no-plots"])
    dry = tmp_path / "work" / "pregame_constants.dryrun.json"
    if passing:
        assert rc == 0 and out.exists() and out.with_name(out.name + ".sha256").exists() and not dry.exists()
    else:
        assert rc == 1 and not out.exists() and dry.exists()


def test_check_gates_reads_unrounded_values(fp):
    """An HFA of 0.49996 fails the 0.5 floor: the gates run before the json's 4-dp rounding."""
    r = _passing()
    r["constants"]["hfa"] = 0.49996
    assert any(f.startswith("hfa") for f in fp.check_gates(r))
    assert fp._round(0.49996) == 0.5


def test_run_input_keeps_raw_values_and_records_an_empty_oos_season(fp, monkeypatch, tmp_path):
    """run_input hands check_gates unrounded constants and scores; an OOS season with no projected game is zero games."""
    import argparse

    df = _games(range(2006, 2012)).with_columns(
        game_id=pl.int_range(pl.len()).cast(pl.String), k=pl.col("week").cast(pl.Int64) + 1, post=pl.lit(False)
    )
    monkeypatch.setattr(fp, "build", lambda seasons, kind, work, cache: df.filter(pl.col("season").is_in(seasons)))
    args = argparse.Namespace(first=2006, last=2011, first_test=2009, oos=2012, work=tmp_path, no_plots=True)
    r = fp.run_input("summaries", args)
    assert r["out_of_sample"] == {"season": 2012, "games": 0, "dropped_thin_games": 0}
    raw = [r["constants"]["hfa"], r["constants"]["win_prob_sd"], r["walk_forward"]["expanding"]["mae"]]
    assert all(round(v, 4) != v for v in raw), raw


def test_market_sign_check_compares_the_same_games(fp):
    """HFA-only on all games can look worse than the market on the lined games alone; the gate uses the lined games."""
    r = _passing()
    r["walk_forward"]["expanding"] |= {"mae_hfa_only": 20.0, "mae_hfa_only_market_games": 9.0}
    assert any("market MAE" in f for f in fp.check_gates(r))


def test_a_season_before_week_5_has_no_ratings(fp):
    out = fp.summaries_ratings(2026, [], check_published=True)
    assert out.height == 0 and out.columns == ["season", "cutoff", "team", "net", "n"]


def test_published_parity_is_checked_per_franchise(fp, monkeypatch):
    """Two franchises swapping their (games, rating) pairs pass a sorted-pairs check; the per-team join catches it."""
    import sportsdataverse._codegen_runtime as rt
    import sportsdataverse.nfl as nfl

    pbp = pl.DataFrame({"season_type": ["REG"], "week": [1]})
    ledger = pl.DataFrame({"team_id": ["A", "B"], "net_adj_epa": [0.1, -0.1]})
    monkeypatch.setattr(nfl, "load_nfl_model_pbp", lambda seasons: pbp)
    monkeypatch.setattr(nfl, "nfl_adjusted_epa_ledger", lambda plays, influence: ledger)
    pub = pl.DataFrame({"pos_team": ["A", "B"], "valid_games": [1, 1], "net_adj_epa": [0.1, -0.1]})
    monkeypatch.setattr(rt, "_fetch_release_parquet", lambda url: pub)
    assert fp.summaries_ratings(2024, [2], check_published=True).height == 2
    for bad in (
        pub.with_columns(pos_team=pl.Series(["B", "A"])),  # swapped
        pub.head(1),  # a rebuild team missing from the published table
        pl.concat([pub, pl.DataFrame({"pos_team": ["C"], "valid_games": [1], "net_adj_epa": [0.0]})]),  # published only
        pub.with_columns(valid_games=pl.Series([1, None], dtype=pl.Int64)),  # a null
        pub.with_columns(net_adj_epa=pl.Series([0.1, None])),
    ):
        monkeypatch.setattr(rt, "_fetch_release_parquet", lambda url, bad=bad: bad)
        with pytest.raises(RuntimeError, match="does not equal"):
            fp.summaries_ratings(2024, [2], check_published=True)


def test_a_spine_only_run_never_replaces_the_constants(fp, monkeypatch, tmp_path):
    out = tmp_path / "pregame_constants.json"
    monkeypatch.setattr(fp, "OUT_JSON", out)
    monkeypatch.setattr(fp, "reproduce_lost_fit", lambda: {})
    monkeypatch.setattr(fp, "provenance", lambda: {})
    monkeypatch.setattr(fp, "run_input", lambda kind, args: _passing())
    assert fp.main(["run", "--inputs", "spine", "--work", str(tmp_path / "work"), "--no-plots"]) == 0
    assert not out.exists() and (tmp_path / "work" / "pregame_constants.dryrun.json").exists()


def test_write_pair_restores_the_previous_pair_on_a_failed_swap(fp, monkeypatch, tmp_path):
    out = tmp_path / "pregame_constants.json"
    side = tmp_path / "pregame_constants.json.sha256"
    out.write_text("old\n")
    side.write_text("oldsha\n")
    monkeypatch.setattr(fp, "OUT_JSON", out)
    real = fp.os.replace

    def flaky(src, dst):
        if str(dst).endswith(".sha256"):
            raise OSError("disk")
        real(src, dst)

    monkeypatch.setattr(fp.os, "replace", flaky)
    with pytest.raises(OSError):
        fp.write_pair("new\n", "newsha\n")
    assert out.read_text() == "old\n" and side.read_text() == "oldsha\n"
    assert not list(tmp_path.glob("*.tmp"))
    # a first write that fails halfway leaves no json without its sidecar
    out.unlink()
    side.unlink()
    with pytest.raises(OSError):
        fp.write_pair("new\n", "newsha\n")
    assert not out.exists() and not side.exists() and not list(tmp_path.glob("*.tmp"))
    monkeypatch.setattr(fp.os, "replace", real)
    fp.write_pair("new\n", "newsha\n")
    assert out.read_text() == "new\n" and side.read_text() == "newsha\n"
