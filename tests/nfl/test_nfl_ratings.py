"""Unit tests for the NFL opponent-adjusted EPA ratings engine (Phase 1)."""

import datetime as dt
import importlib
import warnings

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.nfl import nfl_prediction_constants as npc
from sportsdataverse.nfl.nfl_prediction_constants import RatingsConfig, season_hfa_prior
from sportsdataverse.nfl.nfl_ratings import (
    _add_ranks,
    efficiency_ratings,
    fei_ratings,
    opponent_adjusted_ridge,
    special_teams_ratings,
    tapered_ratings_config,
)


RATINGS_SCHEMA_COLS = [
    "season",
    "team_id",
    "adj_off_epa",
    "adj_def_epa",
    "adj_st_epa",
    "adj_net",
    "games",
    "off_rank",
    "def_rank",
    "net_rank",
    "net_z",
    "fei_off",
    "fei_def",
    "fei_net",
    "fei_off_rank",
    "fei_def_rank",
    "fei_net_rank",
]


def _fake_pbp():
    """Two games a week apart, plus market columns that must NOT reach the ridge."""
    rows = []
    for g, home in (("2023_01_B_A", "A"), ("2023_02_A_B", "B")):
        for i in range(30):
            for drive, (pos, deff, e) in enumerate((("A", "B", 0.30), ("B", "A", -0.30)), start=2 * i + 1):
                rows.append(
                    {
                        "game_id": g,
                        "season": 2023,
                        "week": int(g.split("_")[1]),
                        "fixed_drive": float(drive),
                        "location": "Home",
                        "posteam": pos,
                        "defteam": deff,
                        "home_team": home,
                        "epa": e,
                        "wp": 0.5,
                        "special": 0,
                        "qb_kneel": 0,
                        "qb_spike": 0,
                        "play_type": "pass",
                        "vegas_wp": 0.9,
                        "spread_line": -7.0,
                    }
                )
    return pl.DataFrame(rows)


def _fake_schedule():
    return pl.DataFrame(
        {
            "game_id": ["2023_01_B_A", "2023_02_A_B"],
            "season": [2023, 2023],
            "week": [1, 2],
            "gameday": [dt.date(2023, 9, 10), dt.date(2023, 9, 17)],
        }
    )


def test_nfl_ratings_schema_asof_and_nonmarket(monkeypatch):
    mod = importlib.import_module("sportsdataverse.nfl.nfl_ratings")
    monkeypatch.setattr(mod, "load_nfl_pbp", lambda seasons, **kw: _fake_pbp())
    monkeypatch.setattr(mod, "load_nfl_schedule", lambda seasons, **kw: _fake_schedule())

    seen: list[pl.DataFrame] = []
    seen_kw: list[dict] = []
    real_eff = mod.efficiency_ratings

    def spy_eff(plays, **kw):
        seen.append(plays)
        seen_kw.append(kw)
        return real_eff(plays, **kw)

    monkeypatch.setattr(mod, "efficiency_ratings", spy_eff)

    with warnings.catch_warnings():
        warnings.simplefilter("error")  # the drive fit has ids here: no "all null" warning
        full = mod.nfl_ratings(2023)
    assert full.columns == RATINGS_SCHEMA_COLS
    assert full.schema["team_id"] == pl.Utf8
    assert full.schema["season"] == pl.Int64
    a = full.filter(pl.col("team_id") == "A").row(0, named=True)
    b = full.filter(pl.col("team_id") == "B").row(0, named=True)
    assert a["games"] == 2
    # The drive ratings are fitted, joined and ranked, not just present: A's drives
    # gain EPA and B's lose it, so A ranks first on all three drive columns.
    assert a["fei_net"] > 0 > b["fei_net"]
    assert a["fei_off"] > b["fei_off"] and a["fei_def"] < b["fei_def"]
    assert (a["fei_off_rank"], a["fei_def_rank"], a["fei_net_rank"]) == (1, 1, 1)
    assert full.select(pl.col("^fei_.*$")).null_count().sum_horizontal().item() == 0
    assert full.schema["fei_net"] == pl.Float64 and full.schema["fei_net_rank"] == pl.Int64

    # Non-market boundary: the frame the ridge sees carries no market column.
    assert seen, "efficiency_ratings was not called"
    for frame in seen:
        assert "vegas_wp" not in frame.columns
        assert "spread_line" not in frame.columns

    # as_of_date leakage boundary: week-2 game (9/17) dropped -> 1 game each.
    week2 = mod.nfl_ratings(2023, as_of_date=dt.date(2023, 9, 17))
    assert week2.filter(pl.col("team_id") == "A").row(0, named=True)["games"] == 1
    # ...and the drive fit sees the same boundary: week 2's fei_* are a fit on game 1 alone,
    # with its home term shrunk toward the 2023 prior (NM-0306) at week 1's tapered weight.
    game1_plays = _fake_pbp().filter(pl.col("game_id") == "2023_01_B_A")
    prior = season_hfa_prior(2023, RatingsConfig())
    assert prior is not None
    week1_cfg = tapered_ratings_config(RatingsConfig(), game1_plays)
    assert week1_cfg.hfa_prior_games == npc.hfa_prior_weight(2023, 1, RatingsConfig()) > 0
    game1 = fei_ratings(game1_plays, config=week1_cfg, hfa_prior=prior[1]).sort("team_id")
    fei_cols = ["team_id", "fei_off", "fei_def", "fei_net"]
    assert_frame_equal(week2.select(fei_cols).sort("team_id"), game1, abs_tol=1e-12)
    assert not week2.select(fei_cols).sort("team_id").equals(full.select(fei_cols).sort("team_id"))
    free = fei_ratings(game1_plays).sort("team_id")
    assert (week2.sort("team_id")["fei_net"] - free["fei_net"]).abs().max() > 1e-3
    # ...and so does the per-play fit: nfl_ratings hands efficiency_ratings the play prior and the
    # weight its weeks leave (two weeks in the full call, one as of week 2).
    assert seen and all(kw.get("hfa_prior") == prior[0] for kw in seen_kw)
    weights = [kw["config"].hfa_prior_games for kw in seen_kw[:2]]
    assert weights == [npc.hfa_prior_weight(2023, w, RatingsConfig()) for w in (2, 1)]

    pdf = mod.nfl_ratings(2023, return_as_pandas=True)
    assert not isinstance(pdf, pl.DataFrame)
    assert list(pdf.columns) == RATINGS_SCHEMA_COLS


def test_nfl_ratings_empty_seasons(monkeypatch):
    mod = importlib.import_module("sportsdataverse.nfl.nfl_ratings")
    monkeypatch.setattr(mod, "load_nfl_pbp", lambda seasons, **kw: _fake_pbp().head(0))
    monkeypatch.setattr(mod, "load_nfl_schedule", lambda seasons, **kw: _fake_schedule().head(0))
    out = mod.nfl_ratings(1999)
    assert out.height == 0
    assert out.columns == RATINGS_SCHEMA_COLS


def test_add_ranks_orders_and_flips_defense():
    df = pl.DataFrame(
        {
            "team_id": ["A", "B", "C"],
            "adj_off_epa": [0.20, 0.00, -0.10],
            "adj_def_epa": [-0.10, 0.00, 0.15],  # A allows least -> best defense
            "adj_net": [0.30, 0.00, -0.25],
        }
    )
    out = _add_ranks(df)
    assert out.filter(pl.col("team_id") == "A").row(0, named=True)["net_rank"] == 1
    assert out.filter(pl.col("team_id") == "C").row(0, named=True)["net_rank"] == 3
    # Lower allowed EPA is BETTER defense -> def_rank ascending on adj_def_epa.
    assert out.filter(pl.col("team_id") == "A").row(0, named=True)["def_rank"] == 1
    assert out.schema["off_rank"] == pl.Int64
    assert out.schema["net_z"] == pl.Float64
    assert abs(float(out["net_z"].mean())) < 1e-9


def test_special_teams_ratings_strong_unit_positive_and_absent_zero():
    rows = []
    # A's ST unit is strong (+0.2 EPA/play) vs B; C never appears on an ST play
    # but is on the scrimmage roster and must get the documented 0.0 fill.
    for g, home in (("g1", "A"), ("g2", "B")):
        for _ in range(20):
            rows.append(
                {
                    "game_id": g,
                    "posteam": "A",
                    "defteam": "B",
                    "home_team": home,
                    "epa": 0.20,
                    "wp": 0.5,
                    "special": 1,
                    "qb_kneel": 0,
                    "qb_spike": 0,
                    "play_type": "kickoff",
                }
            )
            rows.append(
                {
                    "game_id": g,
                    "posteam": "B",
                    "defteam": "A",
                    "home_team": home,
                    "epa": -0.20,
                    "wp": 0.5,
                    "special": 1,
                    "qb_kneel": 0,
                    "qb_spike": 0,
                    "play_type": "kickoff",
                }
            )
            rows.append(
                {
                    "game_id": g,
                    "posteam": "C",
                    "defteam": "A",
                    "home_team": home,
                    "epa": 0.0,
                    "wp": 0.5,
                    "special": 0,
                    "qb_kneel": 0,
                    "qb_spike": 0,
                    "play_type": "pass",
                }
            )
    out = special_teams_ratings(pl.DataFrame(rows))
    assert out.schema == {"team_id": pl.Utf8, "adj_st_epa": pl.Float64}
    a = out.filter(pl.col("team_id") == "A").row(0, named=True)
    b = out.filter(pl.col("team_id") == "B").row(0, named=True)
    c = out.filter(pl.col("team_id") == "C").row(0, named=True)
    assert a["adj_st_epa"] > 0.0
    assert a["adj_st_epa"] > b["adj_st_epa"]
    assert c["adj_st_epa"] == 0.0


def test_special_teams_ratings_empty_input():
    out = special_teams_ratings(_competitive_plays().head(0))
    assert out.height == 0
    assert out.schema == {"team_id": pl.Utf8, "adj_st_epa": pl.Float64}


def _competitive_plays(extra_rows=None):
    """Two-team competitive scrimmage frame: A's offense deterministically better."""
    rows = []
    for g, home in (("g1", "A"), ("g2", "B")):
        for _ in range(30):
            rows.append(
                {
                    "game_id": g,
                    "posteam": "A",
                    "defteam": "B",
                    "home_team": home,
                    "epa": 0.30,
                    "wp": 0.5,
                    "special": 0,
                    "qb_kneel": 0,
                    "qb_spike": 0,
                    "play_type": "pass",
                }
            )
            rows.append(
                {
                    "game_id": g,
                    "posteam": "B",
                    "defteam": "A",
                    "home_team": home,
                    "epa": -0.30,
                    "wp": 0.5,
                    "special": 0,
                    "qb_kneel": 0,
                    "qb_spike": 0,
                    "play_type": "run",
                }
            )
    if extra_rows:
        rows.extend(extra_rows)
    return pl.DataFrame(rows)


def _mini_plays():
    # Home venue is balanced across teams: with a single fixed home team the
    # UNPENALIZED home column is collinear with that team's offense indicator,
    # and the ridge (which only penalises team coefficients) lets HFA absorb
    # the whole signal -- team coefs shrink to ~0 and ordering is undefined.
    rows = []
    for _ in range(30):
        for home in ("A", "B"):
            rows.append({"posteam": "A", "defteam": "B", "home_team": home, "epa": 0.30})
            rows.append({"posteam": "B", "defteam": "A", "home_team": home, "epa": -0.30})
    return pl.DataFrame(rows)


def test_ridge_orders_offense():
    frame, intercept, home_coef = opponent_adjusted_ridge(
        _mini_plays(),
        off_col="posteam",
        def_col="defteam",
        home_col="home_team",
        resp_col="epa",
        lam=1.0,
    )
    a = frame.filter(pl.col("team_id") == "A").row(0, named=True)
    b = frame.filter(pl.col("team_id") == "B").row(0, named=True)
    assert a["off_coef"] > b["off_coef"]
    assert frame.schema["team_id"] == pl.Utf8
    assert abs(intercept) < 0.5  # league mean EPA/play is near 0 here


def test_ridge_empty_input_returns_typed_zero_row():
    empty = pl.DataFrame(schema={"posteam": pl.Utf8, "defteam": pl.Utf8, "home_team": pl.Utf8, "epa": pl.Float64})
    frame, intercept, home_coef = opponent_adjusted_ridge(
        empty, off_col="posteam", def_col="defteam", home_col="home_team", resp_col="epa", lam=1.0
    )
    assert frame.height == 0
    assert frame.schema == {"team_id": pl.Utf8, "off_coef": pl.Float64, "def_coef": pl.Float64}
    assert intercept == 0.0 and home_coef == 0.0


def _home_field_plays(hfa=0.5):
    """Four teams, every ordered pair once, EPA exactly offense + defense (+ ``hfa`` on home offense)."""
    off = {"A": 0.3, "B": 0.1, "C": -0.1, "D": -0.3}
    dfn = {"A": -0.2, "B": 0.0, "C": 0.1, "D": 0.1}
    rows = []
    for h in off:
        for a in off:
            if h != a:
                for _ in range(10):
                    rows.append({"posteam": h, "defteam": a, "home_team": h, "epa": off[h] + dfn[a] + hfa})
                    rows.append({"posteam": a, "defteam": h, "home_team": h, "epa": off[a] + dfn[h]})
    return pl.DataFrame(rows)


def _ridge(plays, **kw):
    return opponent_adjusted_ridge(
        plays, off_col="posteam", def_col="defteam", home_col="home_team", resp_col="epa", lam=1e-6, **kw
    )


def test_ridge_home_prior_is_the_shrink_target():
    # NM-0306: a penalized home term shrinks toward `home_prior`, not toward 0, and the
    # teams are fit net of it. With the prior at the truth (0.5) and a huge penalty, the
    # fit matches the free one; a free home term ignores the prior.
    plays = _home_field_plays()
    free, _, h_free = _ridge(plays)
    assert h_free == pytest.approx(0.5, abs=1e-6)
    pinned, _, h_pinned = _ridge(plays, home_prior=0.5, penalize_home=1e9)
    assert h_pinned == pytest.approx(0.5, abs=1e-9)
    assert_frame_equal(pinned, free, abs_tol=1e-6)
    _, _, h_zero = _ridge(plays, penalize_home=1e9)  # the old target, 0, still works
    assert h_zero == pytest.approx(0.0, abs=1e-6)
    _, _, h_ignored = _ridge(plays, home_prior=5.0)  # unpenalized: the prior cannot move it
    assert h_ignored == pytest.approx(0.5, abs=1e-6)


def test_ridge_home_prior_with_a_constant_home_column_leaves_the_intercept_alone():
    # Every row has the home team on offense: no contrast, so the home term is not fit and the
    # prior must not leak into the intercept (the shift is taken after the column is zeroed).
    plays = _home_field_plays().filter(pl.col("posteam") == pl.col("home_team"))
    free, intercept, _ = _ridge(plays)
    shifted, intercept_p, h = _ridge(plays, home_prior=0.5, penalize_home=10.0)
    assert h == pytest.approx(0.5, abs=1e-12)
    assert intercept_p == pytest.approx(intercept, abs=1e-9)
    assert_frame_equal(shifted, free, abs_tol=1e-9)


def test_ratings_config_rejects_a_negative_home_prior_weight():
    with pytest.raises(ValueError, match="hfa_prior_games"):
        RatingsConfig(hfa_prior_games=-5.0)
    with pytest.raises(ValueError, match="hfa_prior_seasons"):
        RatingsConfig(hfa_prior_seasons=-1)
    with pytest.raises(ValueError, match="finite"):
        RatingsConfig(hfa_prior_games=float("nan"))
    for bad in (0.0, -1.0, float("inf")):
        with pytest.raises(ValueError, match="hfa_prior_taper"):
            RatingsConfig(hfa_prior_taper=bad)


@pytest.mark.parametrize(
    ("season", "weeks", "games"),
    [(1999, 17, 248), (2001, 17, 248), (2002, 17, 256), (2020, 17, 256), (2021, 18, 272), (2022, 18, 271)],
)
def test_the_prior_weight_tapers_to_exactly_zero_at_the_last_regular_season_game(season, weeks, games):
    cfg = RatingsConfig()
    assert npc.nfl_regular_season_weeks(season) == weeks
    assert npc.nfl_regular_season_games(season) == games  # 2022: BUF-CIN cancelled
    w = [npc.hfa_prior_weight(season, n, cfg) for n in range(games + 5)]  # past it: playoff games
    assert w[0] == cfg.hfa_prior_games
    assert all(a > b for a, b in zip(w[: games + 1], w[1 : games + 1]))  # strictly down to the end
    assert w[games - 1] > 0.0
    assert w[games:] == [0.0] * 5
    # the shape: half the 2023 season played leaves (1/2) ** taper of the weight
    assert npc.hfa_prior_weight(2023, 136, cfg) == cfg.hfa_prior_games / 4  # taper 2
    assert npc.hfa_prior_weight(2023, 136, RatingsConfig(hfa_prior_taper=1.0)) == cfg.hfa_prior_games / 2


def _games(season: int, weeks: list[int], per_week: int = 16) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "season": [season] * (len(weeks) * per_week),
            "week": [w for w in weeks for _ in range(per_week)],
            "game_id": [f"{season}_{w:02d}_{g}" for w in weeks for g in range(per_week)],
        }
    )


def test_tapered_config_counts_games_not_weeks_and_a_playoff_game_ends_it():
    cfg = RatingsConfig()
    # the latest season counts; a Thursday game of week 5 is one game in, not a fifth week
    frame = pl.concat([_games(2022, [22], 1), _games(2023, [1, 2, 3, 4]), _games(2023, [5], 1)])
    assert tapered_ratings_config(cfg, frame).hfa_prior_games == npc.hfa_prior_weight(2023, 65, cfg)
    # 2023 with week 18's two Saturday games in (258 of 272): still a prior; all 272: none
    assert tapered_ratings_config(cfg, _games(2023, [18], 258)).hfa_prior_games > 0.0
    assert tapered_ratings_config(cfg, _games(2023, [18], 272)).hfa_prior_games == 0.0
    # a playoff game (week past the regular season) means the regular season is in
    playoffs = pl.concat([_games(2023, [3]), _games(2023, [19], 1)])
    assert tapered_ratings_config(cfg, playoffs).hfa_prior_games == 0.0
    assert tapered_ratings_config(cfg, playoffs.head(0)) == cfg
    # games the play-by-play lacks still count from the schedule (2000 lacks two): 270 + 2 = all 272
    days = {"gameday": dt.date(2024, 1, 7)}
    plays = _games(2023, [18], 270).with_columns(**{k: pl.lit(v) for k, v in days.items()})
    sched = _games(2023, [18], 272).with_columns(**{k: pl.lit(v) for k, v in days.items()})
    assert tapered_ratings_config(cfg, plays).hfa_prior_games > 0.0
    assert tapered_ratings_config(cfg, plays, sched).hfa_prior_games == 0.0
    # a schedule listing fewer games than the plays hold cannot lower the count
    assert tapered_ratings_config(cfg, plays, sched.head(3)) == tapered_ratings_config(cfg, plays)
    # a row with no week is no game at all, not a playoff game
    assert (
        tapered_ratings_config(cfg, plays.with_columns(week=pl.lit(None, pl.Int64))).hfa_prior_games
        == cfg.hfa_prior_games
    )


def test_pooled_nfl_ratings_shrink_toward_the_earliest_seasons_prior(monkeypatch):
    # A pooled call must not shrink toward a prior any of its seasons fed: the earliest season's.
    mod = importlib.import_module("sportsdataverse.nfl.nfl_ratings")
    monkeypatch.setattr(mod, "load_nfl_pbp", lambda seasons, **kw: _fake_pbp())
    monkeypatch.setattr(mod, "load_nfl_schedule", lambda seasons, **kw: _fake_schedule())
    asked: list[int] = []

    def spy(season, cfg):
        asked.append(season)
        return season_hfa_prior(season, cfg)

    monkeypatch.setattr(mod, "season_hfa_prior", spy)
    mod.nfl_ratings([2023, 2021, 2022])
    assert asked == [2021]


def test_season_hfa_prior_walks_forward_games_weighted(monkeypatch):
    # The prior of season s averages the last k seasons BEFORE s (never s itself), by games.
    table = {2000: (100, 0.1, 1.0), 2001: (300, 0.2, 2.0), 2002: (100, 0.9, 9.0)}
    monkeypatch.setattr(npc, "NFL_SEASON_HFA", table)
    cfg = RatingsConfig(hfa_prior_games=16.0, hfa_prior_seasons=2)
    assert npc.season_hfa_prior(2000, cfg) is None  # nothing earlier: free fit
    assert npc.season_hfa_prior(2001, cfg) == pytest.approx((0.1, 1.0))
    assert npc.season_hfa_prior(2002, cfg) == pytest.approx((0.175, 1.75))
    with pytest.warns(UserWarning, match="NFL_SEASON_HFA ends at 2002"):  # past the table: its last k, warned
        assert npc.season_hfa_prior(2010, cfg) == pytest.approx((0.375, 3.75))
    assert npc.season_hfa_prior(2002, RatingsConfig(hfa_prior_games=0.0)) is None
    assert npc.season_hfa_prior(2002, RatingsConfig(hfa_prior_seasons=0)) is None


def test_efficiency_ratings_orders_and_derives_net():
    # A wp=0.99 blowout play with a huge EPA must be filtered out (competitive
    # window), so it cannot flip the ordering.
    blowout = [
        {
            "game_id": "g1",
            "posteam": "B",
            "defteam": "A",
            "home_team": "A",
            "epa": 50.0,
            "wp": 0.99,
            "special": 0,
            "qb_kneel": 0,
            "qb_spike": 0,
            "play_type": "pass",
        }
    ]
    out = efficiency_ratings(_competitive_plays(blowout))
    assert out.schema["team_id"] == pl.Utf8
    a = out.filter(pl.col("team_id") == "A").row(0, named=True)
    b = out.filter(pl.col("team_id") == "B").row(0, named=True)
    assert a["adj_net"] > b["adj_net"]
    assert a["games"] == 2 and b["games"] == 2
    for r in (a, b):
        assert abs(r["adj_net"] - (r["adj_off_epa"] - r["adj_def_epa"])) < 1e-12


def test_efficiency_ratings_empty_input():
    out = efficiency_ratings(_competitive_plays().head(0))
    assert out.height == 0
    assert out.schema == {
        "team_id": pl.Utf8,
        "adj_off_epa": pl.Float64,
        "adj_def_epa": pl.Float64,
        "adj_net": pl.Float64,
        "games": pl.Int64,
    }


def _drive_plays(location="Home", games=(("g1", "A"), ("g2", "B"))):
    """A's drives gain 0.6 EPA (two 0.3 plays), B's lose 0.6; one game per (id, home team)."""
    rows = []
    for g, home in games:
        for i in range(12):
            for drive, (pos, deff, e) in enumerate((("A", "B", 0.30), ("B", "A", -0.30)), start=2 * i + 1):
                for _ in range(2):
                    rows.append(
                        {
                            "game_id": g,
                            "fixed_drive": float(drive),
                            "posteam": pos,
                            "defteam": deff,
                            "home_team": home,
                            "location": location,
                            "play_type": "pass",
                            "epa": e,
                            "qb_kneel": 0.0,
                        }
                    )
    return pl.DataFrame(rows)


# A light penalty so the tiny synthetic season reads near its raw drive values.
_LIGHT = RatingsConfig(fei_ridge_lambda=1.0)


def _row(df, team):
    return df.filter(pl.col("team_id") == team).row(0, named=True)


def test_fei_ratings_rates_per_drive_and_absolute():
    out = fei_ratings(_drive_plays(), config=_LIGHT)
    assert out.schema == {"team_id": pl.Utf8, "fei_off": pl.Float64, "fei_def": pl.Float64, "fei_net": pl.Float64}
    a, b = _row(out, "A"), _row(out, "B")
    # Per DRIVE, not per play: A's drives beat B's by 1.2 EPA; the net (A's edge
    # against an average opponent) is ~0.6, where a play-level fit of the same
    # plays gives ~0.3. With two teams the ridge splits each edge evenly between
    # one side's offense and the other's defense.
    assert 0.55 < a["fei_net"] < 0.6 and -0.6 < b["fei_net"] < -0.55
    assert a["fei_off"] > 0 > b["fei_off"]
    # Absolute levels (intercept added back): A's defense allows B's losing drives.
    assert a["fei_def"] < 0 < b["fei_def"]
    for r in (a, b):
        assert abs(r["fei_net"] - (r["fei_off"] - r["fei_def"])) < 1e-12
    # The default penalty shrinks this 24-drive sample harder but keeps the order.
    d = fei_ratings(_drive_plays())
    assert 0 < _row(d, "A")["fei_net"] < a["fei_net"]


def test_fei_ratings_drops_kneels():
    base = _drive_plays()
    kneel = pl.DataFrame([{**base.row(0, named=True), "epa": -50.0, "qb_kneel": 1.0}], schema=base.schema)
    with_kneel = fei_ratings(pl.concat([base, kneel]), config=_LIGHT)
    plain = fei_ratings(base, config=_LIGHT)
    assert with_kneel["team_id"].to_list() == plain["team_id"].to_list()
    assert (with_kneel["fei_net"] - plain["fei_net"]).abs().max() < 1e-12


def test_fei_ratings_drops_kickoffs_and_punts():
    # Kick coverage and returns belong to adj_st_epa: a -50 kickoff or punt on a drive
    # changes nothing.
    base = _drive_plays()
    kicks = pl.DataFrame(
        [{**base.row(0, named=True), "epa": -50.0, "play_type": kind} for kind in ("kickoff", "punt")],
        schema=base.schema,
    )
    plain = fei_ratings(base, config=_LIGHT)
    out = fei_ratings(pl.concat([base, kicks]), config=_LIGHT)
    assert out["team_id"].to_list() == plain["team_id"].to_list()
    assert (out["fei_net"] - plain["fei_net"]).abs().max() < 1e-12


def test_fei_ratings_skips_snapless_fragments_and_keeps_untyped_plays():
    base = _drive_plays()
    plain = fei_ratings(base, config=_LIGHT)
    # An extra point alone on its own fixed_drive (after a return touchdown) is not a drive.
    pat = pl.DataFrame(
        [{**base.row(0, named=True), "fixed_drive": 99.0, "play_type": "extra_point", "epa": -0.96}],
        schema=base.schema,
    )
    out = fei_ratings(pl.concat([base, pat]), config=_LIGHT)
    assert (out["fei_net"] - plain["fei_net"]).abs().max() < 1e-12
    # A play with no play_type on a real drive still counts toward that drive.
    untyped = pl.DataFrame([{**base.row(0, named=True), "play_type": None, "epa": 3.0}], schema=base.schema)
    moved = fei_ratings(pl.concat([base, untyped]), config=_LIGHT)
    assert _row(moved, "A")["fei_net"] > _row(plain, "A")["fei_net"] + 0.01


def test_fei_ratings_adjusts_for_the_defense_faced():
    # A and B both gain 0.2 EPA a drive, A against D and B against E. C's drives tell
    # the two defenses apart (-0.5 against D, +0.9 against E), so A's offense, which
    # did it against the stingier defense, rates above B's.
    rows = []
    for g, (off, dfn, e) in enumerate((("A", "D", 0.2), ("B", "E", 0.2), ("C", "D", -0.5), ("C", "E", 0.9))):
        for i in range(12):
            for drive, (pos, opp, val) in enumerate(((off, dfn, e), (dfn, off, 0.0)), start=2 * i + 1):
                rows.append(
                    {
                        "game_id": f"g{g}",
                        "fixed_drive": float(drive),
                        "posteam": pos,
                        "defteam": opp,
                        "home_team": off,
                        "location": "Neutral",
                        "play_type": "run",
                        "epa": val,
                        "qb_kneel": 0.0,
                    }
                )
    out = fei_ratings(pl.DataFrame(rows), config=_LIGHT)
    assert _row(out, "D")["fei_def"] < _row(out, "E")["fei_def"]
    assert _row(out, "A")["fei_off"] > _row(out, "B")["fei_off"] + 0.2


def test_fei_ratings_credits_a_two_team_drive_to_each_team():
    # B's return-fumble play shares A's fixed_drive 1: it is a B possession worth +5,
    # not +5 added to A's drive. Credited right, the A-minus-B gap narrows.
    base = _drive_plays()
    b_play = pl.DataFrame([{**base.row(0, named=True), "posteam": "B", "defteam": "A", "epa": 5.0}], schema=base.schema)
    plain = fei_ratings(base, config=_LIGHT)
    out = fei_ratings(pl.concat([base, b_play]), config=_LIGHT)
    gap = _row(out, "A")["fei_net"] - _row(out, "B")["fei_net"]
    plain_gap = _row(plain, "A")["fei_net"] - _row(plain, "B")["fei_net"]
    assert gap < plain_gap


def test_fei_ratings_neutral_site_drops_the_home_term():
    # One game, A listed home. As a home game the home term is collinear with team
    # identity (A always +1), the unpenalized HFA soaks up the gap and the team ratings
    # flatten; at a neutral site hfa is 0, so the gap stays with the teams.
    one = (("g1", "A"),)
    home = _row(fei_ratings(_drive_plays("Home", one), config=_LIGHT), "A")["fei_net"]
    neutral = _row(fei_ratings(_drive_plays("Neutral", one), config=_LIGHT), "A")["fei_net"]
    assert neutral > 0.55 and abs(home) < 0.05


def test_fei_ratings_empty_input():
    out = fei_ratings(_drive_plays().head(0))
    assert out.height == 0
    assert out.schema == {"team_id": pl.Utf8, "fei_off": pl.Float64, "fei_def": pl.Float64, "fei_net": pl.Float64}
