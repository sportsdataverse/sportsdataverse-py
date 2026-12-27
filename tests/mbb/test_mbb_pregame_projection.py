"""College pregame projections (GOP Q1 / Q4) on the real 2026-27 men's season through 2026-11-20.

The fixtures are the released schedule, team box and preseason prior
(tools/models/mbb_prediction/build_pregame_projection_fixture.py; tests/fixtures/mbb_prediction/README.md).
"""

from __future__ import annotations

import datetime
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from scipy.stats import norm

from sportsdataverse.mbb import mbb_pregame_projection
from sportsdataverse.mbb.mbb_game_predict import predict_margin, win_prob_from_margin
from sportsdataverse.mbb.mbb_prediction_constants import PREGAME_PROB_CALIBRATION, PRESEASON_PRIOR, get_constants
from sportsdataverse.mbb.mbb_pregame_projection import (
    PREGAME_PROJECTION_SCHEMA,
    college_pregame_projections,
    mbb_pregame_projections,
)
from sportsdataverse.mbb.mbb_team_ratings import (
    _blend_ratings,
    _normalize_schedule,
    adjust_efficiency,
    raw_game_efficiency,
)

# The tiny synthetic slates and early as-of ratings here leave adj_net moving at the solver's cap, which warns
# RatingsConvergenceWarning. tests/common/test_ratings_iterative.py::test_cap_with_adj_net_still_moving_warns
# asserts that warning; the tests here check other things.
pytestmark = pytest.mark.filterwarnings(
    r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
)

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "mbb_prediction"
SCHED = pl.read_parquet(FIX / "pregame_projection_schedule_2027.parquet")
BOX = pl.read_parquet(FIX / "pregame_projection_team_box_2027.parquet")
PRIOR = pl.read_parquet(FIX / "pregame_projection_prior_2027.parquet")


@pytest.fixture(scope="module")
def eff() -> pl.DataFrame:
    return raw_game_efficiency(_normalize_schedule(SCHED), BOX)


@pytest.fixture(scope="module")
def off() -> pl.DataFrame:
    return college_pregame_projections(SCHED, BOX, prior=PRIOR, prior_games=0)


@pytest.fixture(scope="module")
def on() -> pl.DataFrame:
    return college_pregame_projections(SCHED, BOX, prior=PRIOR)


def _em(eff: pl.DataFrame, cutoff: datetime.date, **kw: object) -> dict[str, float]:
    return dict(adjust_efficiency(eff.filter(pl.col("date") < cutoff), **kw).select("team_id", "adj_em").iter_rows())


def test_one_row_per_game_in_the_schema(off: pl.DataFrame) -> None:
    assert off.schema == pl.Schema(PREGAME_PROJECTION_SCHEMA)
    assert off.height == SCHED["game_id"].n_unique() and off["game_id"].is_unique().all()
    assert (off["as_of_date"] <= off["game_date"]).all()


def test_blend_off_is_the_cards_number(off: pl.DataFrame, eff: pl.DataFrame) -> None:
    """Prior off: each game is #434's closed form on the season-to-date AdjEM through the day before."""
    rated = off.filter(pl.col("rated_home_prob").is_not_null())
    assert rated.height > 700
    assert (off["prior_games"] == 0).all() and (off["home_rating"] == off["home_rating_raw"]).fill_null(True).all()
    checked = 0
    for (cutoff,), sub in rated.group_by("as_of_date"):
        em = _em(eff, cutoff)
        for g in sub.iter_rows(named=True):
            h, a = em[g["home_team_id"]], em[g["away_team_id"]]
            assert g["home_rating"] == h and g["away_rating"] == a
            margin = predict_margin(h, a, g["neutral_site"])
            assert g["exp_home_margin"] == pytest.approx(margin, abs=1e-12)
            assert g["rated_home_prob"] == pytest.approx(win_prob_from_margin(margin), abs=1e-12)
            checked += 1
    assert checked == rated.height


def test_upcoming_games_are_rated_on_every_game_played(off: pl.DataFrame, eff: pl.DataFrame) -> None:
    last = eff["date"].max()
    ahead = off.filter(pl.col("game_date") > last)
    assert ahead.height > 100
    assert (ahead["as_of_date"] == last + datetime.timedelta(days=1)).all()
    em = _em(eff, last + datetime.timedelta(days=1))
    g = ahead.filter(pl.col("rated_home_prob").is_not_null()).row(0, named=True)
    assert g["home_rating"] == em[g["home_team_id"]]


def test_same_day_games_never_rate_each_other() -> None:
    """Moving one day's scores must leave that day's projections alone and move the next day's."""
    days = SCHED.filter(pl.col("status_type_completed") == True)["game_date"].unique().sort()  # noqa: E712
    day, nxt = days[len(days) // 2], days[len(days) // 2 + 1]
    on_day = SCHED.filter(pl.col("game_date") == day)["game_id"]
    moved = BOX.with_columns(
        pl.when(pl.col("game_id").is_in(on_day.implode())).then(pl.col("team_score") + 25).otherwise("team_score")
    )
    base = college_pregame_projections(SCHED, BOX, prior=PRIOR)
    cut = college_pregame_projections(SCHED, moved, prior=PRIOR)

    def probs(df: pl.DataFrame, d: datetime.date) -> list[float | None]:
        return df.filter(pl.col("game_date") == d).sort("game_id")["rated_home_prob"].to_list()

    assert probs(base, day) == probs(cut, day)
    assert probs(base, nxt) != probs(cut, nxt)


def test_blend_is_the_season_sims_prior(on: pl.DataFrame, eff: pl.DataFrame) -> None:
    """Prior on: 4 games of last season's regressed rating, the engine's own fixed point."""
    assert (on["prior_games"] == 4.0).all()
    cutoff = on.filter(pl.col("home_games") > 0)["as_of_date"].min()
    em = _em(eff, cutoff, prior=PRIOR, prior_weight=4.0)
    for g in on.filter(pl.col("as_of_date") == cutoff).drop_nulls("rated_home_prob").iter_rows(named=True):
        assert g["home_rating"] == em[g["home_team_id"]]
        assert g["exp_home_margin"] == pytest.approx(
            predict_margin(em[g["home_team_id"]], em[g["away_team_id"]], g["neutral_site"])
        )
    # a team that has not played is its prior: off_dev - def_dev
    first = on.filter(pl.col("as_of_date") == on["as_of_date"].min()).drop_nulls("home_rating").row(0, named=True)
    p = PRIOR.filter(pl.col("team_id") == first["home_team_id"]).row(0, named=True)
    assert first["home_games"] == 0 and first["home_rating"] == pytest.approx(p["off_dev"] - p["def_dev"])


def test_what_the_blend_changes(off: pl.DataFrame, on: pl.DataFrame) -> None:
    """Observed on the fixture (2026-11-13): the blend rates every D-I opener and halves the extremes."""
    both = off.select("game_id", pl.col("rated_home_prob").alias("p0")).join(
        on.select("game_id", pl.col("rated_home_prob").alias("p4")), on="game_id"
    )
    assert on["rated_home_prob"].is_not_null().sum() > off["rated_home_prob"].is_not_null().sum()
    rated = both.drop_nulls()

    def extreme(c: str) -> float:
        return float((~rated[c].is_between(0.01, 0.99)).mean())

    assert extreme("p4") < 0.5 * extreme("p0")
    # the spread of ratings shrinks toward last season's
    assert on["home_rating"].std() < off["home_rating"].std()


def test_blend_columns_on_the_ratings_table(eff: pl.DataFrame) -> None:
    raw = adjust_efficiency(eff)
    blend = _blend_ratings(eff, raw, PRIOR, league="mens")
    assert (blend["prior_games"] == 4.0).all() and blend.height >= raw.height
    want = dict(adjust_efficiency(eff, prior=PRIOR, prior_weight=4.0).select("team_id", "adj_em").iter_rows())
    assert dict(blend.select("team_id", "adj_em_blend").iter_rows()) == want
    none = _blend_ratings(eff, raw, PRIOR.clear(), league="mens")
    assert (none["prior_games"] == 0.0).all() and none["adj_em_blend"].to_list() == raw["adj_em"].to_list()


def test_wiring_reads_the_prior_only_when_blending(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []
    monkeypatch.setattr(mbb_pregame_projection, "_league_loaders", lambda league: (lambda s: SCHED, lambda s: BOX))

    def prior(season: int, schedule: pl.DataFrame, *, league: str) -> pl.DataFrame:
        calls.append(season)
        return PRIOR

    monkeypatch.setattr(mbb_pregame_projection, "load_preseason_prior", prior)
    out = mbb_pregame_projections(2027)
    assert calls == [2027] and (out["prior_games"] == 4.0).all()
    assert (mbb_pregame_projections(2027, prior_games=0)["prior_games"] == 0.0).all() and calls == [2027]
    with pytest.raises(ValueError, match="league"):
        mbb_pregame_projections(2027, league="mbb")


# --- the women's pre-registered probability temperature (PREGAME_PROB_CALIBRATION) -----------------------
# Pre-registered 2026-12-02 and fit by
# tools/models/mbb_prediction/fit_pregame_calibration.py. The women's fixtures are the real 2026-27 season
# through 2026-11-20 (build_pregame_projection_fixture.py --league womens) and the 2025 regular season's
# eligible games, a TRAIN season (fit_pregame_calibration.py fixture --league wbb --season 2025).

WFIX = Path(__file__).resolve().parents[1] / "fixtures" / "wbb_prediction"


def _wbb(monkeypatch: pytest.MonkeyPatch | None = None, k: float | None = None) -> pl.DataFrame:
    if monkeypatch is not None and k is not None:
        monkeypatch.setitem(mbb_pregame_projection.PREGAME_PROB_CALIBRATION, "womens", k)
    return college_pregame_projections(
        pl.read_parquet(WFIX / "pregame_projection_schedule_2027.parquet"),
        pl.read_parquet(WFIX / "pregame_projection_team_box_2027.parquet"),
        league="womens",
        prior=pl.read_parquet(WFIX / "pregame_projection_prior_2027.parquet"),
    )


@pytest.fixture(scope="module")
def wbb_on() -> pl.DataFrame:
    return _wbb()


def _cal_slope(p: np.ndarray, y: np.ndarray) -> float:
    """Logistic recalibration slope b in y ~ a + b * logit(p) (Newton-Raphson)."""
    p = np.clip(p, 1e-9, 1 - 1e-9)
    x = np.column_stack([np.ones_like(p), np.log(p / (1 - p))])
    beta = np.zeros(2)
    for _ in range(50):
        mu = 1 / (1 + np.exp(-x @ beta))
        step = np.linalg.solve((x * (mu * (1 - mu))[:, None]).T @ x, x.T @ (y - mu))
        beta += step
        if np.max(np.abs(step)) < 1e-10:
            break
    return float(beta[1])


def test_womens_probability_carries_the_temperature(wbb_on: pl.DataFrame) -> None:
    """rated_home_prob = Phi(k * exp_home_margin / margin_sd), k = 1.1603, and it moved off the closed form.

    Observed on the fixture: 902 of 1101 games rated (199 with an unrated side stay null), and the
    probability moved by more than 1e-4 on nearly every rated game. The floors (600 rated, 90% moved) sit
    below the observed values. Never lower them; refresh the fixture instead.
    """
    k, sd = PREGAME_PROB_CALIBRATION["womens"], get_constants("womens").margin_sd
    rated = wbb_on.filter(pl.col("rated_home_prob").is_not_null())
    assert rated.height > 600 and wbb_on.schema == pl.Schema(PREGAME_PROJECTION_SCHEMA)
    m = rated["exp_home_margin"].to_numpy()
    p = rated["rated_home_prob"].to_numpy()
    closed = norm.cdf(m / sd)
    np.testing.assert_allclose(p, norm.cdf(k * m / sd), rtol=0, atol=1e-12)
    assert (np.abs(p - closed) > 1e-4).mean() > 0.9  # silent no-op guard: the published number moved
    assert (np.sign(p - 0.5) == np.sign(closed - 0.5)).all() and (np.abs(p - 0.5) >= np.abs(closed - 0.5)).all()
    # a side with no rating still has no probability
    assert wbb_on.filter(pl.col("exp_home_margin").is_null())["rated_home_prob"].is_null().all()


def test_the_temperature_moves_only_the_probability(wbb_on: pl.DataFrame, monkeypatch: pytest.MonkeyPatch) -> None:
    """With k = 1 the women's table is the closed form; every other column is identical either way."""
    closed = _wbb(monkeypatch, 1.0)
    assert closed.drop("rated_home_prob").equals(wbb_on.drop("rated_home_prob"))
    rated = closed.filter(pl.col("rated_home_prob").is_not_null())
    sd = get_constants("womens").margin_sd
    for g in rated.head(200).iter_rows(named=True):
        assert g["rated_home_prob"] == pytest.approx(
            win_prob_from_margin(g["exp_home_margin"], league="womens"), abs=1e-12
        )
        assert g["rated_home_prob"] == pytest.approx(float(norm.cdf(g["exp_home_margin"] / sd)), abs=1e-12)


def test_mens_temperature_is_the_closed_form() -> None:
    """Men did not pass the held-out rule, so their constant stays 1.0.

    The men's code path (the closed form at abs 1e-12) is guarded by
    ``test_blend_off_is_the_cards_number`` above.
    """
    assert PREGAME_PROB_CALIBRATION["mens"] == 1.0


def test_womens_temperature_improves_a_real_train_season() -> None:
    """On the real 2025 regular season (a TRAIN season; 2026 was the one held-out pass), the shipped k beats k = 1.

    Reverting k to 1 makes both deltas zero, so this test fails. Observed: log loss -0.0052 and old slope
    1.27. The thresholds (-0.001, > 1.1) sit below those values. Never loosen them. This pins the shipped
    constant on a season it was fit on; it is not a validation.
    """
    d = pl.read_parquet(WFIX / "pregame_calibration_2025.parquet")
    assert d.height > 5000 and d["game_id"].is_unique().all() and d["y"].is_in([0, 1]).all()
    k, sd = PREGAME_PROB_CALIBRATION["womens"], get_constants("womens").margin_sd
    m, y = d["exp_home_margin"].to_numpy(), d["y"].to_numpy().astype(float)
    old, new = norm.cdf(m / sd), norm.cdf(k * m / sd)

    def ll(p: np.ndarray) -> float:
        p = np.clip(p, 1e-12, 1 - 1e-12)
        return float(-(y * np.log(p) + (1 - y) * np.log(1 - p)).mean())

    assert ll(new) < ll(old) - 0.001
    assert abs(_cal_slope(new, y) - 1) < abs(_cal_slope(old, y) - 1)
    assert _cal_slope(old, y) > 1.1  # the shipped closed form was under-confident on this season


def test_shipped_temperatures_are_the_frozen_run() -> None:
    """The constants equal the train fit committed before the held-out pass, and the held-out verdicts.

    tools/models/mbb_prediction/pregame_calibration_frozen.json and pregame_calibration_holdout.json are the
    run's records. A nearby k (say 1.20) would satisfy the shape tests above; it does not satisfy this.
    """
    tools = Path(__file__).resolve().parents[2] / "tools" / "models" / "mbb_prediction"
    frozen = json.loads((tools / "pregame_calibration_frozen.json").read_text(encoding="utf-8"))
    holdout = json.loads((tools / "pregame_calibration_holdout.json").read_text(encoding="utf-8"))
    assert frozen["wbb"]["selected"] == "C1" and holdout["wbb"]["verdict"] == "ADOPT"
    assert PREGAME_PROB_CALIBRATION["womens"] == frozen["wbb"]["C1"]["k"] == 1.1603
    assert holdout["mbb"]["verdict"] == "NO CHANGE" and PREGAME_PROB_CALIBRATION["mens"] == 1.0


def test_a_rejected_refit_changed_nothing() -> None:
    """The 2026-12-25 conference-target refit failed its registered rule in both leagues.

    The recorded verdict follows from the recorded numbers, and the constants are still the shipped side.
    """
    tools = Path(__file__).resolve().parents[2] / "tools/models/mbb_prediction"
    if not tools.is_dir():
        pytest.skip("tools/ is not in the sdist")
    scored = json.loads((tools / "pregame_calibration_refit_holdout.json").read_text(encoding="utf-8"))
    frozen = json.loads((tools / "pregame_calibration_refit_frozen.json").read_text(encoding="utf-8"))
    for lg, league in (("mbb", "mens"), ("wbb", "womens")):
        r = scored[lg]
        d, se = r["both"]["d_log_loss"]
        assert r["rule"]["R1_both_dll_upper_below_0"] is (d + 1.96 * se < 0) is False
        assert r["verdict"] == "NO CHANGE" and r["candidate"] == frozen[lg]["k"]
        assert r["shipped"] == {"target": PRESEASON_PRIOR[league].target, "k": PREGAME_PROB_CALIBRATION[league]}


def test_womens_temperature_only_on_the_default_blend() -> None:
    """k was fit and held out on the default prior blend; prior_games=0 or a custom weight is the closed form."""
    sched = pl.read_parquet(WFIX / "pregame_projection_schedule_2027.parquet")
    box = pl.read_parquet(WFIX / "pregame_projection_team_box_2027.parquet")
    prior = pl.read_parquet(WFIX / "pregame_projection_prior_2027.parquet")
    sd = get_constants("womens").margin_sd
    for pg in (0, 6):
        out = college_pregame_projections(sched, box, league="womens", prior=prior, prior_games=pg)
        rated = out.filter(pl.col("rated_home_prob").is_not_null())
        assert rated.height > 600
        np.testing.assert_allclose(
            rated["rated_home_prob"].to_numpy(), norm.cdf(rated["exp_home_margin"].to_numpy() / sd), rtol=0, atol=1e-12
        )
