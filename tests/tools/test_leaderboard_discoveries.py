"""``tools/models/leaderboard_discoveries/count.py``: the test taken back out of a shrunken rating, and the counts."""

import numpy as np
import pytest

from tools.models.leaderboard_discoveries import count as c


def test_season_z_is_the_unshrunken_estimate_over_its_own_error() -> None:
    prior, noise = 3.0, np.array([1.0, 2.0, 4.0])
    raw = np.array([2.0, -1.0, 6.0])
    se = (1 / prior**2 + 1 / noise**2) ** -0.5
    est = raw * se**2 / noise**2  # the ridge estimate and its posterior error
    assert c.season_z(est, se, prior) == pytest.approx(raw / noise)
    # a player with no possessions carries the prior and no evidence
    assert c.season_z(np.array([0.0]), np.array([prior]), prior)[0] == 0


def test_season_z_is_exact_when_teammates_share_possessions() -> None:
    rng = np.random.default_rng(4)
    x, prior = (rng.random((300, 8)) < 0.5).astype(float), 0.7
    y = rng.normal(size=300)
    cov = np.linalg.inv(x.T @ x + np.eye(8) / prior**2)
    z = c.season_z(cov @ x.T @ y, np.sqrt(np.diag(cov)), prior)
    # by hand for player 0: the other seven are drawn from the prior, so they are correlated noise in y
    noise = np.eye(300) + prior**2 * x[:, 1:] @ x[:, 1:].T
    weight = np.linalg.solve(noise, x[:, 0])
    assert z[0] == pytest.approx(weight @ y / (weight @ x[:, 0]) ** 0.5)


def test_benjamini_hochberg_steps_up() -> None:
    # p of .01, .04, .06 and .9: the third is under 3/4 of 10%, so it brings in the two before it
    z = c.norm.isf([0.06, 0.9, 0.01, 0.04])
    assert c.discoveries(z).tolist() == [True, False, True, True]
    assert c.discoveries(c.norm.isf([0.06, 0.9, 0.04, 0.5])).sum() == 0


def test_a_board_of_luck_finds_almost_nobody_and_a_real_one_does() -> None:
    rng = np.random.default_rng(5)
    prior, noise, n = 3.0, 1.5, 2000
    se = np.full(n, (1 / prior**2 + 1 / noise**2) ** -0.5)
    shrink = se**2 / noise**2
    luck = [c.board(rng.normal(0, noise, n) * shrink, se, prior)["found"] > 0 for _ in range(200)]
    assert np.mean(luck) <= c.MAX_NULL
    truth = rng.normal(0, prior, n)
    real = c.board((truth + rng.normal(0, noise, n)) * shrink, se, prior)
    assert real["top_found"] == c.TOP
    assert real["top_chance_above_average"] > 0.99


def test_defense_is_flipped_so_that_positive_is_good() -> None:
    out = c.split_coef(np.array([0.02, -0.01, -0.03, 0.01]))
    assert out["defense"] == pytest.approx([3.0, -1.0])
    assert out["net"] == pytest.approx([5.0, -2.0])


def test_caution_when_the_middle_season_keeps_fewer_than_half() -> None:
    row = {"players": 100, "found": 20, "top_chance_above_average": 0.9, "top_chance_matters": 0.6}
    seasons = {y: {s: row | {"top_found": k} for s in c.STATS} for y, k in enumerate((25, 12, 3))}
    assert c.summarize(seasons)["net"]["needs_a_caution"]
    seasons[2] = {s: row | {"top_found": 13} for s in c.STATS}
    assert not c.summarize(seasons)["net"]["needs_a_caution"]
