"""Unit tests for the shared MBB/NBA iterative fixed point (T7.2).

The per-league byte-for-byte regression against real data lives in each
league's own ``test_*_team_ratings*`` suite, which re-runs unchanged after
the retarget. These tests lock in the pure-function behavior directly,
including the ``baseline=None`` (MBB: data-mean) vs ``baseline=<float>``
(NBA: fitted constant) branch both leagues rely on.
"""

import warnings

import polars as pl
import pytest

from sportsdataverse._common.ratings import iterative_opponent_adjust
from sportsdataverse.errors import RatingsConvergenceWarning


def _round_robin(base: float = 104.0) -> pl.DataFrame:
    strength = {"A": 10.0, "B": 0.0, "C": -10.0}
    rows = []
    for t in "ABC":
        for o in "ABC":
            if t == o:
                continue
            # one side of each meeting is home and its mirror row away, as in real game rows; flagging both
            # rows home gives the slate no fixed point (adj_net drifts a full hfa per sweep)
            rows.append((t, o, base + strength[t] - strength[o], base - strength[t] + strength[o], t < o, False))
    return pl.DataFrame(rows, schema=["team_id", "opp_team_id", "off", "def", "is_home", "neutral_site"], orient="row")


def test_empty_returns_schema() -> None:
    out = iterative_opponent_adjust(
        pl.DataFrame(
            schema={
                "team_id": pl.Utf8,
                "opp_team_id": pl.Utf8,
                "off": pl.Float64,
                "def": pl.Float64,
                "is_home": pl.Boolean,
                "neutral_site": pl.Boolean,
            }
        ),
        team_col="team_id",
        opp_col="opp_team_id",
        off_col="off",
        def_col="def",
        home_col="is_home",
        neutral_col="neutral_site",
        hfa=3.0,
    )
    assert out.columns == ["team_id", "adj_off", "adj_def", "adj_net", "raw_off", "raw_def", "games"]
    assert out.height == 0


def test_adj_net_ordering_with_data_derived_baseline() -> None:
    """``baseline=None`` -- MBB's behavior (average computed from the data)."""
    out = iterative_opponent_adjust(
        _round_robin(),
        team_col="team_id",
        opp_col="opp_team_id",
        off_col="off",
        def_col="def",
        home_col="is_home",
        neutral_col="neutral_site",
        hfa=3.0,
        baseline=None,
    ).sort("adj_net", descending=True)
    assert out["team_id"].to_list() == ["A", "B", "C"]
    assert out.filter(pl.col("team_id") == "A")["games"].item() == 2


def test_adj_net_ordering_with_fitted_baseline() -> None:
    """``baseline=<float>`` -- NBA's behavior (a fitted external constant)."""
    out = iterative_opponent_adjust(
        _round_robin(),
        team_col="team_id",
        opp_col="opp_team_id",
        off_col="off",
        def_col="def",
        home_col="is_home",
        neutral_col="neutral_site",
        hfa=3.0,
        baseline=104.0,
    ).sort("adj_net", descending=True)
    assert out["team_id"].to_list() == ["A", "B", "C"]


def _venue_slate(neutral: bool) -> pl.DataFrame:
    """A multi-game, venue-asymmetric slate where hfa genuinely moves the fit.

    (A single balanced game is degenerate -- the fixed point returns the raw
    values regardless of hfa, so it can't distinguish neutral-zeroing from a
    no-op. This slate has unbalanced venues + a venue-flipped rematch, so the
    hfa term actually bites when ``neutral`` is False -- see the teeth check in
    ``test_neutral_site_zeroes_home_edge``.)
    """
    rows = [
        ("A", "B", 110.0, 95.0, True, neutral),
        ("B", "A", 95.0, 110.0, False, neutral),
        ("A", "C", 108.0, 90.0, True, neutral),
        ("C", "A", 90.0, 108.0, False, neutral),
        ("B", "C", 102.0, 98.0, True, neutral),
        ("C", "B", 98.0, 102.0, False, neutral),
        ("A", "B", 112.0, 96.0, False, neutral),  # rematch, venues flipped
        ("B", "A", 96.0, 112.0, True, neutral),
    ]
    return pl.DataFrame(rows, schema=["team_id", "opp_team_id", "off", "def", "is_home", "neutral_site"], orient="row")


def test_neutral_site_zeroes_home_edge() -> None:
    """On an all-neutral slate the hfa must drop out entirely: the fixed point
    with a large hfa must be identical to the one with hfa=0 -- while the same
    slate marked non-neutral must NOT (proving the equality has teeth)."""
    kw = dict(
        team_col="team_id",
        opp_col="opp_team_id",
        off_col="off",
        def_col="def",
        home_col="is_home",
        neutral_col="neutral_site",
        baseline=100.0,
    )
    # Teeth: on a real (non-neutral) slate a large hfa changes the fit.
    assert not iterative_opponent_adjust(_venue_slate(False), hfa=10.0, **kw).equals(
        iterative_opponent_adjust(_venue_slate(False), hfa=0.0, **kw)
    )
    # Property: on an all-neutral slate the hfa is zeroed out -> hfa=10 == hfa=0.
    assert iterative_opponent_adjust(_venue_slate(True), hfa=10.0, **kw).equals(
        iterative_opponent_adjust(_venue_slate(True), hfa=0.0, **kw)
    )


def _solve(game_eff: pl.DataFrame, **kw: object) -> pl.DataFrame:
    return iterative_opponent_adjust(
        game_eff,
        team_col="team_id",
        opp_col="opp_team_id",
        off_col="off",
        def_col="def",
        home_col="is_home",
        neutral_col="neutral_site",
        hfa=3.0,
        **kw,  # type: ignore[arg-type]
    )


def _isolated_pair_slate() -> pl.DataFrame:
    """The round robin plus a two-team component that only plays itself (NBA's All-Star game shape).

    A pair joined by one game has a +-1 eigenmode under the Jacobi sweep, so its adj_net swings forever.
    """
    pair = pl.DataFrame(
        [("X", "Y", 130.0, 110.0, True, True), ("Y", "X", 110.0, 130.0, False, True)],
        schema=["team_id", "opp_team_id", "off", "def", "is_home", "neutral_site"],
        orient="row",
    )
    return pl.concat([_round_robin(), pair])


def test_cap_with_adj_net_still_moving_warns() -> None:
    """Stopping at ``max_iter`` while a team's adj_net still swings says so instead of passing silently."""
    with pytest.warns(RatingsConvergenceWarning, match=r"adj_net still moving after 100 iterations for 2 of 5 teams"):
        out = _solve(_isolated_pair_slate())
    # the last iterate is still returned, so a caller that filters the warning keeps today's output
    assert out.height == 5
    # the warning is about a real swing: one more sweep moves the pair's adj_net by far more than tol
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RatingsConvergenceWarning)
        nxt = _solve(_isolated_pair_slate(), max_iter=101)
    moved = out.join(nxt, on="team_id", suffix="_next").with_columns(
        d=(pl.col("adj_net") - pl.col("adj_net_next")).abs()
    )
    assert moved.filter(pl.col("team_id").is_in(["X", "Y"]))["d"].min() > 1.0
    assert moved.filter(~pl.col("team_id").is_in(["X", "Y"]))["d"].max() < 1e-4


def test_cap_with_only_the_common_level_moving_does_not_warn() -> None:
    """A fitted baseline off the data's own mean leaves the common off/def level oscillating forever.

    That level shifts every team's adj_off and adj_def alike and never moves adj_net, so hitting the cap
    on it alone is not a warning (the NBA solve's case). The test first proves the cap was hit.
    """
    kw = dict(
        team_col="team_id",
        opp_col="opp_team_id",
        off_col="off",
        def_col="def",
        home_col="is_home",
        neutral_col="neutral_site",
        hfa=3.0,
        baseline=100.0,
    )
    with warnings.catch_warnings():
        warnings.simplefilter("error", RatingsConvergenceWarning)
        a = iterative_opponent_adjust(_venue_slate(False), max_iter=99, **kw).sort("team_id")
        b = iterative_opponent_adjust(_venue_slate(False), max_iter=100, **kw).sort("team_id")
    off_step = (a["adj_off"] - b["adj_off"]).abs().max()
    net_step = (a["adj_net"] - b["adj_net"]).abs().max()
    assert off_step > 1.0  # the level still swings at the cap: the loop never met tol
    assert net_step < 1e-4  # adj_net has settled, so no warning


def test_converging_on_the_last_allowed_iteration_does_not_warn() -> None:
    """The warning's boundary sits exactly at the cap: the first ``max_iter`` whose last sweep leaves every
    adj_net within ``tol`` is silent, and one sweep fewer warns."""
    for k in range(1, 200):
        with warnings.catch_warnings():
            warnings.simplefilter("error", RatingsConvergenceWarning)
            try:
                out = _solve(_round_robin(), max_iter=k)
            except RatingsConvergenceWarning:
                continue
        assert k > 1  # one sweep is not enough, so k - 1 below is a real cap
        with pytest.warns(RatingsConvergenceWarning, match=rf"after {k - 1} iterations"):
            _solve(_round_robin(), max_iter=k - 1)
        assert out.height == 3
        # the silence at k comes from the loop's break, not from a quiet cap: more sweeps change nothing
        assert out.sort("team_id").equals(_solve(_round_robin(), max_iter=k + 50).sort("team_id"))
        return
    raise AssertionError("the round robin never converged")


def test_a_nan_cell_that_never_settles_warns() -> None:
    """A NaN efficiency poisons every net, so the loop never meets ``tol``; the cap must still say so."""
    eff = _round_robin().with_columns(
        pl.when((pl.col("team_id") == "A") & (pl.col("opp_team_id") == "B"))
        .then(float("nan"))
        .otherwise(pl.col("off"))
        .alias("off")
    )
    with pytest.warns(
        RatingsConvergenceWarning, match=r"for 3 of 3 teams \(largest last change none finite, 3 non-finite"
    ):
        _solve(eff, max_iter=20)


def test_no_sweep_no_warning() -> None:
    """``max_iter=0`` runs no sweep, so there is no last change to report."""
    with warnings.catch_warnings():
        warnings.simplefilter("error", RatingsConvergenceWarning)
        assert _solve(_round_robin(), max_iter=0).height == 3


def test_the_label_ends_the_warning() -> None:
    """A caller's ``label`` (the season, for the league wrappers) says which solve warned."""
    with pytest.warns(RatingsConvergenceWarning, match=r"returning the last iterate \(season 2024\)$"):
        _solve(_isolated_pair_slate(), max_iter=100, label="season 2024")
