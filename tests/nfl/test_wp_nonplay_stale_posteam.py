"""Non-play rows with a stale ``posteam`` must not flip ``home_wp`` (nflfastR #606).

``wp`` on a non-play row (``END QUARTER 2``, a weather-delay note) is filled up from the next play.
The team that ``wp`` belongs to has to come from that same row. Our producer leaves the first half's
last possession team on ``END QUARTER 2``, while the next row is the second-half kickoff, which
belongs to the other team. Orienting by the row's own ``posteam`` inverted ``home_wp`` /
``vegas_home_wp`` there (58 rows in released 2026, 80 in 2025) and gave the play before it a
``wpa`` of about -0.4.

Fixture: two real games from the released ``nfl_model_pbp`` 2026 asset, with the released derived
columns (``released_*``) and nflverse's (``nflverse_*``) alongside; see ``fixtures/README.md``.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.ep_wp import _add_wp_post, _derive_wpa

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "nfl_model_pbp" / "nonplay_stale_posteam_2026.parquet"
DERIVED = ("home_wp", "vegas_home_wp", "wpa", "home_wp_post", "away_wp_post")


@pytest.fixture(scope="module")
def games() -> pl.DataFrame:
    raw = pl.read_parquet(FIXTURE)
    inputs = raw.drop([c for c in raw.columns if c.startswith(("released_", "nflverse_"))])
    out = _add_wp_post(_derive_wpa(inputs))
    keep = raw.select("game_id", "play_id", *[c for c in raw.columns if c.startswith(("released_", "nflverse_"))])
    return out.join(keep, on=["game_id", "play_id"], how="left").sort("game_id", "play_id")


def _halftime(df: pl.DataFrame) -> pl.DataFrame:
    return df.filter(pl.col("desc") == "END QUARTER 2")


def test_fixture_reproduces_the_released_inversion(games: pl.DataFrame) -> None:
    """Guard on the fixture itself: the released rows carry the stale team and the flipped value."""
    h = games.with_columns(next_posteam=pl.col("posteam").shift(-1).over("game_id")).pipe(_halftime)
    assert h.height == 2
    assert (h["posteam"] != h["next_posteam"]).all()  # the first half's team, not the kickoff's
    assert ((h["released_home_wp"] - h["nflverse_home_wp"]).abs() > 0.3).all()


def test_halftime_row_takes_the_next_plays_orientation(games: pl.DataFrame) -> None:
    nxt = games.with_columns(
        [pl.col(c).shift(-1).over("game_id").alias(f"next_{c}") for c in ("home_wp", "vegas_home_wp")]
    )
    h = _halftime(nxt)
    assert (h["home_wp"] - h["next_home_wp"]).abs().max() < 1e-12
    assert (h["vegas_home_wp"] - h["next_vegas_home_wp"]).abs().max() < 1e-12


def test_nonplay_home_wp_agrees_with_nflverse(games: pl.DataFrame) -> None:
    """Our wp model differs from nflfastR's by ~0.015 a play; an inversion differs by ~0.4."""
    nonplay = games.filter(
        pl.col("play_type").is_null() & pl.col("home_wp").is_not_null() & pl.col("nflverse_home_wp").is_not_null()
    )
    assert nonplay.height >= 10
    assert (nonplay["home_wp"] - nonplay["nflverse_home_wp"]).abs().max() < 0.1


def test_wpa_around_halftime_is_not_absurd(games: pl.DataFrame) -> None:
    before = games.with_columns(nxt_desc=pl.col("desc").shift(-1).over("game_id")).filter(
        (pl.col("nxt_desc") == "END QUARTER 2") & pl.col("wpa").is_not_null()
    )
    assert before.height == 2
    assert (before["wpa"] - before["nflverse_wpa"]).abs().max() < 0.1
    assert _halftime(games)["wpa"].abs().max() < 1e-8


def test_wp_post_uses_the_same_team_as_wpa(games: pl.DataFrame) -> None:
    """home_wp_post = home_wp +/- wpa by the team wpa is relative to, so it lands on the next row's home_wp."""
    h = games.with_columns(next_home_wp=pl.col("home_wp").shift(-1).over("game_id")).pipe(_halftime)
    assert (h["home_wp_post"] - h["next_home_wp"]).abs().max() < 1e-8
