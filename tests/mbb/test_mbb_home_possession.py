"""``home_possession``: who has the ball after each college play (the college in-game WP's possession input).

Real games only, from the 2025 training season: ``possession_game_2025_401706219.parquet`` (MBB, MSM vs
QUIN) and ``possession_game_2025_401721636.parquet`` (WBB, with substitution rows), each one full game from the
``espn_<lg>_pbp`` release with the columns the feature reads plus ``text``.

Mutation check (2026-12-02): giving the ball to the event team after a made shot, turnover or free throw
(``.then(side)`` for ``.then(-side)``) turns ``test_opening_plays_read_by_hand`` and both
``test_agrees_with_the_next_offensive_action`` cases red.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_game_predict import _home_possession, in_game_features, mbb_in_game_win_prob

FIX = Path(__file__).resolve().parents[1] / "fixtures"
GAMES = {
    "mbb": FIX / "mbb_prediction" / "possession_game_2025_401706219.parquet",
    "wbb": FIX / "wbb_prediction" / "possession_game_2025_401721636.parquet",
}


def _game(lg: str) -> pl.DataFrame:
    return pl.read_parquet(GAMES[lg]).sort("game_play_number")


def test_opening_plays_read_by_hand() -> None:
    """The first 26 plays of MSM (home) vs QUIN, checked against the play text."""
    g = _game("mbb").head(26)
    got = list(zip(g["text"].str.slice(0, 22).to_list(), _home_possession(g).to_list()))
    want = [
        0,  # Otieno (QUIN) missed: rebound pending
        1,  # Keyes (MSM) defensive rebound
        -1,  # Keyes made three: QUIN ball
        0,  # Zimmerman (QUIN) missed
        -1,  # Otieno offensive rebound
        -1,  # foul: unchanged
        1,  # Reyes (QUIN) made layup: MSM ball
        -1,  # Keyes made three
        1,  # Zimmerman made jumper
        0,  # Keyes missed layup
        1,  # Adebayo (MSM) offensive rebound
        -1,  # Adebayo made tip
        1,  # Otieno made three
        0,  # Lipscomb missed three
        -1,  # Otieno defensive rebound
        0,  # Monroe missed layup
        1,  # Lipscomb (MSM) defensive rebound
        -1,  # Adebayo made jumper
        -1,  # foul: unchanged
        -1,  # TV timeout: unchanged
        -1,  # technical foul: unchanged
        1,  # Reyes (QUIN) turnover: MSM ball
        1,  # technical foul: unchanged
        -1,  # Hobbs (MSM) turnover: QUIN ball
        -1,  # Otieno made free throw, the first of two: QUIN keeps the ball for the second
        1,  # Otieno made free throw, the second (the play before is his free throw): MSM ball
    ]
    assert [v for _, v in got] == want, got


@pytest.mark.parametrize("lg", sorted(GAMES))
def test_agrees_with_the_next_offensive_action(lg: str) -> None:
    """Where the state is known, its side is the team that next shoots or turns the ball over.

    Observed: 0.941 (MBB) / 0.888 (WBB) of 220 / 409 known plays (0.918 / 0.875 when every free throw gave
    the ball over, before the trip-end rule). The event-team flag ``home_has_ball``
    agrees on 0.440 / 0.463 of plays: worse than a coin, the defect this feature replaces.
    """
    g = _game(lg)
    side = pl.when(pl.col("team_id") == pl.col("home_team_id")).then(1).otherwise(-1)
    offense = (pl.col("shooting_play") == True) | pl.col("type_text").str.contains("Turnover")  # noqa: E712
    nxt = (
        pl.when(offense & pl.col("team_id").is_not_null())
        .then(side)
        .otherwise(None)
        .shift(-1)
        .backward_fill()
        .over("game_id", "period_number")
    )
    g = g.with_columns(_home_possession(g), nxt=nxt, event=side).filter(pl.col("nxt").is_not_null())
    known = g.filter(pl.col("home_possession") != 0)
    assert known.height >= 0.7 * g.height
    assert (known["home_possession"] == known["nxt"]).mean() >= 0.85
    flagged = g.filter(pl.col("team_id").is_not_null())
    assert (flagged["event"] == flagged["nxt"]).mean() < 0.5


@pytest.mark.parametrize("lg", sorted(GAMES))
def test_causal_every_prefix_matches_the_full_game(lg: str) -> None:
    """A live game's latest play gets the value the finished game gives it (no look-ahead)."""
    g = _game(lg)
    full = _home_possession(g).to_list()
    for k in range(1, g.height + 1, 7):
        assert _home_possession(g.head(k)).to_list() == full[:k]


def test_state_does_not_carry_across_games() -> None:
    """Two games in one frame: the second starts unknown, whatever the first ended on."""
    cols = ["game_id", "team_id", "home_team_id", "type_text", "scoring_play", "shooting_play"]
    # the first game cut after its first known state (a game's own last row, End Game, resets it)
    a = _game("mbb").select(cols).head(2)
    assert _home_possession(a).to_list()[-1] == 1
    # the second game's plays all keep the state (fouls), so any carried-over value would show
    b = (
        _game("wbb")
        .select(cols)
        .with_columns(
            pl.lit("PersonalFoul").alias("type_text"),
            pl.lit(False).alias("scoring_play"),
            pl.lit(False).alias("shooting_play"),
        )
    )
    out = _home_possession(pl.concat([a, b])).to_list()
    assert out[: a.height] == _home_possession(a).to_list()
    assert set(out[a.height :]) == {0}
    # without game_id the frame is one game, and the state does carry: the column is what separates them
    assert set(_home_possession(pl.concat([a, b]).drop("game_id")).to_list()[a.height :]) == {1}


def test_plays_with_no_team_set_no_side() -> None:
    """A team-less play (null, or the 0 the score rows use) never names a side or ends a free-throw trip.

    Mutation check (2026-12-02): dropping the ``0`` sentinel turns the last row's 0 into 1, and dropping
    ``prev_known`` reads the team-less made shot as the shooter's own, so his free throw ends the trip (-1).
    """
    rows = pl.DataFrame(
        {
            "game_id": [1, 1, 1, 1],
            "team_id": [10, None, 10, 0],
            "home_team_id": [10, 10, 10, 10],
            "type_text": ["Steal", "JumpShot", "MadeFreeThrow", "Lost Ball Turnover"],
            "scoring_play": [False, True, True, False],
            "shooting_play": [False, True, True, False],
        },
        schema_overrides={"team_id": pl.Int32, "home_team_id": pl.Int32},
    )
    assert _home_possession(rows).to_list() == [
        1,  # home steal
        0,  # a made shot with no team: whose ball is unknown
        1,  # the shooter's free throw after a team-less play: not read as his trip's end, he keeps the ball
        0,  # a team-less turnover (team 0): unknown, not the away side
    ]


def test_missing_play_columns_read_as_unknown() -> None:
    g = _game("mbb").drop("scoring_play")
    with pytest.warns(UserWarning, match="scoring_play"):
        assert set(_home_possession(g).to_list()) == {0}
    feats = in_game_features(_game("mbb"), 0.6)
    assert feats.schema["home_possession"] == pl.Int8
    assert set(feats["home_possession"].unique().to_list()) == {-1, 0, 1}


@pytest.mark.parametrize(("lg", "league"), [("mbb", "mens"), ("wbb", "womens")])
def test_serving_path_reads_possession(lg: str, league: str) -> None:
    """The shipped booster, through the public scorer, moves with possession on a real game.

    Dropping one play column zeroes ``home_possession`` with a warning, and the per-play WP then differs:
    the column reaches the model (a renamed ``shooting_play`` would not fail silently).
    """
    pytest.importorskip("xgboost")
    g = _game(lg)
    full = mbb_in_game_win_prob(g, 0.6, league=league)
    with pytest.warns(UserWarning, match="shooting_play"):
        blind = mbb_in_game_win_prob(g.drop("shooting_play"), 0.6, league=league)
    assert set(full["home_possession"].unique().to_list()) == {-1, 0, 1}
    assert set(blind["home_possession"].unique().to_list()) == {0}
    moved = (full["home_win_prob"] - blind["home_win_prob"]).abs()
    assert (moved > 1e-6).mean() > 0.5, moved.describe()
