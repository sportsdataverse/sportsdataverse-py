"""Replay complete games in feed order, including events with no possession."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse._espn_basketball_pbp import enrich_release_pbp
from sportsdataverse.mbb import helper_mbb_play_by_play
from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp
from sportsdataverse.nba.nba_play_by_play import helper_nba_play_by_play
from sportsdataverse.scrape.ncaa.parse import wbb_period_model

FIX = Path(__file__).parent / "fixtures"
STARTS = FIX / "basketball_possession_starts"
GAMES = {
    "280382739": STARTS / "mbb_final_280382739.json.gz",
    "280362633": STARTS / "mbb_final_280362633.json.gz",
    "400578575": FIX / "espn/basketball_pbp/final/nba_final_400578575.json.gz",
    "6388905": FIX / "ncaa/qualifiers/pbp_6388905.html.gz",
    "5733807": FIX / "ncaa/bigballr/html/pbp_5733807.html",
}


def _replay(game: str) -> pl.DataFrame:
    path = GAMES[game]
    content = gzip.decompress(path.read_bytes()) if path.suffix == ".gz" else path.read_bytes()
    if ".html" in path.suffixes:
        model = wbb_period_model("2025") if game == "5733807" else (2, 1200, 300)
        frame = parse_ncaa_bb_game_pbp(content.decode(), game, period_model=model)
        keys = ["period", "clock", "event_description", "event_team", "poss_team", "poss_num"]
    else:
        final = json.loads(content)
        parser = helper_nba_play_by_play if path.name.startswith("nba_") else helper_mbb_play_by_play
        frame = enrich_release_pbp(parser(final), final)
        keys = ["period_number", "clock_display_value", "id", "team_id", "offense_team_id", "possession_number"]
    period, clock, event, team, offense, possession = keys
    return frame.select(
        pl.col("game_id").cast(pl.String),
        pl.col(period).cast(pl.Int32).alias("period"),
        pl.col(clock).alias("clock"),
        pl.col(event).cast(pl.String).alias("event"),
        pl.col(team).cast(pl.String).alias("team"),
        pl.col(offense).cast(pl.String).alias("offense"),
        pl.col(possession).cast(pl.Int32).alias("possession"),
        "possession_start_type",
        "seconds_into_possession",
        "is_ato",
    )


@pytest.mark.parametrize("game", GAMES)
def test_possession_boundaries_match_the_capture(game: str) -> None:
    expected = pl.read_parquet(STARTS / "starts.parquet").filter(game_id=game)
    actual = _replay(game)
    assert_frame_equal(actual, expected, check_exact=True)


def test_hand_checked_possession_starts() -> None:
    """Keep key feed readings independent of any future snapshot refresh."""
    starts = pl.read_parquet(STARTS / "starts.parquet")
    cases = [
        # First shot after an unpaired steal, three seconds after the steal itself.
        ("280382739", 11, "2674", "after_live_ball_turnover", 3.0, False),
        # The board, timeout, technical pair and subsequent three share a possession.
        ("280382739", 84, "2739", "after_def_rebound", 0.0, True),
        # Both teams shoot at the same clock. The second side gets its own possession.
        ("280362633", 111, "2633", "after_made_ft", 0.0, False),
        # NCAA held ball at 1:09 in overtime, timeout on the new possession at 1:05.
        ("6388905", 156, "Pepperdine", "after_jump_ball", 4.0, True),
    ]
    for game, number, offense, kind, elapsed, ato in cases:
        rows = starts.filter(game_id=game, possession=number)
        assert rows.select("offense", "possession_start_type", "seconds_into_possession", "is_ato").row(0) == (
            offense,
            kind,
            elapsed,
            ato,
        )
    retained = starts.filter(game_id="280382739", possession=84)
    assert retained["seconds_into_possession"].to_list() == [0, 3, 3, 3, 3, 18, 50]
