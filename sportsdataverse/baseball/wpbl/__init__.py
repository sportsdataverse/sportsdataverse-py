"""Women's Pro Baseball League wrappers over the league's own stats feed (flat-API family ``wpbl``).

Runtime only: each function sends its requests when you call it. A game's line score, batting, pitching, fielding,
plays and pitches are six readings of one answer, so ask for the raw box score once and parse it as often as you like::

    from sportsdataverse.baseball.wpbl import (
        parse_wpbl_pitches,
        parse_wpbl_play_by_play,
        wpbl_play_by_play,
        wpbl_schedule,
    )

    games = wpbl_schedule()
    final = games.filter(games["is_final"])
    raw = wpbl_play_by_play(game_id=final["game_id"][0], return_parsed=False)
    plays, pitches = parse_wpbl_play_by_play(raw), parse_wpbl_pitches(raw)
"""

from __future__ import annotations

from sportsdataverse.baseball.wpbl import wpbl as _api
from sportsdataverse.baseball.wpbl import wpbl_parsers as _parsers
from sportsdataverse.baseball.wpbl.wpbl import *  # noqa: F401,F403
from sportsdataverse.baseball.wpbl.wpbl_parsers import *  # noqa: F401,F403

__all__ = [*_api.__all__, *_parsers.__all__]
