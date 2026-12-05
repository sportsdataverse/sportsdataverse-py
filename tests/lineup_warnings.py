"""The exact ``LineupTotalsWarning`` each committed corpus raises, for modules that test other things.

``pytest.ini`` turns every warning into an error and wants an incidental one filtered by its exact
message. :func:`sportsdataverse.nba.nba_game_impact.nba_impact_rows` warns on the published games
whose five-man lineups do not add up; these filters ignore that warning only when it names exactly
the known games of a corpus, so a new game in any of them still fails the suite.
``tests/nba/test_nba_lineup_totals.py`` asserts the same game sets against ``nba_lineup_totals_check``.
"""

from __future__ import annotations

import re

import pytest

#: bb_game_impact / bb_game_stints NBA 2025: lineups list fewer than five distinct players for a stretch.
IMPACT_SHORT_GAMES = ("0022500559", "0022500632")
#: bb_lineup_seasons: the published 2024-25 NBA and 2025 WNBA games whose units do not add up.
LINEUP_SEASONS_SHORT_GAMES = {
    "nba": (
        "0022400078",
        "0022400249",
        "0022400422",
        "0022400433",
        "0022400522",
        "0022400565",
        "0022400656",
        "0022400685",
        "0022400826",
        "0022400849",
        "0022401088",
    ),
    "wnba": ("1022500218",),
}


def ignore_lineup_totals_warning(game_ids: tuple[str, ...]) -> pytest.MarkDecorator:
    """A filter that ignores the warning naming exactly ``game_ids`` (one team-game each), nothing else.

    Args:
        game_ids: The games the warning names, in the sorted order it lists them.

    Returns:
        A ``pytest.mark.filterwarnings`` mark for the whole message, anchored at its end.
    """
    message = (
        f"{len(game_ids)} team-game(s) in {len(game_ids)} game(s) whose five-man lineups do not add up to "
        f"the team's points, possessions or minutes (see nba_lineup_totals_check): {', '.join(game_ids)}"
    )
    # pytest splits a filter on ':', so the message's own colon is written as a regex escape.
    pattern = re.escape(message).replace(":", r"\x3a")
    return pytest.mark.filterwarnings(f"ignore:{pattern}$:sportsdataverse.errors.LineupTotalsWarning")


IGNORE_IMPACT_SHORT = ignore_lineup_totals_warning(IMPACT_SHORT_GAMES)
IGNORE_LINEUP_SEASONS_SHORT = {lg: ignore_lineup_totals_warning(ids) for lg, ids in LINEUP_SEASONS_SHORT_GAMES.items()}
