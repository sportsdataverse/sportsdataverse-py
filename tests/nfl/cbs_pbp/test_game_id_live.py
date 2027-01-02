"""Live end-to-end guard for the NFL CBS game-id resolution path.

The offline suite (``test_to_espn_summary.py``) proves the new-markup ``_CARD_RE`` *extracts*
a string id from a committed scoreboard fixture, but it cannot prove that the extracted id is
CBS's NAPI **game** id (and not, say, a content/article id) — that is a property of CBS's live
id namespace, so it needs the network. Around 2026-12 the old ``data-enhanced`` card markup
disappeared and the old regex matched nothing, which silently resolved every NFL game to
``None`` and harvested 0 plays; this test is the standing guard against that class recurring.

Network, so ``@skip_if_no_live`` (env ``SDV_PY_LIVE_TESTS=1`` — set by the nightly cron and
manual live runs, never on PRs). The conftest transient-skip hook turns a CBS outage into a
skip, not a red main.
"""

from __future__ import annotations

from sportsdataverse.nfl.cbs_pbp.game_id import _resolve_cbs_game_id
from sportsdataverse.providers.cbs import cbs_game_scoring_plays
from tests.conftest import skip_if_no_live


@skip_if_no_live
def test_the_scraped_nfl_game_id_is_the_napi_id_and_fetches_plays():
    """CLE @ JAX, 2026 week 1: the id scraped from the live week scoreboard is the NAPI game id.

    Resolving from the live scoreboard exercises the new Next.js markup regex, and asserting the
    known id (``50029216``, the game with a committed NAPI oracle) proves the scraped value is the
    real game id rather than some other id on the page. Fetching its scoring plays and finding them
    non-empty closes the chain the offline test can't: scoreboard id -> correct game's plays.
    """
    cbs_id, provenance = _resolve_cbs_game_id(
        2026, 2, 1, home_espn_team_id="30", away_espn_team_id="5", kickoff_utc="2026-09-13T17:00Z"
    )
    assert cbs_id == "50029216", f"live scoreboard resolved {cbs_id!r} (provenance={provenance})"

    plays = cbs_game_scoring_plays(int(cbs_id))
    assert plays.height > 0, "the scraped NAPI id returned an empty scoring-plays body"
