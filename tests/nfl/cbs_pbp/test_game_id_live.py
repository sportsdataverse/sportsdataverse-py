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

import json
from typing import Any

from sportsdataverse._codegen_runtime import _check_status
from sportsdataverse.dl_utils import download
from sportsdataverse.nfl.cbs_pbp.game_id import _resolve_cbs_game_id
from sportsdataverse.providers.cbs import cbs_game_scoring_plays
from sportsdataverse.providers.cbs.cbs_napi_runtime import _access_token
from tests.conftest import skip_if_no_live, skip_on_transient_network_error


@skip_if_no_live
def test_the_scraped_nfl_game_id_is_the_napi_id_and_fetches_plays():
    """CLE @ JAX, 2026 week 1: the id scraped from the live week scoreboard is the NAPI game id.

    Resolving from the live scoreboard exercises the new Next.js markup regex, and asserting the
    known id (``50029216``, the game with a committed NAPI oracle) proves the scraped value is the
    real game id rather than some other id on the page. Fetching its scoring plays and finding them
    non-empty closes the chain the offline test can't: scoreboard id -> correct game's plays.
    """
    # The resolver swallows a failed scoreboard fetch and returns None (an outage is a "miss"),
    # so a transient CBS failure would surface here as a bare AssertionError the conftest hook
    # cannot classify as a network problem. Record the swallowed exception via a transport shim
    # and route it through the repo's transient-skip helper before asserting, so only a page that
    # WAS fetched and resolved to the wrong id fails main.
    transient: list[BaseException] = []

    def _recording_transport(*args: Any, **kwargs: Any) -> Any:
        try:
            response = download(*args, **kwargs)
            # download() RETURNS the last 429/5xx once its retries are spent; raise it like a dropped connection
            _check_status(kwargs["url"], response.status_code)
            return response
        except Exception as exc:  # noqa: BLE001 -- recorded, then re-raised for the resolver to swallow
            transient.append(exc)
            raise

    cbs_id, provenance = _resolve_cbs_game_id(
        2026,
        2,
        1,
        home_espn_team_id="30",
        away_espn_team_id="5",
        kickoff_utc="2026-09-13T17:00Z",
        transport=_recording_transport,
    )
    if cbs_id is None and transient:
        skip_on_transient_network_error(transient[-1])  # skips iff 429/5xx/timeout/dropped; else falls through
    assert cbs_id == "50029216", f"live scoreboard resolved {cbs_id!r} (provenance={provenance})"

    plays = cbs_game_scoring_plays(int(cbs_id))
    assert plays.height > 0, "the scraped NAPI id returned an empty scoring-plays body"

    # The harvester persists the raw body to disk, so confirm NAPI does not echo the access_token
    # query param back into a meta/request block -- the one token-leak vector the offline redaction
    # guards (logs, exceptions, cache keys) cannot cover, checked here on the nightly cron. Check the
    # EFFECTIVE token (_access_token() honors SDV_PY_CBS_ACCESS_TOKEN), so a leaked replacement is caught too.
    token = _access_token()
    raw = cbs_game_scoring_plays(int(cbs_id), return_parsed=False)
    if token:  # anonymous mode (empty/unset token) has nothing to leak
        assert token not in json.dumps(raw), "NAPI echoed the access_token into the stored body"
