from __future__ import annotations

from typing import Dict

from sportsdataverse._codegen_runtime import _download_json
from sportsdataverse.dl_utils import download


def espn_mlb_pbp(game_id: int, raw: bool = False, **kwargs: object) -> Dict:
    """espn_mlb_pbp - pull the full ESPN game-summary payload for one MLB game.

    Wraps the Site v2 endpoint::

        https://site.api.espn.com/apis/site/v2/sports/baseball/mlb/summary?event={game_id}

    Args:
        game_id (int): ESPN game id (the "event id"). Obtainable from
            :func:`espn_mlb_schedule`.
        raw (bool): No effect: the full nested payload is returned either way. For tidy frames call
            :func:`espn_mlb_summary`, whose ``plays`` frame has one row per pitch, play result and other ESPN line.

    Returns:
        Dict: The Site v2 summary payload. Top-level keys typically include
        ``header``, ``boxscore``, ``plays``, ``leaders``, ``scoringPlays``,
        ``gameInfo``, ``winprobability``, ``pickcenter``, ``news``, ``videos``,
        ``standings``, ``article``, ``seasonseries``, ``broadcasts``,
        ``predictor``.

    Example:
        Pull a single game's raw feed (Opening Day 2024)::

            from sportsdataverse.mlb import espn_mlb_pbp
            game = espn_mlb_pbp(game_id=401569461, raw=True)
            sorted(game.keys())
            print(game.get("header", {}).get("competitions", [{}])[0].get("date"))

        Iterate the plays array::

            plays = game.get("plays") or []
            print(f"{len(plays)} plays")
            for p in plays[:3]:
                print(p.get("text"))

    See Also:
        :func:`espn_mlb_summary`: the same payload as tidy frames (``plays``, ``boxscore_team``,
        ``boxscore_player``, ...). ESPN's ``outs`` is not the count after the play in every game: some games
        carry the half-inning's last count on every row, and runner plays often carry 0.
    """
    url = f"https://site.api.espn.com/apis/site/v2/sports/baseball/mlb/summary?event={game_id}"
    payload = _download_json(download, url, **kwargs)
    return payload
