from __future__ import annotations

import json
import os
import re
from typing import Any as _Any

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse._espn_basketball_pbp import release_frame as _release_frame
from sportsdataverse._espn_basketball_pbp import club_team_ids as _club_team_ids
from sportsdataverse._espn_basketball_pbp import hoopr_coordinates as _hoopr_coordinates
from sportsdataverse._espn_basketball_pbp import period_end_seconds as _period_end_seconds
from sportsdataverse._espn_basketball_pbp import pickcenter_odds as _pickcenter_odds
from sportsdataverse._espn_basketball_pbp import team_timeout_called as _team_timeout_called
from sportsdataverse._codegen_runtime import _download_json
from sportsdataverse._parser_common import _json_normalize
from sportsdataverse.dl_utils import download, flatten_json_iterative
from sportsdataverse.wnba.wnba_play_by_play import helper_wnba_play_by_play


def espn_wnba_pbp(
    game_id: int,
    raw: bool = False,
    return_parsed: bool = True,
    return_as_pandas: bool = False,
    order_repairs: bool = False,
    v3_placement: bool = False,
    **kwargs: object,
) -> pl.DataFrame | pd.DataFrame | dict[str, _Any]:
    """espn_wnba_pbp() - Pull one game's play-by-play from ESPN's `wnba/summary` endpoint.

    By default the plays come back as the frame the ``espn_wnba_pbp`` release publishes (what
    :func:`~sportsdataverse.wnba.load_wnba_pbp` reads): snake_case columns, Int32 team / athlete /
    game ids, the Int64 play ``id`` and its ``play_id`` copy, sub-second Float64 clocks,
    ``game_date`` / ``game_date_time``, the wehoop shot coordinates, ``athlete_name_{1,2,3}``, and
    ``home_score`` / ``away_score`` rebuilt from the scoring plays when that reproduces the final
    (``score_source`` says which).

    Args:
        game_id (int): Unique game_id, can be obtained from wnba_schedule().
        raw (bool): If True, returns the raw json from the API endpoint (wins over
            ``return_parsed``).
        return_parsed (bool): If True (default), returns the release play-by-play frame. If
            False, returns the game dictionary (the shape before 0.2.0, which
            ``helper_wnba_play_by_play`` / ``helper_wnba_team_box`` / ``helper_wnba_player_box``
            and ``game_page_frames`` read).
        return_as_pandas (bool): If True, returns the frame as pandas instead of polars. Ignored
            with ``raw=True`` or ``return_parsed=False``, which return a dict.
        order_repairs (bool): If True, apply the in-tick order repairs R1 / R2
            (:func:`~sportsdataverse.basketball.espn_order_repairs.repair_espn_pbp_order`; see
            ``helper_wnba_play_by_play``). Default False returns ESPN's array order, as the release does.
        v3_placement (bool): If True, place the rows inside each clock tick by the stats.wnba.com v3
            event order (:func:`~sportsdataverse.basketball.espn_v3_placement.place_espn_by_v3`; see
            ``helper_wnba_play_by_play``), falling back to R1 / R2. Reads the season's v3 release and
            schedule crosswalk. A game whose ESPN scores are kept or patched (``score_source`` ``"espn"`` / ``"patched"``)
            stays in array order even where placement or a repair would move a row (``order_source``
            ``"espn_array+scores_kept"``). Default False.

    Returns:
        pl.DataFrame: One row per play, columns (in order) and dtypes as the release
        (``load_wnba_pbp``), the labeled actor roles
        (``{role}_player_id`` / ``{role}_player_name`` for the shooter, assist, block, steal,
        turnover, foul, rebound, sub in / out and jump-ball winner / loser / recoverer) and
        ``shot_distance`` (feet) among them, then any column the release lacks; a pandas frame with
        ``return_as_pandas=True``.
        Zero rows, with every column of the release, when ESPN has 10 or fewer plays for the game (wehoop
        returns NULL), or marks it ``playByPlaySource == "none"`` and its plays do not reach the final score.
        With ``order_repairs=True``, the rows in the repaired order, with ``order_index`` (Int64),
        ``order_repair`` and ``order_source`` (String) where the release has them (a zero-row frame always has them).
        With ``v3_placement=True``, the rows in the placed order, with those three and ``v3_game_id`` (String)
        and ``v3_action_number`` (Int64) after ``score_source``.
        A game with no betting line has null spread, home-favorite and home-team-spread
        values on every play and the spread-available flag False, never a default line.

        With ``return_parsed=False``, a dictionary of game data with keys: "gameId", "plays",
        "winprobability", "boxscore", "header", "format", "broadcasts", "videos", "playByPlaySource",
        "standings", "article", "leaders", "seasonseries", "timeouts", "pickcenter", "againstTheSpread",
        "odds", "predictor", "espnWP", "gameInfo", "teamInfo", "season".

    Raises:
        NoDataError: When ESPN has no summary for ``game_id`` (a 404).
        AssetFetchError: When a fetch fails (a 403, a rate limit, an exhausted retry budget): the ESPN
            summary, or with ``v3_placement`` the v3 release or the schedule crosswalk.
        ValueError: With ``v3_placement``, when the release's game id columns are not the documented
            dtypes (a float ESPN id, or a v3 id that is not the zero-padded String).

    Example:
        Pull a single game's play-by-play::

            from sportsdataverse.wnba import espn_wnba_pbp
            plays = espn_wnba_pbp(game_id=401620238)  # MIN at CON, 2024-05-23
            print(plays.shape)
            print(plays.select(["period_number", "clock_display_value", "type_text", "text"]).head(5))

        As pandas::

            plays_pd = espn_wnba_pbp(game_id=401620238, return_as_pandas=True)

        The game dictionary (box score, header, pickcenter, ...)::

            game = espn_wnba_pbp(game_id=401620238, return_parsed=False)
            list(game.keys())  # ['gameId', 'plays', 'winprobability', ...]

        Fetch the unparsed payload for custom downstream parsing::

            raw = espn_wnba_pbp(game_id=401620238, raw=True)
            sorted(raw.keys())[:5]  # raw ESPN summary keys, no flattening

        See Also:
            * `wehoop`_ — R sister package; mirrors this surface
            * `nba_api`_ — alternative Python source for NBA/WNBA stats endpoints
            * `hoopR`_ — companion R package for men's basketball

        .. _wehoop: https://wehoop.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    # play by play
    # play by play
    pbp_txt: dict[str, _Any] = {"timeouts": {}}
    # summary endpoint for pickcenter array
    summary_url = f"https://site.api.espn.com/apis/site/v2/sports/basketball/wnba/summary?event={game_id}"
    summary = _download_json(download, summary_url, **kwargs)

    incoming_keys_expected = [
        "boxscore",
        "format",
        "gameInfo",
        "leaders",
        "seasonseries",
        "broadcasts",
        "predictor",
        "pickcenter",
        "againstTheSpread",
        "odds",
        "winprobability",
        "header",
        "plays",
        "article",
        "videos",
        "standings",
        "teamInfo",
        "espnWP",
        "season",
        "timeouts",
    ]
    dict_keys_expected = ["boxscore", "format", "gameInfo", "predictor", "article", "header", "season", "standings"]
    # array_keys_expected = [
    #     "plays",
    #     "seasonseries",
    #     "videos",
    #     "broadcasts",
    #     "pickcenter",
    #     "againstTheSpread",
    #     "odds",
    #     "winprobability",
    #     "teamInfo",
    #     "espnWP",
    #     "leaders",
    # ]
    if raw:
        # reorder keys in raw format, appending empty keys which are defined later to the end
        pbp_json = {}
        for k in incoming_keys_expected:
            if k in summary.keys():
                pbp_json[k] = summary[k]
            else:
                pbp_json[k] = {} if k in dict_keys_expected else []
        return pbp_json

    for k in incoming_keys_expected:
        if k in summary.keys():
            pbp_txt[k] = summary[k]
        else:
            pbp_txt[k] = {} if k in dict_keys_expected else []

    for k in ["news", "shop"]:
        pbp_txt.pop(f"{k}", None)

    game = helper_wnba_pbp(game_id, pbp_txt)
    if not return_parsed:
        return game
    plays = helper_wnba_play_by_play(game, order_repairs=order_repairs, v3_placement=v3_placement)
    plays = _release_frame(plays, game, "load_wnba_pbp")
    # the release loader's conversion, so nullable ids stay integer (a plain to_pandas() makes them float)
    return plays.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else plays


def wnba_pbp_disk(game_id: int | str, path_to_json: str | os.PathLike[str]) -> dict[str, _Any]:
    """Read a saved ESPN WNBA play-by-play payload from disk.

    Args:
        game_id: The ESPN game id; the file read is ``{game_id}.json``.
        path_to_json: The directory holding the saved payloads.

    Returns:
        dict: The payload exactly as saved (the raw ESPN summary JSON), ready for
            ``helper_wnba_pbp``.

    Raises:
        FileNotFoundError: There is no ``{game_id}.json`` in ``path_to_json``.
    """
    with open(os.path.join(path_to_json, f"{game_id}.json"), encoding="utf-8") as json_file:
        pbp_txt = json.load(json_file)
    return pbp_txt


def helper_wnba_pbp(game_id: int | str, pbp_txt: dict[str, _Any]) -> dict[str, _Any]:
    init = helper_wnba_pickcenter(pbp_txt)
    pbp_txt, init = helper_wnba_game_data(pbp_txt, init)
    # ESPN writes playByPlaySource "none" on some games it still sends plays for; keep them here, and
    # helper_wnba_play_by_play leaves the game out when they do not reach the final score
    if pbp_txt.get("plays"):
        pbp_txt = helper_wnba_pbp_features(game_id, pbp_txt, init)
    else:
        pbp_txt["plays"] = pl.DataFrame()
        pbp_txt["timeouts"] = {
            init["homeTeamId"]: {"1": [], "2": []},
            init["awayTeamId"]: {"1": [], "2": []},
        }
    return {
        "gameId": game_id,
        "plays": pbp_txt["plays"].to_dicts(),
        "winprobability": np.array(pbp_txt["winprobability"]).tolist(),
        "boxscore": pbp_txt["boxscore"],
        "header": pbp_txt["header"],
        "format": pbp_txt["format"],
        "broadcasts": np.array(pbp_txt["broadcasts"]).tolist(),
        "videos": np.array(pbp_txt["videos"]).tolist(),
        "playByPlaySource": pbp_txt["playByPlaySource"],
        "standings": pbp_txt["standings"],
        "article": pbp_txt.get("article", {}),  # a live game has no recap yet
        "leaders": np.array(pbp_txt["leaders"]).tolist(),
        "seasonseries": np.array(pbp_txt["seasonseries"]).tolist(),
        "timeouts": pbp_txt["timeouts"],
        "pickcenter": np.array(pbp_txt["pickcenter"]).tolist(),
        "againstTheSpread": np.array(pbp_txt["againstTheSpread"]).tolist(),
        "odds": np.array(pbp_txt["odds"]).tolist(),
        "predictor": pbp_txt.get("predictor", {}),
        "espnWP": np.array(pbp_txt.get("espnWP", [])).tolist(),
        "gameInfo": pbp_txt["gameInfo"],
        "teamInfo": np.array(pbp_txt["teamInfo"]).tolist(),
        "season": np.array(pbp_txt["season"]).tolist(),
    }


def helper_wnba_game_data(pbp_txt: dict[str, _Any], init: dict[str, _Any]) -> tuple[dict[str, _Any], dict[str, _Any]]:
    pbp_txt["timeouts"] = {}
    pbp_txt["teamInfo"] = pbp_txt["header"]["competitions"][0]
    pbp_txt["season"] = pbp_txt["header"]["season"]
    pbp_txt["playByPlaySource"] = pbp_txt["header"]["competitions"][0]["playByPlaySource"]
    pbp_txt["boxscoreSource"] = pbp_txt["header"]["competitions"][0]["boxscoreSource"]
    pbp_txt["gameSpreadAvailable"] = init["gameSpreadAvailable"]
    pbp_txt["gameSpread"] = init["gameSpread"]
    pbp_txt["homeFavorite"] = init["homeFavorite"]
    spread = init["gameSpread"]
    pbp_txt["homeTeamSpread"] = None if spread is None else (abs(spread) if init["homeFavorite"] else -abs(spread))
    pbp_txt["overUnder"] = init["overUnder"]
    # Home and Away identification variables
    if pbp_txt["header"]["competitions"][0]["competitors"][0]["homeAway"] == "home":
        pbp_txt["header"]["competitions"][0]["home"] = pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]
        homeTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["id"])
        homeTeamMascot = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["name"])
        homeTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["location"])
        homeTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["abbreviation"])
        homeTeamNameAlt = re.sub("Stat(.+)", "St", homeTeamName)
        pbp_txt["header"]["competitions"][0]["away"] = pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]
        awayTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["id"])
        awayTeamMascot = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["name"])
        awayTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["location"])
        awayTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["abbreviation"])
        awayTeamNameAlt = re.sub("Stat(.+)", "St", awayTeamName)
    else:
        pbp_txt["header"]["competitions"][0]["away"] = pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]
        awayTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["id"])
        awayTeamMascot = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["name"])
        awayTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["location"])
        awayTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["abbreviation"])
        awayTeamNameAlt = re.sub("Stat(.+)", "St", awayTeamName)
        pbp_txt["header"]["competitions"][0]["home"] = pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]
        homeTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["id"])
        homeTeamMascot = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["name"])
        homeTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["location"])
        homeTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["abbreviation"])
        homeTeamNameAlt = re.sub("Stat(.+)", "St", homeTeamName)
    init["homeTeamId"] = homeTeamId
    init["homeTeamMascot"] = homeTeamMascot
    init["homeTeamName"] = homeTeamName
    init["homeTeamAbbrev"] = homeTeamAbbrev
    init["homeTeamNameAlt"] = homeTeamNameAlt
    init["awayTeamId"] = awayTeamId
    init["awayTeamMascot"] = awayTeamMascot
    init["awayTeamName"] = awayTeamName
    init["awayTeamAbbrev"] = awayTeamAbbrev
    init["awayTeamNameAlt"] = awayTeamNameAlt
    return pbp_txt, init


def helper_wnba_pbp_features(game_id: int | str, pbp_txt: dict[str, _Any], init: dict[str, _Any]) -> dict[str, _Any]:
    pbp_txt["plays_mod"] = []
    for play in pbp_txt["plays"]:
        p = flatten_json_iterative(play)
        pbp_txt["plays_mod"].append(p)
    pbp_txt["plays"] = pl.from_pandas(_json_normalize(pbp_txt, "plays_mod"))
    # hoopR / wehoop shot coordinates; ESPN's values kept as coordinate.{x,y}.raw (C-M20)
    pbp_txt["plays"] = _hoopr_coordinates(_club_team_ids(pbp_txt["plays"], pbp_txt), init["homeTeamId"])
    # WNBA played 2x20-minute halves through 2005 and switched to 10-minute
    # quarters in 2006 (OT is 5:00 in both eras). Pre-2006 ESPN's period IS
    # the half, so the half/seconds-remaining columns need era-aware math. The summary
    # format.regulation.periods field (2 = halves, 4 = quarters) is authoritative
    # when present; the season-year cutoff is the fallback.
    fmt = pbp_txt.get("format")
    reg_periods = (fmt.get("regulation") or {}).get("periods") if isinstance(fmt, dict) else None
    if reg_periods in (2, 4):
        is_halves_era = reg_periods == 2
    else:
        is_halves_era = int(pbp_txt["header"]["season"]["year"]) < 2006
    first_half_periods = 1 if is_halves_era else 2
    clock_sec = 60 * pl.col("clock.minutes") + pl.col("clock.seconds")
    if is_halves_era:
        half_expr = pl.when(pl.col("qtr") <= 1).then(1).otherwise(2)
        start_half_expr = clock_sec
        start_game_expr = pl.when(pl.col("qtr") == 1).then(1200 + clock_sec).otherwise(clock_sec)
    else:
        half_expr = pl.when(pl.col("qtr") <= 2).then(1).otherwise(2)
        start_half_expr = pl.when(pl.col("qtr").is_in([1, 3])).then(600 + clock_sec).otherwise(clock_sec)
        start_game_expr = (
            pl.when(pl.col("qtr") == 1)
            .then(1800 + clock_sec)
            .when(pl.col("qtr") == 2)
            .then(1200 + clock_sec)
            .when(pl.col("qtr") == 3)
            .then(600 + clock_sec)
            .otherwise(clock_sec)
        )
    pbp_txt["plays"] = (
        pbp_txt["plays"]
        .with_columns(
            game_id=pl.lit(game_id).cast(pl.Int32),
            id=(pl.col("id").cast(pl.Int64)),
            sequenceNumber=pl.col("sequenceNumber").cast(pl.Int32),
            season=pl.lit(pbp_txt["header"]["season"]["year"]).cast(pl.Int32),
            seasonType=pl.lit(pbp_txt["header"]["season"]["type"]),
            homeTeamId=pl.lit(init["homeTeamId"]).cast(pl.Int32),
            homeTeamName=pl.lit(init["homeTeamName"]),
            homeTeamMascot=pl.lit(init["homeTeamMascot"]),
            homeTeamAbbrev=pl.lit(init["homeTeamAbbrev"]),
            homeTeamNameAlt=pl.lit(init["homeTeamNameAlt"]),
            awayTeamId=pl.lit(init["awayTeamId"]).cast(pl.Int32),
            awayTeamName=pl.lit(init["awayTeamName"]),
            awayTeamMascot=pl.lit(init["awayTeamMascot"]),
            awayTeamAbbrev=pl.lit(init["awayTeamAbbrev"]),
            awayTeamNameAlt=pl.lit(init["awayTeamNameAlt"]),
            # Defensive cast: ESPN sometimes returns these as python floats
            # / bools (no .astype()), sometimes as numpy arrays. `.first()`
            # collapses the resulting Series-of-length-1 to a scalar so
            # polars 1.x doesn't refuse to broadcast it across the
            # per-play DataFrame. Same shape fix as cfb_pbp / nfl_pbp.
            gameSpread=pl.lit(init["gameSpread"], dtype=pl.Float64),  # ESPN home line, negative = home favored
            homeFavorite=pl.lit(init["homeFavorite"], dtype=pl.Boolean),
            gameSpreadAvailable=pl.lit(init["gameSpreadAvailable"]),
        )
        .with_columns(
            homeTeamSpread=pl.when(pl.col("homeFavorite") == True)
            .then(pl.col("gameSpread").abs())
            .otherwise(-1 * pl.col("gameSpread").abs()),
        )
        .with_columns(
            pl.col("period.number").cast(pl.Int32).alias("period.number"),
            pl.col("period.number").cast(pl.Int32).alias("qtr"),
            pl.when(pl.col("clock.displayValue").str.contains(r":") == False)
            .then("0:" + pl.col("clock.displayValue"))
            .otherwise(pl.col("clock.displayValue"))
            .alias("clock.displayValue"),
        )
        .with_columns(
            pl.col("clock.displayValue").alias("time"),
            pl.col("clock.displayValue")
            .str.split(":")
            # polars 1.x deprecated `n_field_strategy=` and now requires
            # `upper_bound=` (or `fields=`). MM:SS game clocks always
            # split into exactly 2 fields.
            .list.to_struct(fields=["clock.minutes", "clock.seconds"])
            .alias("clock.mm"),
        )
        .with_columns(pl.col("clock.mm").struct.rename_fields(["clock.minutes", "clock.seconds"]))
        .unnest("clock.mm")
        .with_columns(
            pl.col("clock.minutes").cast(pl.Int32),
            pl.col("clock.seconds").cast(pl.Float64),
            _team_timeout_called(pbp_txt["plays"].columns, init, "home").alias("homeTimeoutCalled"),
            _team_timeout_called(pbp_txt["plays"].columns, init, "away").alias("awayTimeoutCalled"),
        )
        .with_columns(
            half=half_expr,
            game_half=half_expr,
        )
        .with_columns(
            lag_qtr=pl.col("qtr").shift(1),
            lead_qtr=pl.col("qtr").shift(-1),
            lag_half=pl.col("half").shift(1),
            lead_half=pl.col("half").shift(-1),
        )
        .with_columns(
            clock_sec.alias("start.quarter_seconds_remaining"),
            start_half_expr.alias("start.half_seconds_remaining"),
            start_game_expr.alias("start.game_seconds_remaining"),
        )
        .with_columns(
            pl.col("start.quarter_seconds_remaining").shift(-1).alias("end.quarter_seconds_remaining"),
            pl.col("start.half_seconds_remaining").shift(-1).alias("end.half_seconds_remaining"),
            pl.col("start.game_seconds_remaining").shift(-1).alias("end.game_seconds_remaining"),
        )
    )

    pbp_txt["plays"] = pbp_txt["plays"].with_row_index("game_play_number", offset=1)
    pbp_txt["timeouts"] = {
        init["homeTeamId"]: {"1": [], "2": []},
        init["awayTeamId"]: {"1": [], "2": []},
    }
    pbp_txt["timeouts"][init["homeTeamId"]]["1"] = (
        pbp_txt["plays"]
        .filter((pl.col("homeTimeoutCalled") == True).and_(pl.col("period.number") <= first_half_periods))
        .get_column("id")
        .to_list()
    )
    pbp_txt["timeouts"][init["homeTeamId"]]["2"] = (
        pbp_txt["plays"]
        .filter((pl.col("homeTimeoutCalled") == True).and_(pl.col("period.number") > first_half_periods))
        .get_column("id")
        .to_list()
    )
    pbp_txt["timeouts"][init["awayTeamId"]]["1"] = (
        pbp_txt["plays"]
        .filter((pl.col("awayTimeoutCalled") == True).and_(pl.col("period.number") <= first_half_periods))
        .get_column("id")
        .to_list()
    )
    pbp_txt["timeouts"][init["awayTeamId"]]["2"] = (
        pbp_txt["plays"]
        .filter((pl.col("awayTimeoutCalled") == True).and_(pl.col("period.number") > first_half_periods))
        .get_column("id")
        .to_list()
    )
    pbp_txt["plays"] = pbp_txt["plays"].with_columns(
        *_period_end_seconds("quarter", ("half", "game")),
        pl.col("qtr").cast(pl.Int32).alias("period"),
    )
    return pbp_txt


def helper_wnba_pickcenter(pbp_txt: dict[str, _Any]) -> dict[str, _Any]:
    # No line: null spread / over-under / favorite, as wehoop/hoopR have it (no invented 2.5 / 165.5 / home favored).
    return _pickcenter_odds(pbp_txt.get("pickcenter"), None, default_spread=None)
