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
from sportsdataverse.wbb.wbb_play_by_play import helper_wbb_play_by_play


def espn_wbb_pbp(
    game_id: int,
    raw: bool = False,
    return_parsed: bool = True,
    return_as_pandas: bool = False,
    order_repairs: bool = False,
    **kwargs: object,
) -> pl.DataFrame | pd.DataFrame | dict[str, _Any]:
    """espn_wbb_pbp() - Pull one game's play-by-play from ESPN's `womens-college-basketball/summary` endpoint.

    By default the plays come back as the frame the ``espn_womens_college_basketball_pbp`` release
    publishes (what :func:`~sportsdataverse.wbb.load_wbb_pbp` reads): snake_case columns, Int32
    team / athlete / game ids, the Int64 play ``id`` and its ``play_id`` copy, ``game_date`` / ``game_date_time``, the
    wehoop shot coordinates, ``athlete_name_{1,2,3}``, and ``home_score`` / ``away_score``
    rebuilt from the scoring plays when that reproduces the final (``score_source`` says which).
    The release's season-level win-probability columns (``espn_home_wp``, ``pregame_home_prob``,
    ``home_win_prob``, ...) are not added.

    Args:
        game_id (int): Unique game_id, can be obtained from wbb_schedule().
        raw (bool): If True, returns the raw json from the API endpoint (wins over
            ``return_parsed``).
        return_parsed (bool): If True (default), returns the release play-by-play frame. If
            False, returns the game dictionary (the shape before 0.2.0, which
            ``helper_wbb_play_by_play`` / ``helper_wbb_team_box`` / ``helper_wbb_player_box``
            and ``game_page_frames`` read).
        return_as_pandas (bool): If True, returns the frame as pandas instead of polars. Ignored
            with ``raw=True`` or ``return_parsed=False``, which return a dict.
        order_repairs (bool): If True, apply the in-tick order repairs R1 / R2
            (:func:`~sportsdataverse.basketball.espn_order_repairs.repair_espn_pbp_order`; see
            ``helper_wbb_play_by_play``). Default False returns ESPN's array order, as the release does.

    Returns:
        pl.DataFrame: One row per play, columns (in order) and dtypes as the release
        (``load_wbb_pbp``), the labeled actor roles
        (``{role}_player_id`` / ``{role}_player_name`` for the shooter, assist, block, steal,
        turnover, foul, rebound, sub in / out and jump-ball winner / loser / recoverer) and
        ``shot_distance`` (feet) among them, then any column the release lacks; a pandas frame with
        ``return_as_pandas=True``.
        Zero rows, with every column of the release, when ESPN has 10 or fewer plays for the game (wehoop
        returns NULL), or marks it ``playByPlaySource == "none"`` and its plays do not reach the final score.
        With ``order_repairs=True``, the rows in the repaired order, with ``order_index`` (Int64),
        ``order_repair`` and ``order_source`` (String) where the release has them (a zero-row frame always has them).
        A game with no betting line has null spread, home-favorite and home-team-spread
        values on every play and the spread-available flag False, never a default line.

        With ``return_parsed=False``, a dictionary of game data with keys: "gameId", "plays",
        "winprobability", "boxscore", "header", "format", "broadcasts", "videos",
        "playByPlaySource", "standings", "article", "leaders", "timeouts", "pickcenter",
        "againstTheSpread", "odds", "predictor", "espnWP", "gameInfo", "teamInfo", "season".

    Example:
        Quick start (2024 NCAA Division I women's championship game)::

            from sportsdataverse.wbb import espn_wbb_pbp
            plays = espn_wbb_pbp(game_id=401587902)
            print(plays.shape)

        Filter shooting plays for a basic shot chart::

            import polars as pl
            shots = plays.filter(pl.col("shooting_play") == True)
            shots.select(["period_number", "clock_display_value", "team_id", "coordinate_x", "coordinate_y", "score_value", "text"]).head()

        As pandas::

            plays_pd = espn_wbb_pbp(game_id=401587902, return_as_pandas=True)
            plays_pd[plays_pd["shooting_play"] == True].head()

        The game dictionary (box score, header, pickcenter, ...)::

            game = espn_wbb_pbp(game_id=401587902, return_parsed=False)
            print(game["gameId"], len(game["plays"]))

        Raw payload (skip the cleaning pipeline) for debugging::

            raw = espn_wbb_pbp(game_id=401587902, raw=True)
            sorted(raw.keys())

        See Also:
            * `wehoop`_ - R sister package; mirrors this surface for women's basketball
            * `cfbfastR`_ - companion R package for college football
            * `ESPN`_ - data origin

        .. _wehoop: https://wehoop.sportsdataverse.org
        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
        .. _ESPN: https://www.espn.com
    """
    # play by play
    pbp_txt: dict[str, _Any] = {"timeouts": {}}
    # summary endpoint for pickcenter array
    summary_url = (
        f"https://site.api.espn.com/apis/site/v2/sports/basketball/womens-college-basketball/summary?event={game_id}"
    )
    summary = _download_json(download, summary_url, **kwargs)
    incoming_keys_expected = [
        "boxscore",
        "format",
        "gameInfo",
        "leaders",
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
    dict_keys_expected = [
        "plays",
        "videos",
        "broadcasts",
        "pickcenter",
        "againstTheSpread",
        "odds",
        "winprobability",
        "teamInfo",
        "espnWP",
        "leaders",
    ]
    # array_keys_expected = ["boxscore", "format", "gameInfo", "predictor", "article", "header", "season", "standings"]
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

    game = helper_wbb_pbp(game_id, pbp_txt)
    if not return_parsed:
        return game
    plays = _release_frame(helper_wbb_play_by_play(game, order_repairs=order_repairs), game, "load_wbb_pbp")
    # the release loader's conversion, so nullable ids stay integer (a plain to_pandas() makes them float)
    return plays.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else plays


def wbb_pbp_disk(game_id: int | str, path_to_json: str | os.PathLike[str]) -> dict[str, _Any]:
    """Read a saved ESPN WBB play-by-play payload from disk.

    Args:
        game_id: The ESPN game id; the file read is ``{game_id}.json``.
        path_to_json: The directory holding the saved payloads.

    Returns:
        dict: The payload exactly as saved (the raw ESPN summary JSON), ready for
            ``helper_wbb_pbp``.

    Raises:
        FileNotFoundError: There is no ``{game_id}.json`` in ``path_to_json``.
    """
    with open(os.path.join(path_to_json, f"{game_id}.json"), encoding="utf-8") as json_file:
        pbp_txt = json.load(json_file)
    return pbp_txt


def helper_wbb_pbp(game_id: int | str, pbp_txt: dict[str, _Any]) -> dict[str, _Any]:
    init = helper_wbb_pickcenter(pbp_txt)
    pbp_txt, init = helper_wbb_game_data(pbp_txt, init)

    # ESPN writes playByPlaySource "none" on some games it still sends plays for; keep them here, and
    # helper_wbb_play_by_play leaves the game out when they do not reach the final score
    if pbp_txt.get("plays"):
        pbp_txt = helper_wbb_pbp_features(game_id, pbp_txt, init)
    else:
        pbp_txt["plays"] = pl.DataFrame()
        pbp_txt["timeouts"] = {
            init["homeTeamId"]: {"1": [], "2": []},
            init["awayTeamId"]: {"1": [], "2": []},
        }
    # pbp_txt['plays'] = pbp_txt['plays'].replace({np.nan: None})
    return {
        "gameId": int(game_id),
        "plays": pbp_txt["plays"].to_dicts(),
        "winprobability": np.array(pbp_txt["winprobability"]).tolist(),
        "boxscore": pbp_txt["boxscore"],
        "header": pbp_txt["header"],
        "format": pbp_txt["format"],
        "broadcasts": np.array(pbp_txt["broadcasts"]).tolist(),
        "videos": np.array(pbp_txt["videos"]).tolist(),
        "playByPlaySource": pbp_txt["playByPlaySource"],
        "standings": pbp_txt["standings"],
        "article": pbp_txt.get("article", []),  # a live game has no recap yet
        "leaders": np.array(pbp_txt["leaders"]).tolist(),
        "timeouts": pbp_txt["timeouts"],
        "pickcenter": np.array(pbp_txt["pickcenter"]).tolist(),
        "againstTheSpread": np.array(pbp_txt["againstTheSpread"]).tolist(),
        "odds": np.array(pbp_txt["odds"]).tolist(),
        "predictor": pbp_txt.get("predictor", []),
        "espnWP": np.array(pbp_txt.get("espnWP", {})).tolist(),
        "gameInfo": pbp_txt["gameInfo"],
        "teamInfo": np.array(pbp_txt["teamInfo"]).tolist(),
        "season": np.array(pbp_txt["season"]).tolist(),
    }


def helper_wbb_game_data(pbp_txt: dict[str, _Any], init: dict[str, _Any]) -> tuple[dict[str, _Any], dict[str, _Any]]:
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


def helper_wbb_pickcenter(pbp_txt: dict[str, _Any]) -> dict[str, _Any]:
    # No line: null spread / over-under / favorite, as wehoop/hoopR have it (no invented 2.5 / 130.5 / home favored).
    return _pickcenter_odds(pbp_txt.get("pickcenter"), None, default_spread=None)


def helper_wbb_pbp_features(game_id: int | str, pbp_txt: dict[str, _Any], init: dict[str, _Any]) -> dict[str, _Any]:
    pbp_txt["plays_mod"] = []
    for play in pbp_txt["plays"]:
        p = flatten_json_iterative(play)
        pbp_txt["plays_mod"].append(p)
    pbp_txt["plays"] = pl.from_pandas(_json_normalize(pbp_txt, "plays_mod"))
    # hoopR / wehoop shot coordinates; ESPN's values kept as coordinate.{x,y}.raw (C-M20)
    pbp_txt["plays"] = _hoopr_coordinates(_club_team_ids(pbp_txt["plays"], pbp_txt), init["homeTeamId"])
    # NCAA women's basketball played 2x20-minute halves through 2014-15 and
    # switched to 10-minute quarters in 2015-16 (ESPN season year 2016; OT is
    # 5:00 in both eras). Pre-2016 ESPN's period IS the half, so the
    # half/seconds-remaining columns need era-aware math.
    fmt = pbp_txt.get("format")
    reg_periods = (fmt.get("regulation") or {}).get("periods") if isinstance(fmt, dict) else None
    if reg_periods in (2, 4):
        is_halves_era = reg_periods == 2
    else:
        is_halves_era = int(pbp_txt["header"]["season"]["year"]) < 2016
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
            season=pl.lit(pbp_txt["header"]["season"]["year"]),
            seasonType=pl.lit(pbp_txt["header"]["season"]["type"]),
            homeTeamId=pl.lit(init["homeTeamId"]),
            homeTeamName=pl.lit(init["homeTeamName"]),
            homeTeamMascot=pl.lit(init["homeTeamMascot"]),
            homeTeamAbbrev=pl.lit(init["homeTeamAbbrev"]),
            homeTeamNameAlt=pl.lit(init["homeTeamNameAlt"]),
            awayTeamId=pl.lit(init["awayTeamId"]),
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
            pl.col("clock.seconds").cast(pl.Float64).cast(pl.Int32),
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
