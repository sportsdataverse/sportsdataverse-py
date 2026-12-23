"""nflfastR's fixed drives and series (``helper_add_fixed_drives.R`` / ``helper_add_series_data.R``), shared by the
NFL and CFB play processors."""

from __future__ import annotations

import polars as pl

__all__ = ["add_fixed_drives_series"]


def add_fixed_drives_series(
    play_df: pl.DataFrame,
    *,
    ot_drive_ids: bool = False,
    ot_own_half: bool = False,
    series_from: str | None = None,
) -> pl.DataFrame:
    """Add nflfastR-parity ``fixed_drive`` and ``series`` columns (used by the NFL and CFB play processors).

    ``ot_own_half`` (NFL): overtime (``period.number`` > 4) is its own half, nflfastR's ``game_half`` "Overtime", so
    its first play opens a drive even when the team with the last regulation snap receives the kickoff.

    ``ot_drive_ids`` (CFB): in overtime (``period.number`` > 4) each of ESPN's drives (``drive.id``, read across
    the non-timeout rows) is its own half, so it opens a fixed drive. College overtime has no kickoff, and the team
    with the ball last in a period is usually first in the next (Toledo's last regulation drive and its overtime
    touchdown were one drive in 401677180); ESPN's period number cannot mark it, since it files every overtime play
    under period 5 in about a third of multi-overtime games (252600228). A two-point shootout possession (third
    overtime on, 2021+) has no nflfastR result: ``fixed_drive_result`` is null, or "End of half" on the game's last.

    ``series_from``: a Boolean column whose True rows start a series, numbered instead of by nflfastR's rule;
    ``series_result`` / ``series_success`` take nflfastR's ladder over those series. CFB passes cfbfastR's
    ``new_series`` rule read past Timeout / End Period rows (``football.series._series_start``): a half's first
    play, an ESPN drive change, or the play after a first down, never a timeout. The two rules differ where they
    read a first down differently.

    Reconstructs nflverse/nflfastR's drive- and series-numbering scheme on
    top of the ESPN ``NFLPlayProcess`` frame so the ESPN-constructed output
    reaches parity with ``load_nfl_pbp`` on these columns. Ported faithfully
    from nflfastR ``R/helper_add_fixed_drives.R`` (``add_drive_results``)
    and ``R/helper_add_series_data.R`` (``add_series_data``); dplyr/
    ``data.table`` idioms are translated to polars.

    Adds five columns -- ``fixed_drive`` (int, shared across both teams,
    increments on a real possession change with nflfastR's PAT / onside /
    safety special cases), ``fixed_drive_result`` (str), ``series`` (int,
    increments on a new set of downs / first down / possession change),
    ``series_success`` (int 0/1), and ``series_result`` (str); ``series_from`` replaces the series rule. The method is
    strictly additive -- every pre-existing column is left untouched and the
    ``_ff_*`` working columns are dropped before returning.

    nflfastR is keyed on its own column vocabulary; the ESPN frame uses
    different names, so the inputs are mapped first: ``pos_team`` ->
    posteam, ``def_pos_team`` -> defteam, ``half`` -> game_half,
    ``start.distance`` -> ydstogo, ``statYardage`` -> yards_gained,
    ``text`` -> desc. nflfastR signals absent from the ESPN frame
    (``play_type``, ``td_team``, ``first_down_*``, ``own_kickoff_recovery``,
    ``qb_kneel``, ``interception``) are derived from ESPN columns.

    Args:
        play_df (pl.DataFrame): The plays frame after ``__add_drive_data``,
            where ``pos_team`` / ``def_pos_team`` / down / yardage / scoring
            flags / ``end_of_half`` are all populated.
        ot_drive_ids (bool): In overtime, open a fixed drive at each ESPN drive (CFB).
        ot_own_half (bool): Overtime is its own half, as nflfastR's ``game_half`` "Overtime" (NFL).
        series_from (str | None): A Boolean column whose True rows start a series, in place of nflfastR's rule.

    Returns:
        pl.DataFrame: The same frame plus the five drive/series columns.
    """
    play_df = _drive_inputs(play_df, ot_drive_ids=ot_drive_ids, ot_own_half=ot_own_half)
    play_df = _scoring_flags(play_df)
    play_df = _first_down_flags(play_df)
    play_df = _possession_boundaries(play_df)
    play_df = _number_drives(play_df, ot_drive_ids=ot_drive_ids)
    play_df = _drive_results(play_df)
    play_df = _number_series(play_df, series_from=series_from)
    play_df = _series_results(play_df)

    # drop all working columns -- strictly additive output
    drop_cols = [c for c in play_df.columns if c.startswith("_ff_")]
    # Int64, as the published releases (nfl-data's ESPN pbp) and the documented schema carry them
    return play_df.drop(drop_cols).with_columns(pl.col("fixed_drive", "series", "series_success").cast(pl.Int64))


def _drive_inputs(play_df: pl.DataFrame, *, ot_drive_ids: bool, ot_own_half: bool) -> pl.DataFrame:
    """Partition lags by half or overtime possession and attach kick and scoring context."""
    cols = play_df.columns
    txt = pl.col("text") if "text" in cols else pl.col("desc")
    type_txt = pl.col("type.text") if "type.text" in cols else pl.lit("")
    eoh = pl.col("end_of_half").cast(pl.Boolean) if "end_of_half" in cols else pl.lit(False)
    # nflverse books a muffed punt the kicking team recovers as a punt with the returner's lost
    # fumble (helper_add_fixed_drives.R:91-97 then opens a drive). ESPN's text says "MUFFS", so
    # fumble_lost is False on it, and its pre-2014 type is not a punt (EX-1.1-a).
    muffed_punt = type_txt.is_in(["Punt Team Fumble Recovery", "Muffed Punt Recovery (Opponent)"])

    # each run of one ESPN drive id across the non-timeout rows (an overtime half key; see ot_drive_ids)
    _ot_drive = (
        pl.when(type_txt != "Timeout").then(pl.col("drive.id").cast(pl.Utf8)).forward_fill().over("game_id")
        if "drive.id" in cols
        else pl.lit(None, dtype=pl.Utf8)
    )
    _ot_drive_runs = (
        (_ot_drive != _ot_drive.shift(1).over("game_id")).fill_null(True).cast(pl.Int32).cum_sum().over("game_id")
    )
    # ---- map nflfastR inputs from ESPN columns + derive missing signals ----
    return play_df.with_columns(
        pl.col("pos_team").alias("_ff_posteam"),
        pl.col("def_pos_team").alias("_ff_defteam"),
        (
            pl.when(pl.col("period.number") > 4).then(1000 + _ot_drive_runs).otherwise(pl.col("half"))
            if ot_drive_ids and {"period.number", "drive.id"} <= set(play_df.columns)
            # NFL: overtime is its own half, as nflfastR's game_half "Overtime"
            else pl.when(pl.col("period.number") > 4).then(3).otherwise(pl.col("half"))
            if ot_own_half and "period.number" in play_df.columns
            else pl.col("half")
        ).alias("_ff_half"),
        pl.col("down").alias("_ff_down"),
        pl.col("start.distance").alias("_ff_ydstogo"),
        pl.col("statYardage").alias("_ff_ygained"),
        txt.alias("_ff_desc"),
        pl.col("touchdown").cast(pl.Int8).alias("_ff_td"),
        pl.col("safety").cast(pl.Int8).alias("_ff_safety"),
        (pl.col("fumble_lost") | muffed_punt).cast(pl.Int8).alias("_ff_fumlost"),
        pl.col("field_goal_result").alias("_ff_fgr"),
        pl.col("kickoff_play").cast(pl.Int8).alias("_ff_kick_att"),
        (pl.col("punt") | pl.col("punt_play") | muffed_punt).cast(pl.Int8).alias("_ff_punt_att"),
        pl.col("fg_attempt").cast(pl.Int8).alias("_ff_fg"),
    ).with_columns(
        # nflfastR play_type, collapsed from ESPN type.text / rush / pass flags
        pl.when(pl.col("_ff_kick_att") == 1)
        .then(pl.lit("kickoff"))
        .when(pl.col("_ff_punt_att") == 1)
        .then(pl.lit("punt"))
        .when(pl.col("_ff_fg") == 1)
        .then(pl.lit("field_goal"))
        .when(pl.col("pass") == True)
        .then(pl.lit("pass"))
        .when(pl.col("rush") == True)
        .then(pl.lit("run"))
        .otherwise(pl.lit("no_play"))
        .alias("_ff_play_type"),
        # own_kickoff_recovery: kicking team retains a recovered kick
        (
            (pl.col("kickoff_play") == True)
            & ((pl.col("kickoff_onside") == True) | (pl.col("kickoff_downed") == True))
            & ((pl.col("fumble_recovered") == True) | (pl.col("end.pos_team.id") == pl.col("start.def_pos_team.id")))
        )
        .cast(pl.Int8)
        .alias("_ff_own_kick_rec"),
    )


def _scoring_flags(play_df: pl.DataFrame) -> pl.DataFrame:
    cols = play_df.columns
    txt = pl.col("text") if "text" in cols else pl.col("desc")
    type_txt = pl.col("type.text") if "type.text" in cols else pl.lit("")
    eoh = pl.col("end_of_half").cast(pl.Boolean) if "end_of_half" in cols else pl.lit(False)
    return play_df.with_columns(
        # td_team: defense on return / interception TDs, else offense
        pl.when(pl.col("_ff_td") == 0)
        .then(None)
        # a blocked-punt or fumble-return score is the defense's; a kickoff's pos_team is
        # the receiving side, so its return touchdown is pos_team's
        .when(pl.col("defense_score_play") == True)
        .then(pl.col("def_pos_team"))
        .when(pl.col("kickoff_play") == True)
        .then(pl.col("pos_team"))
        .when(type_txt.str.contains(r"(?i)return touchdown") | pl.col("int_td"))
        .then(pl.col("def_pos_team"))
        .when(txt.str.contains(r"(?i)intercept(ed)?.*touchdown|fumble.*return.*touchdown|return(ed)?.*touchdown"))
        .then(pl.col("def_pos_team"))
        .otherwise(pl.col("pos_team"))
        .alias("_ff_tdteam"),
        (pl.col("int_td") | txt.str.contains(r"(?i)intercept")).cast(pl.Int8).alias("_ff_int"),
        (txt.str.contains(r"(?i)kneel") & (pl.col("rush") == True)).cast(pl.Int8).alias("_ff_qbkneel"),
        # standalone timeout / two-minute-warning row detector. nflfastR keys
        # the L55-82 PAT-after-defensive-TD interleave on desc matching
        # "(Timeout)|(Two-Minute Warning)"; the ESPN analog is the play-type
        # label, which carries "Timeout" / "Official Timeout" / "Two-minute
        # warning". Match type.text (and the description as a fallback).
        (type_txt.str.contains(r"(?i)timeout|two-minute warning") | txt.str.contains(r"(?i)timeout|two-minute warning"))
        .cast(pl.Int8)
        .alias("_ff_to"),
        # a try filed as its own row (pre-2014 CFB, NFL): part of its touchdown's possession
        type_txt.fill_null("").str.contains(r"(?i)extra point|two.point|2pt|conversion|\bpat\b").alias("_ff_try"),
        # ESPN omits nflfastR's "END QUARTER 2/4 / END GAME" desc markers; the
        # end_of_half boolean is the 1:1 ESPN analog for "End of half".
        (eoh | txt.str.contains(r"(END QUARTER 2)|(END QUARTER 4)|(END GAME)")).cast(pl.Int8).alias("_ff_eoh"),
    )


def _first_down_flags(play_df: pl.DataFrame) -> pl.DataFrame:
    cols = play_df.columns
    txt = pl.col("text") if "text" in cols else pl.col("desc")
    # per-play first down: non-scoring scrimmage play that advanced the chain
    # (same possession, end down resets to 1, yards gained >= distance) or a
    # penalty that converted a first down. This strips the post-touchdown /
    # dead-ball end.down==1 bookkeeping artifacts the raw flags carry.
    fd_gain = (
        (pl.col("scrimmage_play") == True)
        & (pl.col("end.down") == 1)
        & (pl.col("start.pos_team.id") == pl.col("end.pos_team.id"))
        & (pl.col("touchdown") == False)
        & pl.when(pl.col("start.distance").is_null())
        # a snap whose distance the feed lost (CFB NM-0293) converts when its text says so
        .then(txt.str.contains(r"(?i)\b1st down\b") & ~txt.str.contains(r"(?i)short of|penalty"))
        # a try has no distance: a failed two-point try is no first down (CFB 401628439)
        .otherwise((pl.col("statYardage") >= pl.col("start.distance")) & (pl.col("start.distance") > 0))
    )
    fd_pen = (
        (pl.col("penalty_1st_conv") == True)
        & (pl.col("touchdown") == False)
        & (pl.col("start.pos_team.id") == pl.col("end.pos_team.id"))
        if "penalty_1st_conv" in cols
        else pl.lit(False)
    )
    return play_df.with_columns(
        (fd_gain & (pl.col("rush") == True)).cast(pl.Int8).alias("_ff_fd_rush"),
        (fd_gain & (pl.col("pass") == True)).cast(pl.Int8).alias("_ff_fd_pass"),
        (fd_pen | (fd_gain & (pl.col("pass") == False) & (pl.col("rush") == False))).cast(pl.Int8).alias("_ff_fd_pen"),
    )


def _possession_boundaries(play_df: pl.DataFrame) -> pl.DataFrame:
    """Mark team changes and defensive scores, looking through intervening timeouts."""
    cols = play_df.columns
    type_txt = pl.col("type.text") if "type.text" in cols else pl.lit("")
    # posteam swap: on a recovered kickoff the kicking team (defteam) owns the
    # drive (helper_add_fixed_drives.R L15-27).
    # A timeout row has no posteam in nflverse (all 1,996 of 2018), and the lag-2/3 branches
    # below read through it; ESPN's 2014-2021 timeout rows carry a team that is often the
    # defense's (EX-1.5-d), which opened a drive at every such timeout.
    play_df = play_df.with_columns(
        pl.when(type_txt.str.contains(r"(?i)timeout"))
        .then(None)
        .when(
            (pl.col("_ff_kick_att") == 1) & ((pl.col("_ff_own_kick_rec") == 1) | (pl.col("_ff_fumlost") == 1)),
        )
        .then(pl.col("_ff_defteam"))
        .otherwise(pl.col("_ff_posteam"))
        .alias("_ff_pt"),
    ).with_columns(
        pl.int_range(pl.len()).over(["game_id", "_ff_half"]).alias("_ff_row"),
    )
    lag_pt = pl.col("_ff_pt").shift(1).over(["game_id", "_ff_half"])
    lag_pt2 = pl.col("_ff_pt").shift(2).over(["game_id", "_ff_half"])
    lag_pt3 = pl.col("_ff_pt").shift(3).over(["game_id", "_ff_half"])
    lag_td = pl.col("_ff_td").shift(1).over(["game_id", "_ff_half"])
    lag_td2 = pl.col("_ff_td").shift(2).over(["game_id", "_ff_half"])
    lag_td3 = pl.col("_ff_td").shift(3).over(["game_id", "_ff_half"])
    lag_tdteam = pl.col("_ff_tdteam").shift(1).over(["game_id", "_ff_half"])
    lag_tdteam2 = pl.col("_ff_tdteam").shift(2).over(["game_id", "_ff_half"])
    lag_tdteam3 = pl.col("_ff_tdteam").shift(3).over(["game_id", "_ff_half"])
    lag_to = pl.col("_ff_to").shift(1).over(["game_id", "_ff_half"])
    lag_to2 = pl.col("_ff_to").shift(2).over(["game_id", "_ff_half"])
    lag_fum = pl.col("_ff_fumlost").shift(1).over(["game_id", "_ff_half"])
    lag_fum2 = pl.col("_ff_fumlost").shift(2).over(["game_id", "_ff_half"])
    lag_ptype = pl.col("_ff_play_type").shift(1).over(["game_id", "_ff_half"])
    lag_ptype2 = pl.col("_ff_play_type").shift(2).over(["game_id", "_ff_half"])

    return (
        play_df.with_columns(
            # change in posteam, incl. the t-2 / t-3 NA-posteam variants (L32-44)
            pl.when(
                (pl.col("_ff_pt") != lag_pt)
                | ((pl.col("_ff_pt") != lag_pt2) & lag_pt.is_null())
                | ((pl.col("_ff_pt") != lag_pt3) & lag_pt2.is_null() & lag_pt.is_null()),
            )
            .then(1)
            .otherwise(0)
            .alias("_ff_nd"),
        )
        .with_columns(
            # PAT after a defensive TD is not a new drive (L45-54)
            pl.when((lag_td == 1) & (lag_pt != lag_tdteam) & lag_pt.is_not_null())
            .then(0)
            .otherwise(pl.col("_ff_nd"))
            .alias("_ff_nd"),
        )
        .with_columns(
            # PAT after a defensive TD is not a new drive even if a single
            # standalone Timeout / Two-minute-warning row follows the TD
            # (L55-67). The prior row is a timeout, the TD was 2 rows back, and
            # that TD was scored by the defense. A null lag => keep _ff_nd
            # (the R `missing = new_drive` clause): the `&` chain is null when any
            # lag is out of range, and pl.when treats null as the else branch.
            pl.when(
                (lag_to == 1) & (lag_td2 == 1) & (lag_pt2 != lag_tdteam2),
            )
            .then(0)
            .otherwise(pl.col("_ff_nd"))
            .alias("_ff_nd"),
        )
        .with_columns(
            # PAT after a defensive TD is not a new drive even if TWO standalone
            # Timeout / Two-minute-warning rows follow the TD (L68-82). The prior
            # two rows are timeouts, the TD was 3 rows back, and that TD was
            # scored by the defense. Same null-keeps-_ff_nd semantics as above.
            pl.when(
                (lag_to == 1) & (lag_to2 == 1) & (lag_td3 == 1) & (lag_pt3 != lag_tdteam3),
            )
            .then(0)
            .otherwise(pl.col("_ff_nd"))
            .alias("_ff_nd"),
        )
        .with_columns(
            # same team retains after a lost fumble on a punt/fg/pass/run that did
            # not score: it's a new drive (L83-113).
            pl.when(
                (pl.col("_ff_nd") != 1)
                & (
                    (
                        (pl.col("_ff_pt") == lag_pt)
                        & (lag_fum == 1)
                        & lag_ptype.is_in(["punt", "pass", "run", "field_goal"])
                        & (lag_td == 0)
                    )
                    | (
                        lag_pt.is_null()
                        & (pl.col("_ff_pt") == lag_pt2)
                        & (lag_fum2 == 1)
                        & lag_ptype2.is_in(["punt", "pass", "run", "field_goal"])
                        & (lag_td2 == 0)
                    )
                ),
            )
            .then(1)
            .otherwise(pl.col("_ff_nd"))
            .alias("_ff_nd"),
        )
        .with_columns(
            # ESPN folds the try into the touchdown row, so after a defensive score the
            # kickoff follows the score directly with the same pos_team; nflverse's try row
            # (posteam = the scorer) is what opens the drive there (L32-54 on that row).
            pl.when(
                (pl.col("_ff_kick_att") == 1)
                & (
                    ((lag_td == 1) & (lag_pt != lag_tdteam))
                    | (lag_pt.is_null() & (lag_td2 == 1) & (lag_pt2 != lag_tdteam2))
                ),
            )
            .then(1)
            .otherwise(pl.col("_ff_nd"))
            .alias("_ff_nd"),
        )
    )


def _number_drives(play_df: pl.DataFrame, *, ot_drive_ids: bool) -> pl.DataFrame:
    """Apply overtime, half and special-teams boundaries before numbering drives."""
    lag_pt = pl.col("_ff_pt").shift(1).over(["game_id", "_ff_half"])
    lag_td = pl.col("_ff_td").shift(1).over(["game_id", "_ff_half"])
    lag_td2 = pl.col("_ff_td").shift(2).over(["game_id", "_ff_half"])
    lag_ptype = pl.col("_ff_play_type").shift(1).over(["game_id", "_ff_half"])
    lag_safety = pl.col("_ff_safety").shift(1).over(["game_id", "_ff_half"])
    lag_safety2 = pl.col("_ff_safety").shift(2).over(["game_id", "_ff_half"])
    return (
        play_df.with_columns(
            # CFB overtime: a possession ends at a touchdown, a field goal try or a try, so the next snap opens
            # a drive even when the same team has the ball, as the team that went second in a period goes
            # first in the next. ESPN can file both under one drive id (400869820: Louisiana's tying
            # touchdown and its second-overtime field goal try, in one drive with New Mexico State's).
            pl.when(
                (pl.col("period.number") > 4)
                & (
                    (lag_td == 1)
                    | (pl.col("_ff_fg").shift(1).over(["game_id", "_ff_half"]) == 1)
                    | pl.col("_ff_try").shift(1).over(["game_id", "_ff_half"])
                    | (
                        lag_pt.is_null()
                        & (
                            (lag_td2 == 1)
                            | (pl.col("_ff_fg").shift(2).over(["game_id", "_ff_half"]) == 1)
                            | pl.col("_ff_try").shift(2).over(["game_id", "_ff_half"])
                        )
                    )
                )
                & pl.col("_ff_pt").is_not_null()
                & ~pl.col("_ff_try")
                # a possession opens with a first down at the 25 or behind it (a flag): a flag walked off
                # before the try stays with its touchdown, and a snap ESPN files after a try it numbered
                # early continues its drive (312742426, both)
                & (pl.col("start.down") == 1).fill_null(False)
                & ~pl.col("start.yardsToEndzone").is_between(1, 24).fill_null(False)
            )
            .then(1)
            .otherwise(pl.col("_ff_nd"))
            .alias("_ff_nd")
            if ot_drive_ids and {"period.number", "start.down", "start.yardsToEndzone"} <= set(play_df.columns)
            else pl.col("_ff_nd"),
        )
        .with_columns(
            # first observation of a half is a new drive (L114-115)
            pl.when(pl.col("_ff_row") == 0).then(1).otherwise(pl.col("_ff_nd")).alias("_ff_nd"),
        )
        .with_columns(
            # recovered onside / muffed kick is a new drive (L117-122)
            pl.when(
                (pl.col("_ff_play_type") == "kickoff")
                & ((pl.col("_ff_own_kick_rec") == 1) | (pl.col("_ff_fumlost") == 1)),
            )
            .then(1)
            .otherwise(pl.col("_ff_nd"))
            .alias("_ff_nd"),
        )
        .with_columns(
            # kickoff after a safety is a new drive (L124-134)
            pl.when(
                ((pl.col("_ff_kick_att") == 1) & (lag_safety == 1))
                | (
                    (pl.col("_ff_kick_att") == 1)
                    & (lag_safety2 == 1)
                    & (lag_ptype.is_null() | (lag_ptype == "no_play"))
                ),
            )
            .then(1)
            .otherwise(pl.col("_ff_nd"))
            .alias("_ff_nd"),
        )
        .with_columns(
            pl.col("_ff_nd").fill_null(0).alias("_ff_nd"),
        )
        .with_columns(
            fixed_drive=pl.col("_ff_nd").cum_sum().over("game_id"),
        )
    )


def _drive_results(play_df: pl.DataFrame) -> pl.DataFrame:
    play_df = play_df.with_columns(
        # per-play candidate drive result (L142-158)
        pl.when((pl.col("_ff_td") == 1) & (pl.col("_ff_pt") == pl.col("_ff_tdteam")))
        .then(pl.lit("Touchdown"))
        .when((pl.col("_ff_td") == 1) & (pl.col("_ff_pt") != pl.col("_ff_tdteam")))
        .then(pl.lit("Opp touchdown"))
        .when(pl.col("_ff_fgr") == "made")
        .then(pl.lit("Field goal"))
        .when(pl.col("_ff_fgr").is_in(["blocked", "missed"]))
        .then(pl.lit("Missed field goal"))
        .when(pl.col("_ff_safety") == 1)
        .then(pl.lit("Safety"))
        .when((pl.col("_ff_play_type") == "punt") | (pl.col("_ff_punt_att") == 1))
        .then(pl.lit("Punt"))
        .when((pl.col("_ff_int") == 1) | (pl.col("_ff_fumlost") == 1))
        .then(pl.lit("Turnover"))
        .when(
            (pl.col("_ff_down") == 4)
            & (pl.col("_ff_ygained") < pl.col("_ff_ydstogo"))
            & (pl.col("_ff_play_type") != "no_play"),
        )
        .then(pl.lit("Turnover on downs"))
        .when(pl.col("_ff_eoh") == 1)
        .then(pl.lit("End of half"))
        .otherwise(None)
        .alias("_ff_tmp"),
    )
    last_tmp = pl.col("_ff_tmp").drop_nulls().last().over(["game_id", "fixed_drive"])
    first_tmp = pl.col("_ff_tmp").drop_nulls().first().over(["game_id", "fixed_drive"])
    return play_df.with_columns(
        # end-of-half drives take the first result seen, else the last (L162-168)
        fixed_drive_result=pl.when(last_tmp == "End of half").then(first_tmp).otherwise(last_tmp),
    )


def _number_series(play_df: pl.DataFrame, *, series_from: str | None) -> pl.DataFrame:
    """Use the caller's series starts when supplied, otherwise derive them from downs and drive IDs."""
    play_df = play_df.with_columns(
        pl.int_range(pl.len()).over(["game_id", "_ff_half"]).alias("_ff_srow"),
    )
    lag_fd = pl.col("fixed_drive").shift(1).over(["game_id", "_ff_half"])
    lag_fdr = pl.col("_ff_fd_rush").shift(1).over(["game_id", "_ff_half"])
    lag_fdp = pl.col("_ff_fd_pass").shift(1).over(["game_id", "_ff_half"])
    lag_fdn = pl.col("_ff_fd_pen").shift(1).over(["game_id", "_ff_half"])
    lag_td_s = pl.col("_ff_td").shift(1).over(["game_id", "_ff_half"])
    return (
        play_df.with_columns(
            # new series: a new drive, a non-TD first down on the prior play, or the
            # first play of the half (L35-47)
            pl.when(
                (pl.col("fixed_drive") != lag_fd)
                | (((lag_fdr == 1) | (lag_fdp == 1) | (lag_fdn == 1)) & (lag_td_s == 0))
                | (pl.col("_ff_srow") == 0),
            )
            .then(1)
            .otherwise(0)
            .alias("_ff_ns"),
        )
        .with_columns(
            pl.col("_ff_ns").fill_null(0).alias("_ff_ns"),
        )
        .with_columns(
            series=(
                pl.col("_ff_ns")
                if series_from is None
                else (pl.col(series_from) == True).fill_null(False).cast(pl.Int32)
            )
            .cum_sum()
            .over("game_id"),
        )
    )


def _series_results(play_df: pl.DataFrame) -> pl.DataFrame:
    play_df = play_df.with_columns(
        # per-play candidate series result (L54-75): note "First down" and
        # "QB kneel" precede the scoring branches, unlike the drive result.
        pl.when(
            ((pl.col("_ff_fd_pen") == 1) | (pl.col("_ff_fd_rush") == 1) | (pl.col("_ff_fd_pass") == 1))
            & (pl.col("_ff_td") == 0),
        )
        .then(pl.lit("First down"))
        .when((pl.col("_ff_td") == 1) & (pl.col("_ff_pt") == pl.col("_ff_tdteam")))
        .then(pl.lit("Touchdown"))
        .when((pl.col("_ff_td") == 1) & (pl.col("_ff_pt") != pl.col("_ff_tdteam")))
        .then(pl.lit("Opp touchdown"))
        .when(pl.col("_ff_fgr") == "made")
        .then(pl.lit("Field goal"))
        .when(pl.col("_ff_fgr").is_in(["blocked", "missed"]))
        .then(pl.lit("Missed field goal"))
        .when(pl.col("_ff_safety") == 1)
        .then(pl.lit("Safety"))
        .when((pl.col("_ff_play_type") == "punt") | (pl.col("_ff_punt_att") == 1))
        .then(pl.lit("Punt"))
        .when((pl.col("_ff_int") == 1) | (pl.col("_ff_fumlost") == 1))
        .then(pl.lit("Turnover"))
        .when(
            (pl.col("_ff_down") == 4)
            & (pl.col("_ff_ygained") < pl.col("_ff_ydstogo"))
            & (pl.col("_ff_play_type") != "no_play"),
        )
        .then(pl.lit("Turnover on downs"))
        .when(pl.col("_ff_qbkneel") == 1)
        .then(pl.lit("QB kneel"))
        .when(pl.col("_ff_eoh") == 1)
        .then(pl.lit("End of half"))
        .otherwise(None)
        .alias("_ff_stmp"),
    )
    last_stmp = pl.col("_ff_stmp").drop_nulls().last().over(["game_id", "series"])
    first_stmp = pl.col("_ff_stmp").drop_nulls().first().over(["game_id", "series"])
    return play_df.with_columns(
        series_result=pl.when(last_stmp == "End of half").then(first_stmp).otherwise(last_stmp),
    ).with_columns(
        # series_success: 1 if the series ended in a TD or first down (L86-90)
        series_success=pl.when(pl.col("series_result").is_in(["Touchdown", "First down"])).then(1).otherwise(0),
    )
