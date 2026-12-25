"""NFL box-score tables. Callers supply normalized plays and perform the ordered joins."""

from __future__ import annotations

from functools import reduce

import polars as pl

from sportsdataverse.football.box import air_yards_box as _air_yards_box
from sportsdataverse.football.box import fill_numbers as _fill_numbers
from sportsdataverse.football.box import group_totals as _group_totals


def passing_plays(play_df: pl.DataFrame) -> pl.DataFrame:
    """Flag missed throws on the attempts eligible for passing and receiving totals."""
    _missed = pl.col("pass_attempt").eq(True) & pl.col("completion").eq(False)
    return play_df.filter((pl.col("pass") == True) & (pl.col("scrimmage_play") == True)).with_columns(
        # a sack is not a pass attempt: it carries no cp and must not veto the passer's CPOE
        _cp_scored=(
            (pl.col("cp").is_not_null() | (pl.col("pass_attempt") == False))  # noqa: E712
            if "cp" in play_df.columns
            else pl.lit(False)
        ),
        # did the feed score most passes that were not caught? ESPN's scores none. Not all:
        # a throwaway or a spike has no cp in nflfastR either
        _cp_scores_misses=(
            (pl.col("cp").is_not_null().filter(_missed).mean() > 0.5).fill_null(False)
            if "cp" in play_df.columns
            else pl.lit(False)
        ),
    )


def passer_totals(play_df: pl.DataFrame, pass_box: pl.DataFrame) -> pl.DataFrame:
    """Group by passer and offense, retaining CPOE only when misses are scored."""
    # nflfastR-style completion probability (``cp``) is the expected-completion
    # basis for CPOE, the CFB box's ``cp_game_state``. The cp model needs air
    # yards, which ESPN's NFL feed only yields for completions (yardsAfterCatch),
    # so a passer's expected completions are published only when EVERY attempt
    # in the group was scored -- a sum over completions alone would make
    # CPOE a completed-passes-only number wearing an all-attempts name -- and
    # only in a game whose feed scored the passes that were not caught: otherwise
    # "every attempt scored" selects the passers who missed nobody (3 for 3,
    # CPOE +0.35), and a value exists only where it is positive.
    # (``_cp_scored`` is captured before the aggregation's ``fill_null(0.0)``
    # turns an unscored attempt into a 0.0 expectation.)
    _cp_expr = pl.col("cp") if "cp" in play_df.columns else pl.lit(None, dtype=pl.Float64)
    _xcomp_expr = (
        pl.when(pl.col("_cp_scored").all() & pl.col("_cp_scores_misses").first()).then(_cp_expr.sum()).otherwise(None)
    )
    return (
        _group_totals(
            pass_box,
            ["pos_team", "passer_player_name"],
            fill=_fill_numbers,
            Comp=pl.col("completion").sum(),
            Att=pl.col("pass_attempt").sum(),
            Yds=pl.col("yds_receiving").sum(),
            Pass_TD=pl.col("_passer_td").sum(),
            Int=pl.col("int").sum(),
            YPA=pl.col("yds_receiving").mean(),
            EPA=pl.col("EPA").sum(),
            EPA_per_Play=pl.col("EPA").mean(),
            WPA=pl.col("wpa").sum(),
            SR=pl.col("EPA_success").mean(),
            Sck=pl.col("sack_vec").sum(),
            xComp=_xcomp_expr,
        )
        .with_columns(
            CompPct=(pl.when(pl.col("Att") == pl.lit(0)).then(0).otherwise(pl.col("Comp") / pl.col("Att"))),
            # null, not 0, for a passer who only took sacks: no attempt, no expectation
            xCompPct=pl.when(pl.col("Att") > 0).then(pl.col("xComp") / pl.col("Att")),
        )
        .with_columns(
            CPOE=(pl.col("CompPct") - pl.col("xCompPct")),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
        .join(_air_yards_box(pass_box, "passer_player_name"), on=["pos_team", "passer_player_name"], how="left")
    )


def team_totals(play_df: pl.DataFrame) -> pl.DataFrame:
    """Combine team play counts, yardage and EPA before situation filters."""
    return (
        _group_totals(
            play_df,
            ["pos_team"],
            EPA_plays=pl.col("play").sum(),
            # an interception's statYardage is the RETURN, the defense's yards: zero it, as CFB does
            total_yards=pl.when(pl.col("int") == True).then(0).otherwise(pl.col("statYardage")).sum(),
            EPA_overall_total=pl.col("EPA").sum(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )


def penalty_splits(play_df: pl.DataFrame) -> pl.DataFrame:
    """Summarize flagged plays from the possession team's perspective."""
    return (
        _group_totals(
            play_df,
            ["pos_team"],
            where=pl.col("penalty_flag") == True,
            total_pen_yards=pl.col("statYardage").sum(),
            EPA_penalty=pl.col("EPA_penalty").sum(),
            penalty_first_downs_created=pl.col("penalty_1st_conv").sum(),
            penalty_first_downs_created_rate=pl.col("penalty_1st_conv").mean(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )


def scrimmage_totals(play_df: pl.DataFrame) -> pl.DataFrame:
    """Compute scrimmage totals once for each possession team."""
    return (
        _group_totals(
            play_df,
            ["pos_team"],
            where=pl.col("scrimmage_play") == True,
            scrimmage_plays=pl.col("scrimmage_play").sum(),
            EPA_overall_off=pl.col("EPA").sum(),
            EPA_overall_offense=pl.col("EPA").sum(),
            EPA_per_play=pl.col("EPA").mean(),
            EPA_non_explosive=pl.col("EPA_non_explosive").sum(),
            EPA_non_explosive_per_play=pl.col("EPA_non_explosive").mean(),
            EPA_explosive=pl.col("EPA_explosive").sum(),
            EPA_explosive_rate=pl.col("EPA_explosive").mean(),
            passes_rate=pl.col("pass").mean(),
            # Exclude the interception's return yardage (its statYardage) from offense, as
            # CFB does; the INT stays a 0-yard play in the yards_per_play denominator.
            off_yards=pl.when(pl.col("int") == True).then(0).otherwise(pl.col("statYardage")).sum(),
            total_off_yards=pl.when(pl.col("int") == True).then(0).otherwise(pl.col("statYardage")).sum(),
            yards_per_play=pl.when(pl.col("int") == True).then(0).otherwise(pl.col("statYardage")).mean(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )


def special_teams(play_df: pl.DataFrame) -> pl.DataFrame:
    """Aggregate special teams EPA and kick counts by possession team."""
    return (
        _group_totals(
            play_df,
            ["pos_team"],
            where=pl.col("sp") == True,
            special_teams_plays=pl.col("sp").sum(),
            EPA_sp=pl.col("EPA_sp").sum(),
            EPA_special_teams=pl.col("EPA_sp").sum(),
            field_goals=pl.col("fg_attempt").sum(),
            EPA_fg=pl.col("EPA_fg").sum(),
            punt_plays=pl.col("punt_play").sum(),
            EPA_punt=pl.col("EPA_punt").sum(),
            kickoff_plays=pl.col("kickoff_play").sum(),
            EPA_kickoff=pl.col("EPA_kickoff").sum(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )


def passing_splits(play_df: pl.DataFrame) -> pl.DataFrame:
    """Build team passing efficiency and scoring splits."""
    return (
        _group_totals(
            play_df,
            ["pos_team"],
            where=(pl.col("pass") == True) & (pl.col("scrimmage_play") == True),
            fill=_fill_numbers,
            passes=pl.col("pass").sum(),
            pass_yards=pl.col("yds_receiving").sum(),
            # NFL box "net passing yards": gross passing yards less the yards lost to sacks
            pass_yards_net=(pl.col("yds_receiving") + pl.col("yds_sacked")).sum(),
            # a sack is a 0-yard dropback in passes / yards_per_pass; yards_per_dropback adds its (negative) yards
            # back: (pass_yards + sack_yards) over the same dropbacks, the basis of SDV's `yardsdropback`
            sack_yards=pl.col("yds_sacked").sum(),
            yards_per_pass=pl.col("yds_receiving").mean(),
            yards_per_dropback=(pl.col("yds_receiving") + pl.col("yds_sacked")).mean(),
            passing_first_downs_created=pl.col("first_down_created").sum(),
            passing_first_downs_created_rate=pl.col("first_down_created").mean(),
            EPA_passing_overall=pl.col("EPA").sum(),
            EPA_passing_per_play=pl.col("EPA").mean(),
            EPA_explosive_passing=pl.col("EPA_explosive").sum(),
            EPA_explosive_passing_rate=pl.col("EPA_explosive").mean(),
            EPA_non_explosive_passing=pl.col("EPA_non_explosive").sum(),
            EPA_non_explosive_passing_per_play=pl.col("EPA_non_explosive").mean(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )


def rushing_splits(play_df: pl.DataFrame) -> pl.DataFrame:
    """Build team designed-rush splits separately from kneel-inclusive totals."""
    return (
        _group_totals(
            play_df,
            ["pos_team"],
            where=(pl.col("rush") == True) & (pl.col("scrimmage_play") == True),
            fill=_fill_numbers,
            rushes=pl.col("rush").sum(),
            rush_yards=pl.col("yds_rushed").sum(),
            yards_per_rush=pl.col("yds_rushed").mean(),
            rushing_power_rate=pl.col("power_rush_attempt").mean(),
            rushing_first_downs_created=pl.col("first_down_created").sum(),
            rushing_first_downs_created_rate=pl.col("first_down_created").mean(),
            EPA_rushing_overall=pl.col("EPA").sum(),
            EPA_rushing_per_play=pl.col("EPA").mean(),
            EPA_explosive_rushing=pl.col("EPA_explosive").sum(),
            EPA_explosive_rushing_rate=pl.col("EPA_explosive").mean(),
            EPA_non_explosive_rushing=pl.col("EPA_non_explosive").sum(),
            EPA_non_explosive_rushing_per_play=pl.col("EPA_non_explosive").mean(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )


def owned_drive_rows(play_df: pl.DataFrame) -> pl.DataFrame:
    """Select one row per drive after resolving inconsistent possession labels."""
    # Drive-level columns repeat on every play of a drive, so drive metrics take one row
    # per drive (the CFB box's rules, so the leagues agree). ESPN files the snap after a
    # turnover under the drive that just ended (drive.id spans both offenses): only the
    # labeled owner's snaps count, unless none of the drive's snaps are the owner's
    # (swapped labels). A start at yard line 0 is a missing start, not one in the end zone.
    _scrimmage = play_df.filter(pl.col("scrimmage_play") == True)  # noqa: E712
    if "drive.team.abbreviation" in _scrimmage.columns:
        _owned = (
            (
                pl.when(pl.col("drive.team.abbreviation") == pl.col("homeTeamAbbrev"))
                .then(pl.col("homeTeamId"))
                .when(pl.col("drive.team.abbreviation") == pl.col("awayTeamAbbrev"))
                .then(pl.col("awayTeamId"))
            ).cast(pl.Int64)
            == pl.col("pos_team").cast(pl.Int64)
        ).fill_null(False)
        _scrimmage = _scrimmage.filter(_owned | ~_owned.any().over("drive.id"))
    return (
        _scrimmage.group_by(["pos_team", "def_pos_team", "drive.id"], maintain_order=True)
        .agg(pl.col("drive_start", "drive.yards", "drive.offensivePlays", "drive_stopped").first())
        .with_columns(drive_start=pl.when(pl.col("drive_start") > 0).then(pl.col("drive_start")))
    )


def defensive_box(play_df: pl.DataFrame, drive_rows: pl.DataFrame) -> pl.DataFrame:
    """Join defensive base and havoc statistics on the defending team."""
    def_base_box = (
        _group_totals(
            play_df,
            ["def_pos_team"],
            where=pl.col("scrimmage_play") == True,
            scrimmage_plays=pl.col("scrimmage_play").sum(),
            TFL=pl.col("TFL").sum(),
            TFL_pass=pl.col("TFL_pass").sum(),
            TFL_rush=pl.col("TFL_rush").sum(),
            havoc_total=pl.col("havoc").sum(),
            havoc_total_rate=pl.col("havoc").mean(),
            # not the ones a punt's coverage forces off this club's returner
            fumbles=(pl.col("forced_fumble") & (pl.col("forced_fumble_team") == pl.col("def_pos_team"))).sum(),
            def_int=pl.col("int").sum(),
        )
        # one vote per drive faced, not per play: a long drive is still one stop or not
        .join(
            drive_rows.group_by(["def_pos_team"]).agg(drive_stopped_rate=100 * pl.col("drive_stopped").mean()),
            on="def_pos_team",
            how="left",
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(
            def_pos_team=pl.col("def_pos_team").cast(pl.Int32),
        )
    )

    def_box_havoc_pass = (
        _group_totals(
            play_df,
            ["def_pos_team"],
            where=(pl.col("pass") == True) & (pl.col("scrimmage_play") == True),
            num_pass_plays=pl.col("pass").sum(),
            havoc_total_pass=pl.col("havoc").sum(),
            havoc_total_pass_rate=pl.col("havoc").mean(),
            sacks=pl.col("sack_vec").sum(),
            sacks_rate=pl.col("sack_vec").mean(),
            pass_breakups=pl.col("pass_breakup").sum(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(
            def_pos_team=pl.col("def_pos_team").cast(pl.Int32),
        )
    )

    def_box_havoc_rush = (
        _group_totals(
            play_df,
            ["def_pos_team"],
            where=(pl.col("rush") == True) & (pl.col("scrimmage_play") == True),
            havoc_total_rush=pl.col("havoc").sum(),
            havoc_total_rush_rate=pl.col("havoc").mean(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(
            def_pos_team=pl.col("def_pos_team").cast(pl.Int32),
        )
    )

    def_data_frames = [def_base_box, def_box_havoc_pass, def_box_havoc_rush]
    return reduce(
        lambda left, right: left.join(right, on=["def_pos_team"], how="full", coalesce=True),
        def_data_frames,
    )


def turnover_totals(play_df: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Return losses, auxiliary counts and fumbles credited to the responsible team."""
    pos_ev = play_df.filter(pl.col("is_pos_team_turnover") == True).select(
        team=pl.col("pos_team").cast(pl.Int32),
        is_int=pl.col("int_turnover"),
        is_st=(pl.col("pos_fumble_lost") & pl.col("is_st_turnover")),
    )
    def_ev = play_df.filter(pl.col("is_def_pos_team_turnover") == True).select(
        team=pl.col("def_pos_team").cast(pl.Int32),
        is_int=pl.lit(False),
        is_st=(pl.col("def_fumble_lost") & pl.col("is_st_turnover")),
    )
    to_events = pl.concat([pos_ev, def_ev], how="vertical")

    to_lost = (
        to_events.group_by(["team"])
        .agg(
            turnovers=pl.len(),
            st_turnovers_lost=pl.col("is_st").sum(),
            Int=pl.col("is_int").sum(),
            fumbles_lost=(pl.col("is_int") == False).sum(),
        )
        .rename({"team": "pos_team"})
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )
    to_aux = _group_totals(
        play_df, ["pos_team"], where=pl.col("scrimmage_play") == True, pass_breakups=pl.col("pass_breakup").sum()
    ).with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    # Fumbles sit on the same plays as fumbles_lost (every play, kicks included) and on the
    # team that put the ball on the ground: on a punt pos_team is the KICKING team, so a
    # returner's muff grouped by pos_team lands on the wrong side.
    _fumbler = (
        pl.coalesce(pl.col("fumbling_team"), pl.col("pos_team"))
        if "fumbling_team" in play_df.columns
        else pl.col("pos_team")
    )
    _fumble_lost = (
        pl.when(_fumbler == pl.col("pos_team")).then(pl.col("pos_fumble_lost")).otherwise(pl.col("def_fumble_lost"))
    ).fill_null(False)
    to_fum = (
        play_df.filter(pl.col("fumble_or_muff") == True)  # noqa: E712
        .group_by(_fumbler.cast(pl.Int32).alias("pos_team"))
        .agg(total_fumbles=pl.len(), fumbles_recovered=(_fumble_lost == False).sum())  # noqa: E712
    )

    return to_lost, to_aux, to_fum


def drive_totals(drive_rows: pl.DataFrame) -> pl.DataFrame:
    """Aggregate unique drive rows by possession team before adding starting EP."""
    return (
        drive_rows.group_by(["pos_team"])
        .agg(
            drive_total_available_yards=pl.col("drive_start").sum(),
            drive_total_gained_yards=pl.col("drive.yards").sum(),
            avg_field_position=pl.col("drive_start").mean(),
            plays_per_drive=pl.col("drive.offensivePlays").mean(),
            yards_per_drive=pl.col("drive.yards").mean(),
            drives=pl.col("drive.id").n_unique(),
            # the rate alone caps a drive's gain at what it had available
            drive_total_gained_yards_rate=pl.when(pl.col("drive_start").sum() > 0).then(
                100 * pl.col("drive.yards").clip(0, pl.col("drive_start")).sum() / pl.col("drive_start").sum()
            ),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(
            pos_team=pl.col("pos_team").cast(pl.Int32),
        )
    )
