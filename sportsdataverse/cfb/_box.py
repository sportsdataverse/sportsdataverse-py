"""Private CFB box tables. Keep NCAA counting conventions separate from NFL scoring."""

from __future__ import annotations

import json
from functools import reduce

import polars as pl

from sportsdataverse.cfb._yardage import ball_yards, penalty_typed_carry_or_pass
from sportsdataverse.football.box import _avg_start_ep, _first_down_box, _team_rush_tables
from sportsdataverse.football.box import fill_missing as _fill_missing
from sportsdataverse.football.box import group_totals as _group_totals
from sportsdataverse.football.espn_box import espn_passes_defended as _espn_passes_defended


def rushing_tables(play_df: pl.DataFrame, ran: pl.Expr) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Return the player box and the countable carries used by the team aggregates."""
    rush_box = play_df.filter(ran)
    # The counting columns (Car / Yds / YPC / Rush_TD here, rushing_attempts / rushing_yards
    # on the team row) follow the NCAA box convention ESPN's CFB box uses: a sack is a rush
    # by the passer for the yards lost, and a kneel-down is a TEAM rush. The EPA / WPA / SR /
    # Fum columns, and the team `rushes` / `rush_yards` the rush rates divide by, stay on
    # designed rushes (`rush_box`).
    # a sack for a safety is `sack` but not `sack_vec`
    box_sack = (pl.col("sack_vec") == True) | ((pl.col("sack") == True) & (pl.col("type.text") == "Safety"))
    rush_count_box = (
        play_df.filter(ran | (box_sack & (pl.col("scrimmage_play") == True)) | (pl.col("kneel_down") == True))
        .with_columns(
            rusher_player_name=pl.when(pl.col("kneel_down") == True)
            .then(pl.lit("TEAM"))
            .when(box_sack)
            .then(pl.col("passer_player_name"))
            .otherwise(pl.col("rusher_player_name")),
            box_rush_yds=pl.when(box_sack)
            # yds_sacked is null where the text states no loss ("intentional grounding"
            # filed as a Sack); the play's statYardage is then the yards it cost. Not on a
            # fumbled sack: its statYardage can be the return.
            .then(
                pl.coalesce(
                    pl.col("yds_sacked"),
                    pl.when(pl.col("fumble_vec") == False).then(pl.col("statYardage")),
                )
            )
            # a kneel whose text states no yardage ("takes a knee") costs its statYardage
            .otherwise(
                pl.coalesce(pl.col("yds_rushed"), pl.when(pl.col("kneel_down") == True).then(pl.col("statYardage")))
            ),
        )
        .select("pos_team", "rusher_player_name", "box_rush_yds", "rush_td")
        .pipe(_fill_missing)
    )
    rusher_count_box = (
        _group_totals(
            rush_count_box,
            ["pos_team", "rusher_player_name"],
            Car=pl.len(),
            Yds=pl.col("box_rush_yds").sum(),
            Rush_TD=pl.col("rush_td").sum(),
            YPC=pl.col("box_rush_yds").mean(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )
    rusher_box = (
        _group_totals(
            rush_box,
            ["pos_team", "rusher_player_name"],
            fill=_fill_missing,
            EPA=pl.col("EPA").sum(),
            EPA_per_Play=pl.col("EPA").mean(),
            WPA=pl.col("wpa").sum(),
            SR=pl.col("EPA_success").mean(),
            Fum=pl.col("fumble_vec").sum(),
            Fum_Lost=pl.col("fumble_lost").sum(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )
    rusher_box = (
        rusher_count_box.join(
            rusher_box, on=["pos_team", "rusher_player_name"], how="full", coalesce=True, nulls_equal=True
        )
        # a sack- or kneel-only line has no designed rush: its sums are 0, its rates null
        .with_columns(pl.col("Car", "Yds", "Rush_TD", "EPA", "WPA", "Fum", "Fum_Lost").fill_null(0))
        .sort("Car", descending=True)  # 0.36-live: box tables sorted by volume
    )
    return rusher_box, rush_count_box


def _penalty_first_down() -> pl.Expr:
    """An accepted penalty gave the first down."""
    return (
        (pl.col("penalty_1st_conv") == True)
        & (pl.col("penalty_declined") == False)
        & (pl.col("penalty_offset") == False)
    )


def _own_first_down() -> pl.Expr:
    """``first_down_created`` for the rushing and passing counts, without what the penalty count already holds.

    A run or pass ESPN typed "Penalty" can carry both. ESPN's team total counts it once.
    """
    counted_as_penalty = (penalty_typed_carry_or_pass() & _penalty_first_down()).fill_null(False)
    return pl.when(counted_as_penalty).then(False).otherwise(pl.col("first_down_created"))


def _penalty_tables(play_df: pl.DataFrame, accepted: pl.Expr) -> tuple[pl.DataFrame, pl.DataFrame]:
    team_pen_box = (
        _group_totals(
            play_df,
            ["pos_team"],
            where=pl.col("penalty_flag") == True,
            total_pen_yards=pl.col("statYardage").sum(),
            EPA_penalty=pl.col("EPA_penalty").sum(),
            # Only ACCEPTED penalties award a first down; a declined/offsetting penalty
            # whose text mentions "1st down" earned it from the play (counted as a
            # passing/rushing first down), so excluding them avoids double-counting.
            penalty_first_downs_created=_penalty_first_down().sum(),
            penalty_first_downs_created_rate=_penalty_first_down().mean(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )

    team_penalized_box = (
        _group_totals(
            play_df,
            ["penalized_team"],
            where=accepted & pl.col("penalized_team").is_not_null(),
            penalties=pl.len(),
            # signed in the offense's frame by the fouling side: the charged team's yards are the magnitude
            penalty_yards=pl.col("penalty_yards_signed").abs().sum(),
        )
        .rename({"penalized_team": "pos_team"})
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )
    return team_pen_box, team_penalized_box


def _scrimmage_tables(play_df: pl.DataFrame, ran: pl.Expr) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    team_scrimmage_box = (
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
            # A3 (0.36-live): exclude interception plays so a pick-six's RETURN
            # yardage (carried in statYardage on the offensive INT play) isn't
            # counted as offense. Zeroing keeps the INT as a 0-yard play, so the
            # yards_per_play denominator is unchanged (matches 0.36-live's
            # statYardage zeroing) without mutating the shared statYardage column.
            off_yards=pl.when(pl.col("int") == False).then(ball_yards()).otherwise(0).sum(),
            total_off_yards=pl.when(pl.col("int") == False).then(ball_yards()).otherwise(0).sum(),
            yards_per_play=pl.when(pl.col("int") == False).then(ball_yards()).otherwise(0).mean(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )
    team_scrimmage_box_pass = (
        _group_totals(
            play_df,
            ["pos_team"],
            where=(pl.col("pass") == True) & (pl.col("scrimmage_play") == True),
            fill=_fill_missing,
            passes=pl.col("pass").sum(),
            pass_yards=pl.col("yds_receiving").sum(),
            yards_per_pass=pl.col("yds_receiving").mean(),
            sack_yards=pl.col("yds_sacked").sum(),
            # sack-inclusive, the basis of SDV's `yardsdropback`: (pass_yards + sack_yards)
            # over the same dropbacks. yards_per_pass counts a sack as a 0-yard dropback.
            yards_per_dropback=(pl.col("yds_receiving") + pl.col("yds_sacked")).mean(),
            passing_first_downs_created=_own_first_down().sum(),
            passing_first_downs_created_rate=_own_first_down().mean(),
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

    team_scrimmage_box_rush = (
        _group_totals(
            play_df,
            ["pos_team"],
            where=ran,
            fill=_fill_missing,
            rushes=pl.col("rush").sum(),
            rush_yards=pl.col("yds_rushed").sum(),
            yards_per_rush=pl.col("yds_rushed").mean(),
            rushing_power_rate=pl.col("power_rush_attempt").mean(),
            rushing_first_downs_created=_own_first_down().sum(),
            rushing_first_downs_created_rate=_own_first_down().mean(),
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
    return team_scrimmage_box, team_scrimmage_box_pass, team_scrimmage_box_rush


def team_table(play_df: pl.DataFrame, rush_count_box: pl.DataFrame, ran: pl.Expr, accepted: pl.Expr) -> pl.DataFrame:
    """Join per-team aggregates in the public column order."""
    team_base_box = (
        _group_totals(
            play_df,
            ["pos_team"],
            EPA_plays=pl.col("play").sum(),
            # A3 (0.36-live): exclude interception plays so a pick-six's RETURN
            # yardage isn't attributed to the offense that threw it -- consistent
            # with the off_yards/drive exclusions above.
            total_yards=pl.when(pl.col("int") == False).then(ball_yards()).otherwise(0).sum(),
            EPA_overall_total=pl.col("EPA").sum(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )
    team_pen_box, team_penalized_box = _penalty_tables(play_df, accepted)
    team_scrimmage_box, team_scrimmage_box_pass, team_scrimmage_box_rush = _scrimmage_tables(play_df, ran)
    team_sp_box = (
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
    # NCAA box totals (sacks and kneels included; see rush_count_box). `rushes` / `rush_yards`
    # above stay designed rushes: the rush rates and EPA divide by them.
    team_rush = _team_rush_tables(play_df, rush_count_box, yards=pl.col("box_rush_yds"), fill=_fill_missing)

    team_data_frames = [
        team_rush.opportunity,
        team_pen_box,
        team_penalized_box,
        team_sp_box,
        team_scrimmage_box_rush,
        team_rush.counts,
        team_scrimmage_box_pass,
        team_scrimmage_box,
        team_base_box,
        team_rush.scrimmage,
        team_rush.power,
        team_rush.rushing,
        _first_down_box(play_df),
    ]
    return reduce(
        lambda left, right: left.join(right, on=["pos_team"], how="full", coalesce=True),
        team_data_frames,
    )


def drive_rows(play_df: pl.DataFrame) -> pl.DataFrame:
    """Select one row per drive shared by the offensive and defensive summaries."""
    # One row per drive for the drive-level columns, which repeat on every play of
    # the drive (averaging them over plays weights a drive by its length). ESPN files
    # the snap after a turnover under the drive that just ended, so a drive id can
    # hold the other offense's snaps: keep the drive owner's rows, unless none of the
    # drive's snaps are the owner's (a mislabeled drive team, e.g. game 401634210).
    drive_abbr = pl.col("drive.team.abbreviation") if "drive.team.abbreviation" in play_df.columns else pl.lit(None)
    owned = (
        pl.when(drive_abbr == pl.col("homeTeamAbbrev"))
        .then(pl.col("homeTeamId"))
        .when(drive_abbr == pl.col("awayTeamAbbrev"))
        .then(pl.col("awayTeamId"))
        == pl.col("pos_team")
    ).fill_null(False)
    per_drive = (
        play_df.filter(pl.col("scrimmage_play") == True)
        .filter(owned | ~owned.any().over("drive.id"))
        .group_by(["pos_team", "def_pos_team", "drive.id"])
        .agg(pl.col("drive_start", "drive.yards", "drive.offensivePlays", "drive_stopped").first())
        # ESPN ships start yardLine 0 on ~0.7% of drives: no drive starts in the end zone, so
        # that is a missing start, not 0 available yards. A drive gains at most what it had
        # available (the excess is penalty yardage or a misfiled start spot).
        .with_columns(drive_start=pl.when(pl.col("drive_start") > 0).then(pl.col("drive_start")))
        .with_columns(
            _gained=pl.when(pl.col("drive_start").is_not_null()).then(
                pl.col("drive.yards").cast(pl.Float32).clip(0, pl.col("drive_start"))
            ),
        )
    )
    return per_drive


def defensive_table(play_df: pl.DataFrame, per_drive: pl.DataFrame) -> pl.DataFrame:
    """Join drive-level stops with defensive performance and havoc totals."""
    def_drive_box = (
        per_drive.group_by(["def_pos_team"])
        .agg(drive_stopped_rate=100 * pl.col("drive_stopped").mean())
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(def_pos_team=pl.col("def_pos_team").cast(pl.Int32))
    )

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
            fumbles=pl.col("forced_fumble").sum(),
            def_int=pl.col("int").sum(),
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

    def_data_frames = [def_base_box, def_drive_box, def_box_havoc_pass, def_box_havoc_rush]
    return reduce(
        lambda left, right: left.join(right, on=["def_pos_team"], how="full", coalesce=True),
        def_data_frames,
    )


def _turnover_events(play_df: pl.DataFrame, team_ids: list[int]) -> pl.DataFrame:
    # Per-side turnover events. `is_pos_team_turnover` / `is_def_pos_team_turnover` are
    # set PER PLAY and a single play can set BOTH -- e.g. an interception returned and
    # fumbled back, or offense fumbles then the recovering defense fumbles it back. Emit
    # one event row per side that fired, keyed by the LOSING team, so team turnovers
    # match the official box's per-event accounting (a play can be a turnover for both).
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
        play_df,
        ["pos_team"],
        where=pl.col("scrimmage_play") == True,
        pass_breakups=pl.col("pass_breakup").sum(),
    ).with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    # Fumbles on the play set fumbles_lost uses (every play, special teams too),
    # charged to the team that fumbled: on a punt pos_team is the kicking team,
    # so a returner's muff would otherwise land on the wrong side.
    lost_by_fumbler = (
        pl.when(pl.col("fumbling_team") == pl.col("pos_team"))
        .then(pl.col("pos_fumble_lost"))
        .otherwise(pl.col("def_fumble_lost"))
    )
    to_fum = _group_totals(
        play_df,
        ["fumbling_team"],
        where=(pl.col("fumble_or_muff") == True) & pl.col("fumbling_team").is_not_null(),
        total_fumbles=pl.len(),
        fumbles_recovered=(lost_by_fumbler == False).sum(),
    ).select(pl.col("fumbling_team").cast(pl.Int32).alias("pos_team"), "total_fumbles", "fumbles_recovered")

    return (
        pl.DataFrame({"pos_team": team_ids}, schema={"pos_team": pl.Int32})
        .join(to_lost, on="pos_team", how="left")
        .join(to_aux, on="pos_team", how="left")
        .join(to_fum, on="pos_team", how="left")
        .fill_null(0)
        .with_columns(team_id=pl.col("pos_team"))
    )


def turnover_rows(
    play_df: pl.DataFrame, team_ids: list[int], espn_box: dict | None, espn_team_box: dict[int, dict]
) -> list[dict]:
    """Overlay official counts and calculate margins against the other side."""
    turnover_box = _turnover_events(play_df, team_ids)
    turnover_box_json = json.loads(turnover_box.write_json())

    # identity-keyed margins / luck (never list index).
    # Int and total_fumbles are all-play (to_lost / to_fum); pass_breakups are scrimmage-only (to_aux).
    # Gained-side fields are the opponent's lost-side fields (a 2-team game: every
    # turnover one team loses, the other gains).
    by_id = {int(r["pos_team"]): r for r in turnover_box_json}

    # Source the countable turnover totals DIRECTLY from ESPN's official box where it
    # is available (authoritative). The play-by-play derivation -- which we still
    # compute and validate against ESPN -- is retained under ``*_pbp`` keys and is the
    # fallback for games ESPN does not cover.
    for tid, r in by_id.items():
        r["turnovers_pbp"] = r.get("turnovers", 0)
        r["Int_pbp"] = int(r.get("Int", 0))
        r["fumbles_lost_pbp"] = r.get("fumbles_lost", 0)
        e = espn_team_box.get(tid)
        r["espn_sourced"] = bool(e)
        if not e:
            continue
        if isinstance(e.get("turnovers"), int):
            r["turnovers"] = e["turnovers"]
        if isinstance(e.get("interceptions"), int):
            r["Int"] = e["interceptions"]
        if isinstance(e.get("fumblesLost"), int):
            r["fumbles_lost"] = e["fumblesLost"]

    # Passes defended against each team's throws come from the opponent's ESPN box PD.
    # The text pass_breakups follow ESPN's "broken up by" wording, whose coverage swings
    # by season and mid-season (2.2% of 2024 incompletions, 27% from 2025 week 9), and
    # expected_turnovers swung with it. ESPN's college PD excludes interceptions (it equals
    # pass_breakups once the wording is complete; ~70% of 2023-26 interceptors carry PD 0),
    # so add Int. None where the box has no PD (pre-2019, most of 2019-22): text formula.
    box_pd = _espn_passes_defended(espn_box)
    for tid, r in by_id.items():
        r["Int"] = int(r.get("Int", 0))
        pd = box_pd.get(next((x for x in team_ids if x != tid), tid))
        r["passes_defended"] = None if pd is None else pd + r["Int"]
        defended = r["passes_defended"] if pd is not None else r.get("pass_breakups", 0) + r["Int"]
        r["expected_turnovers"] = (0.5 * r.get("total_fumbles", 0)) + 0.22 * defended
    for tid, r in by_id.items():
        others = [x for x in team_ids if x != tid]
        opp = by_id[others[0]] if others else r  # degenerate (home==away id): self as opponent
        r["expected_turnover_margin"] = opp["expected_turnovers"] - r["expected_turnovers"]
        r["turnover_margin"] = opp["turnovers"] - r["turnovers"]
        r["turnover_luck"] = 5.0 * (r["turnover_margin"] - r["expected_turnover_margin"])
        # takeaways gained = turnovers the opponent lost
        r["takeaways"] = opp["turnovers"]
        r["st_turnovers_gained"] = opp["st_turnovers_lost"]
        r["fumble_recoveries_gained"] = opp["fumbles_lost"]
    return [by_id[t] for t in team_ids]


def drives_table(play_df: pl.DataFrame, per_drive: pl.DataFrame, full_game: pl.DataFrame | None) -> pl.DataFrame:
    """Value drives at their full-game start even when the caller selects a window."""
    drives_data = (
        per_drive.group_by(["pos_team"])
        .agg(
            drive_total_available_yards=pl.col("drive_start").sum(),
            drive_total_gained_yards=pl.col("drive.yards").sum(),
            avg_field_position=pl.col("drive_start").mean(),
            plays_per_drive=pl.col("drive.offensivePlays").mean(),
            yards_per_drive=pl.col("drive.yards").mean(),
            drives=pl.col("drive.id").n_unique(),
            drive_total_gained_yards_rate=pl.when(pl.col("drive_start").sum() > 0).then(
                100 * pl.col("_gained").sum() / pl.col("drive_start").sum()
            ),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(
            pos_team=pl.col("pos_team").cast(pl.Int32),
        )
    )
    # Drive starts in EP units on the league's field-position curve. On a window of the
    # game (Game on Paper's quarter / half boxes re-run this on a slice of plays_frame),
    # each drive is valued at its first snap of the whole game, not of the window.
    from sportsdataverse.cfb.cfb_field_position import load_fp_curve as _load_curve

    start_ep = _avg_start_ep(play_df, _load_curve(), full_game)
    assert drives_data.schema["pos_team"] == start_ep.schema["pos_team"]
    return drives_data.join(start_ep, on="pos_team", how="left")
