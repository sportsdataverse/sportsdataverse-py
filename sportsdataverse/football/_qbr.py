"""Shared ESPN quarterback rating features."""

from __future__ import annotations

import polars as pl


def add_qbr_features(play_df: pl.DataFrame) -> pl.DataFrame:
    """Compute per-play QBR inputs for ESPN CFB and NFL after EPA and WP scoring."""
    play_df = (
        play_df.with_columns(
            qbr_epa=pl.when(pl.col("EPA") < -5.0)
            .then(-5.0)
            .when(pl.col("fumble_vec") == True)
            .then(-3.5)
            .otherwise(pl.col("EPA")),
            weight=pl.when(pl.col("home_wp_before") < 0.1)
            .then(0.6)
            .when((pl.col("home_wp_before") >= 0.1).and_(pl.col("home_wp_before") < 0.2))
            .then(0.9)
            .when((pl.col("home_wp_before") >= 0.8).and_(pl.col("home_wp_before") < 0.9))
            .then(0.9)
            .when(pl.col("home_wp_before") > 0.9)
            .then(0.6)
            .otherwise(1),
            non_fumble_sack=pl.when((pl.col("sack_vec") == True).and_(pl.col("fumble_vec") == False))
            .then(True)
            .otherwise(False),
        )
        .with_columns(
            sack_epa=pl.when(pl.col("non_fumble_sack") == True).then(pl.col("qbr_epa")).otherwise(None),
            pass_epa=pl.when(pl.col("pass") == True).then(pl.col("qbr_epa")).otherwise(None),
            rush_epa=pl.when(pl.col("rush") == True).then(pl.col("qbr_epa")).otherwise(None),
            pen_epa=pl.when(pl.col("penalty_flag") == True).then(pl.col("qbr_epa")).otherwise(None),
        )
        .with_columns(
            sack_weight=pl.when(pl.col("non_fumble_sack") == True).then(pl.col("weight")).otherwise(None),
            pass_weight=pl.when(pl.col("pass") == True).then(pl.col("weight")).otherwise(None),
            rush_weight=pl.when(pl.col("rush") == True).then(pl.col("weight")).otherwise(None),
            pen_weight=pl.when(pl.col("penalty_flag") == True).then(pl.col("weight")).otherwise(None),
        )
        .with_columns(
            action_play=pl.col("EPA") != 0,
            athlete_name=pl.when(pl.col("passer_player_name").is_not_null())
            .then(pl.col("passer_player_name"))
            .when(pl.col("rusher_player_name").is_not_null())
            .then(pl.col("rusher_player_name"))
            .otherwise(None),
        )
    )
    return play_df
