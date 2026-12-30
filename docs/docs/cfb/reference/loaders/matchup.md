---
title: "CFB dataset loaders — Matchup"
sidebar_label: "Matchup"
sidebar_position: 5
description: "CFB dataset loaders — Matchup — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# CFB dataset loaders — Matchup

## load_cfb_matchup_features

Release: [cfb_matchup_features](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_matchup_features) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_matchup_features/cfb_matchup_features_{season}.parquet`

:::caution[Coverage]
One row per (game, FBS team): what the team had done before kickoff. Every value is computed from the team's plays in games dated strictly before this one, on offense (off_) and against its opponents (def_), so the frame can feed a pregame model without look-ahead; a team's first game of the season is null. The EPA columns are SportsDataverse's own, on one model for every season; files published before December 25, 2026 held CollegeFootballData's ppa on another scale, so refit what was trained on them. Published 2014-2026.
:::

### Returns {#load_cfb_matchup_features-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the game (Int64), the calendar year it started in. |
| `week` | Int64 | Week of the game as CollegeFootballData numbers it (Int64). |
| `season_type` | String | "regular" or "postseason". |
| `game_id` | Int64 | ESPN game id (Int64); with team_id it keys the row. |
| `start_date` | String | Kickoff as an ISO 8601 UTC timestamp (String). |
| `team_id` | Int64 | ESPN team id (Int64). |
| `team` | String | School name as CollegeFootballData writes it. |
| `off_plays_per_game` | Float64 | Median plays the offense ran per game over the team's earlier games of the season. |
| `off_3d_per_game` | Float64 | Median third-down plays per game over the team's earlier games of the season. |
| `off_epa` | Float64 | Mean EPA per rush or pass over the team's earlier games of the season, from load_cfb_adv_team_gamelog's EPA model (one model for every season). |
| `off_pass_epa` | Float64 | Mean EPA per pass over the team's earlier games of the season, from load_cfb_adv_team_gamelog's EPA model. |
| `off_rush_epa` | Float64 | Mean EPA per rush over the team's earlier games of the season, from load_cfb_adv_team_gamelog's EPA model. |
| `off_rroe` | Float64 | Rush rate over expected over the team's earlier games of the season: the mean of rush (1 or 0) minus the modeled chance of a rush in that situation. |
| `off_1st_down_rush_rate` | Float64 | Share of first-down plays that were rushes over the team's earlier games of the season. |
| `off_scoring_opp_rate_oe` | Float64 | Scoring-opportunity rate over expected over the team's earlier games of the season: the mean over drives started more than 40 yards out of reaching a first down inside the 40 (or scoring a touchdown) minus the modeled chance of it. |
| `off_pts_per_scoring_opp` | Float64 | Mean points on the drives that became a scoring opportunity over the team's earlier games of the season. |
| `off_starting_fp` | Float64 | Mean yards to the end zone at the start of drives that followed a punt over the team's earlier games of the season; lower is better field position for the offense. |
| `off_wepa` | Float64 | Mean weighted EPA per play over the team's earlier games of the season: play-by-play EPA scaled by 120 fitted situational weights. Its 2026 values come from a newer expected-points model and run higher than earlier seasons. |
| `off_success_rate` | Float64 | Share of plays that were successful over the team's earlier games of the season, 0 to 1. |
| `off_early_success_rate` | Float64 | Success rate on first and second down over the team's earlier games of the season, 0 to 1. |
| `off_late_success_rate` | Float64 | Success rate on third down over the team's earlier games of the season, 0 to 1. |
| `off_pass_success_rate` | Float64 | Success rate on passes over the team's earlier games of the season, 0 to 1. |
| `off_rush_success_rate` | Float64 | Success rate on rushes over the team's earlier games of the season, 0 to 1. |
| `off_3rd_down_pct` | Float64 | Share of first-, second- and third-down plays that were third downs over the team's earlier games of the season; how often third down came up, not a conversion rate. |
| `def_plays_per_game` | Float64 | Median plays the opponents ran per game by the opponents against the team over its earlier games of the season. |
| `def_3d_per_game` | Float64 | Median third-down plays per game by the opponents against the team over its earlier games of the season. |
| `def_epa` | Float64 | Mean EPA per rush or pass by the opponents against the team over its earlier games of the season, from load_cfb_adv_team_gamelog's EPA model (one model for every season). |
| `def_pass_epa` | Float64 | Mean EPA per pass by the opponents against the team over its earlier games of the season, from load_cfb_adv_team_gamelog's EPA model. |
| `def_rush_epa` | Float64 | Mean EPA per rush by the opponents against the team over its earlier games of the season, from load_cfb_adv_team_gamelog's EPA model. |
| `def_rroe` | Float64 | Rush rate over expected by the opponents against the team over its earlier games of the season: the mean of rush (1 or 0) minus the modeled chance of a rush in that situation. |
| `def_1st_down_rush_rate` | Float64 | Share of first-down plays that were rushes by the opponents against the team over its earlier games of the season. |
| `def_scoring_opp_rate_oe` | Float64 | Scoring-opportunity rate over expected by the opponents against the team over its earlier games of the season: the mean over drives started more than 40 yards out of reaching a first down inside the 40 (or scoring a touchdown) minus the modeled chance of it. |
| `def_pts_per_scoring_opp` | Float64 | Mean points on the drives that became a scoring opportunity by the opponents against the team over its earlier games of the season. |
| `def_starting_fp` | Float64 | Mean yards to the end zone at the start of drives that followed a punt by the opponents against the team over its earlier games of the season; lower is better field position for the offense. |
| `def_wepa` | Float64 | Mean weighted EPA per play by the opponents against the team over its earlier games of the season: play-by-play EPA scaled by 120 fitted situational weights. Its 2026 values come from a newer expected-points model and run higher than earlier seasons. |
| `def_success_rate` | Float64 | Share of plays that were successful by the opponents against the team over its earlier games of the season, 0 to 1. |
| `def_early_success_rate` | Float64 | Success rate on first and second down by the opponents against the team over its earlier games of the season, 0 to 1. |
| `def_late_success_rate` | Float64 | Success rate on third down by the opponents against the team over its earlier games of the season, 0 to 1. |
| `def_pass_success_rate` | Float64 | Success rate on passes by the opponents against the team over its earlier games of the season, 0 to 1. |
| `def_rush_success_rate` | Float64 | Success rate on rushes by the opponents against the team over its earlier games of the season, 0 to 1. |
| `def_3rd_down_pct` | Float64 | Share of first-, second- and third-down plays that were third downs by the opponents against the team over its earlier games of the season; how often third down came up, not a conversion rate. |
| `off_sec_per_play_mean` | Float64 | Mean game-clock seconds between consecutive rush or pass plays of a drive over the team's earlier games of the season. |
| `off_sec_per_play_median` | Float64 | Median game-clock seconds between consecutive rush or pass plays of a drive over the team's earlier games of the season. |
| `def_sec_per_play_mean` | Float64 | Mean game-clock seconds between consecutive rush or pass plays of a drive by the opponents against the team over its earlier games of the season. |
| `def_sec_per_play_median` | Float64 | Median game-clock seconds between consecutive rush or pass plays of a drive by the opponents against the team over its earlier games of the season. |

```python
load_cfb_matchup_features(seasons=2025)
```

## load_cfb_matchup_line

Release: [cfb_matchup_line](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_matchup_line) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_matchup_line/cfb_matchup_line_{season}.parquet`

:::caution[Coverage]
One row per game between two FBS teams, wide: both teams' form before the game (the load_cfb_matchup_features blocks), last season's full-season figures (prev_), coaches, talent and returning production, pace, betting lines, weather, venue and opponent Elo. Bowl games are left out, College Football Playoff games kept. Two cautions for a pregame model: the quarterback columns name the season's actual main quarterback, known only afterwards, and team and venue details are the current ones for each school. The EPA columns are SportsDataverse's own, on one model for every season; files published before December 25, 2026 held CollegeFootballData's ppa on another scale. Published 2004-2026; 2004 has no season before it, so its prev_ columns are null.
:::

### Returns {#load_cfb_matchup_line-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id (Int64); the row's key. |
| `season` | Int64 | Season of the game (Int64), the calendar year it started in. |
| `week` | Int64 | Week of the game as CollegeFootballData numbers it (Int64). |
| `season_type` | String | "regular" or "postseason". |
| `start_date` | Date | Day of the game (Date). |
| `venue_id` | Int64 | ESPN venue id where the game was played (Int64). |
| `neutral_site` | Boolean | Whether the game was at a neutral site. |
| `conference_game` | Boolean | Whether it was a conference game. |
| `notes` | String | Name or note of the game, such as a bowl or kickoff game; null for most. |
| `home_team_id` | Int64 | ESPN id of the home team (Int64). |
| `home_team` | String | School name of the home team. |
| `away_team_id` | Int64 | ESPN id of the away team (Int64). |
| `away_team` | String | School name of the away team. |
| `home_conference` | String | Conference of the home team that season. |
| `away_conference` | String | Conference of the away team that season. |
| `home_division` | String | Subdivision of the home team ("fbs"). |
| `away_division` | String | Subdivision of the away team ("fbs"). |
| `home_pregame_elo` | Float64 | CollegeFootballData Elo rating of the home team before the game. |
| `away_pregame_elo` | Float64 | CollegeFootballData Elo rating of the away team before the game. |
| `home_points` | Int64 | Final score of the home team; null until the game is played. |
| `away_points` | Int64 | Final score of the away team; null until the game is played. |
| `home_mov` | Int64 | Margin for the home team: home_points minus away_points; null until the game is played. |
| `home_join_name` | String | Name of the home team as the joins between sources use it. |
| `home_team_talent_weighted` | Float64 | Recruiting talent of the home team's roster: a sum of player ratings that counts the best players most. A roster still being filled sums low. |
| `home_talent` | Float64 | CollegeFootballData talent composite of the home team for the season; 0 for the service academies, which it does not rate. |
| `home_off_rtprod` | Float64 | Share of the home team's offensive production that returned from last season, 0 to 1. |
| `home_def_rtprod` | Float64 | Share of the home team's defensive production that returned from last season, 0 to 1. |
| `home_ovr_rtprod` | Float64 | Share of the home team's production that returned from last season, both sides of the ball, 0 to 1. |
| `home_head_coach` | String | Head coach of the home team at the start of the season. |
| `home_hc_tenure` | Int64 | Seasons that coach had led the home team before this one; 0 in the first. |
| `home_oc_cont` | Int64 | 1 when the home team's offensive coordinator was the same as last season, else 0. |
| `home_dc_cont` | Int64 | 1 when the home team's defensive coordinator was the same as last season, else 0. |
| `home_athlete_id` | Int64 | ESPN athlete id of the home team's main quarterback over the season (Int64). Known only after the season, so leave it out of a pregame model. |
| `home_qb_name` | String | Name of the home team's main quarterback over the season. Known only after the season, so leave it out of a pregame model. |
| `home_returning_qb` | Int64 | 1 when the home team's main quarterback also started for it last season (the opener, or the most games), else 0; null for all of 2026. Known only after the season, so leave it out of a pregame model. |
| `home_qb_starter_years` | Int64 | Earlier seasons in which the home team's main quarterback was a starter. Known only after the season, so leave it out of a pregame model. |
| `home_qb_games` | Int64 | College games in which the home team's main quarterback had thrown a pass before the season began. Known only after the season, so leave it out of a pregame model. |
| `away_join_name` | String | Name of the away team as the joins between sources use it. |
| `away_team_talent_weighted` | Float64 | Recruiting talent of the away team's roster: a sum of player ratings that counts the best players most. A roster still being filled sums low. |
| `away_talent` | Float64 | CollegeFootballData talent composite of the away team for the season; 0 for the service academies, which it does not rate. |
| `away_off_rtprod` | Float64 | Share of the away team's offensive production that returned from last season, 0 to 1. |
| `away_def_rtprod` | Float64 | Share of the away team's defensive production that returned from last season, 0 to 1. |
| `away_ovr_rtprod` | Float64 | Share of the away team's production that returned from last season, both sides of the ball, 0 to 1. |
| `away_head_coach` | String | Head coach of the away team at the start of the season. |
| `away_hc_tenure` | Int64 | Seasons that coach had led the away team before this one; 0 in the first. |
| `away_oc_cont` | Int64 | 1 when the away team's offensive coordinator was the same as last season, else 0. |
| `away_dc_cont` | Int64 | 1 when the away team's defensive coordinator was the same as last season, else 0. |
| `away_athlete_id` | Int64 | ESPN athlete id of the away team's main quarterback over the season (Int64). Known only after the season, so leave it out of a pregame model. |
| `away_qb_name` | String | Name of the away team's main quarterback over the season. Known only after the season, so leave it out of a pregame model. |
| `away_returning_qb` | Int64 | 1 when the away team's main quarterback also started for it last season (the opener, or the most games), else 0; null for all of 2026. Known only after the season, so leave it out of a pregame model. |
| `away_qb_starter_years` | Int64 | Earlier seasons in which the away team's main quarterback was a starter. Known only after the season, so leave it out of a pregame model. |
| `away_qb_games` | Int64 | College games in which the away team's main quarterback had thrown a pass before the season began. Known only after the season, so leave it out of a pregame model. |
| `home_off_plays_per_game` | Float64 | Median plays the offense ran per game for the home team over its earlier games of the season (last season's figure in its opener). |
| `home_off_3d_per_game` | Float64 | Median third-down plays per game for the home team over its earlier games of the season (last season's figure in its opener). |
| `home_off_epa` | Float64 | Mean EPA per rush or pass for the home team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model (one model for every season). |
| `home_off_pass_epa` | Float64 | Mean EPA per pass for the home team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model. |
| `home_off_rush_epa` | Float64 | Mean EPA per rush for the home team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model. |
| `home_off_rroe` | Float64 | Rush rate over expected for the home team over its earlier games of the season (last season's figure in its opener): the mean of rush (1 or 0) minus the modeled chance of a rush in that situation. |
| `home_off_1st_down_rush_rate` | Float64 | Share of first-down plays that were rushes for the home team over its earlier games of the season (last season's figure in its opener). |
| `home_off_scoring_opp_rate_oe` | Float64 | Scoring-opportunity rate over expected for the home team over its earlier games of the season (last season's figure in its opener): the mean over drives started more than 40 yards out of reaching a first down inside the 40 (or scoring a touchdown) minus the modeled chance of it. |
| `home_off_pts_per_scoring_opp` | Float64 | Mean points on the drives that became a scoring opportunity for the home team over its earlier games of the season (last season's figure in its opener). |
| `home_off_starting_fp` | Float64 | Mean yards to the end zone at the start of drives that followed a punt for the home team over its earlier games of the season (last season's figure in its opener); lower is better field position for the offense. |
| `home_off_wepa` | Float64 | Mean weighted EPA per play for the home team over its earlier games of the season (last season's figure in its opener): play-by-play EPA scaled by 120 fitted situational weights. Its 2026 values come from a newer expected-points model and run higher than earlier seasons. |
| `home_off_success_rate` | Float64 | Share of plays that were successful for the home team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `home_off_early_success_rate` | Float64 | Success rate on first and second down for the home team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `home_off_late_success_rate` | Float64 | Success rate on third down for the home team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `home_off_pass_success_rate` | Float64 | Success rate on passes for the home team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `home_off_rush_success_rate` | Float64 | Success rate on rushes for the home team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `home_off_3rd_down_pct` | Float64 | Share of first-, second- and third-down plays that were third downs for the home team over its earlier games of the season (last season's figure in its opener); how often third down came up, not a conversion rate. |
| `home_def_plays_per_game` | Float64 | Median plays the opponents ran per game by opponents of the home team over its earlier games of the season (last season's figure in its opener). |
| `home_def_3d_per_game` | Float64 | Median third-down plays per game by opponents of the home team over its earlier games of the season (last season's figure in its opener). |
| `home_def_epa` | Float64 | Mean EPA per rush or pass by opponents of the home team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model (one model for every season). |
| `home_def_pass_epa` | Float64 | Mean EPA per pass by opponents of the home team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model. |
| `home_def_rush_epa` | Float64 | Mean EPA per rush by opponents of the home team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model. |
| `home_def_rroe` | Float64 | Rush rate over expected by opponents of the home team over its earlier games of the season (last season's figure in its opener): the mean of rush (1 or 0) minus the modeled chance of a rush in that situation. |
| `home_def_1st_down_rush_rate` | Float64 | Share of first-down plays that were rushes by opponents of the home team over its earlier games of the season (last season's figure in its opener). |
| `home_def_scoring_opp_rate_oe` | Float64 | Scoring-opportunity rate over expected by opponents of the home team over its earlier games of the season (last season's figure in its opener): the mean over drives started more than 40 yards out of reaching a first down inside the 40 (or scoring a touchdown) minus the modeled chance of it. |
| `home_def_pts_per_scoring_opp` | Float64 | Mean points on the drives that became a scoring opportunity by opponents of the home team over its earlier games of the season (last season's figure in its opener). |
| `home_def_starting_fp` | Float64 | Mean yards to the end zone at the start of drives that followed a punt by opponents of the home team over its earlier games of the season (last season's figure in its opener); lower is better field position for the offense. |
| `home_def_wepa` | Float64 | Mean weighted EPA per play by opponents of the home team over its earlier games of the season (last season's figure in its opener): play-by-play EPA scaled by 120 fitted situational weights. Its 2026 values come from a newer expected-points model and run higher than earlier seasons. |
| `home_def_success_rate` | Float64 | Share of plays that were successful by opponents of the home team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `home_def_early_success_rate` | Float64 | Success rate on first and second down by opponents of the home team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `home_def_late_success_rate` | Float64 | Success rate on third down by opponents of the home team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `home_def_pass_success_rate` | Float64 | Success rate on passes by opponents of the home team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `home_def_rush_success_rate` | Float64 | Success rate on rushes by opponents of the home team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `home_def_3rd_down_pct` | Float64 | Share of first-, second- and third-down plays that were third downs by opponents of the home team over its earlier games of the season (last season's figure in its opener); how often third down came up, not a conversion rate. |
| `away_off_plays_per_game` | Float64 | Median plays the offense ran per game for the away team over its earlier games of the season (last season's figure in its opener). |
| `away_off_3d_per_game` | Float64 | Median third-down plays per game for the away team over its earlier games of the season (last season's figure in its opener). |
| `away_off_epa` | Float64 | Mean EPA per rush or pass for the away team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model (one model for every season). |
| `away_off_pass_epa` | Float64 | Mean EPA per pass for the away team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model. |
| `away_off_rush_epa` | Float64 | Mean EPA per rush for the away team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model. |
| `away_off_rroe` | Float64 | Rush rate over expected for the away team over its earlier games of the season (last season's figure in its opener): the mean of rush (1 or 0) minus the modeled chance of a rush in that situation. |
| `away_off_1st_down_rush_rate` | Float64 | Share of first-down plays that were rushes for the away team over its earlier games of the season (last season's figure in its opener). |
| `away_off_scoring_opp_rate_oe` | Float64 | Scoring-opportunity rate over expected for the away team over its earlier games of the season (last season's figure in its opener): the mean over drives started more than 40 yards out of reaching a first down inside the 40 (or scoring a touchdown) minus the modeled chance of it. |
| `away_off_pts_per_scoring_opp` | Float64 | Mean points on the drives that became a scoring opportunity for the away team over its earlier games of the season (last season's figure in its opener). |
| `away_off_starting_fp` | Float64 | Mean yards to the end zone at the start of drives that followed a punt for the away team over its earlier games of the season (last season's figure in its opener); lower is better field position for the offense. |
| `away_off_wepa` | Float64 | Mean weighted EPA per play for the away team over its earlier games of the season (last season's figure in its opener): play-by-play EPA scaled by 120 fitted situational weights. Its 2026 values come from a newer expected-points model and run higher than earlier seasons. |
| `away_off_success_rate` | Float64 | Share of plays that were successful for the away team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `away_off_early_success_rate` | Float64 | Success rate on first and second down for the away team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `away_off_late_success_rate` | Float64 | Success rate on third down for the away team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `away_off_pass_success_rate` | Float64 | Success rate on passes for the away team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `away_off_rush_success_rate` | Float64 | Success rate on rushes for the away team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `away_off_3rd_down_pct` | Float64 | Share of first-, second- and third-down plays that were third downs for the away team over its earlier games of the season (last season's figure in its opener); how often third down came up, not a conversion rate. |
| `away_def_plays_per_game` | Float64 | Median plays the opponents ran per game by opponents of the away team over its earlier games of the season (last season's figure in its opener). |
| `away_def_3d_per_game` | Float64 | Median third-down plays per game by opponents of the away team over its earlier games of the season (last season's figure in its opener). |
| `away_def_epa` | Float64 | Mean EPA per rush or pass by opponents of the away team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model (one model for every season). |
| `away_def_pass_epa` | Float64 | Mean EPA per pass by opponents of the away team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model. |
| `away_def_rush_epa` | Float64 | Mean EPA per rush by opponents of the away team over its earlier games of the season (last season's figure in its opener), from load_cfb_adv_team_gamelog's EPA model. |
| `away_def_rroe` | Float64 | Rush rate over expected by opponents of the away team over its earlier games of the season (last season's figure in its opener): the mean of rush (1 or 0) minus the modeled chance of a rush in that situation. |
| `away_def_1st_down_rush_rate` | Float64 | Share of first-down plays that were rushes by opponents of the away team over its earlier games of the season (last season's figure in its opener). |
| `away_def_scoring_opp_rate_oe` | Float64 | Scoring-opportunity rate over expected by opponents of the away team over its earlier games of the season (last season's figure in its opener): the mean over drives started more than 40 yards out of reaching a first down inside the 40 (or scoring a touchdown) minus the modeled chance of it. |
| `away_def_pts_per_scoring_opp` | Float64 | Mean points on the drives that became a scoring opportunity by opponents of the away team over its earlier games of the season (last season's figure in its opener). |
| `away_def_starting_fp` | Float64 | Mean yards to the end zone at the start of drives that followed a punt by opponents of the away team over its earlier games of the season (last season's figure in its opener); lower is better field position for the offense. |
| `away_def_wepa` | Float64 | Mean weighted EPA per play by opponents of the away team over its earlier games of the season (last season's figure in its opener): play-by-play EPA scaled by 120 fitted situational weights. Its 2026 values come from a newer expected-points model and run higher than earlier seasons. |
| `away_def_success_rate` | Float64 | Share of plays that were successful by opponents of the away team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `away_def_early_success_rate` | Float64 | Success rate on first and second down by opponents of the away team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `away_def_late_success_rate` | Float64 | Success rate on third down by opponents of the away team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `away_def_pass_success_rate` | Float64 | Success rate on passes by opponents of the away team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `away_def_rush_success_rate` | Float64 | Success rate on rushes by opponents of the away team over its earlier games of the season (last season's figure in its opener), 0 to 1. |
| `away_def_3rd_down_pct` | Float64 | Share of first-, second- and third-down plays that were third downs by opponents of the away team over its earlier games of the season (last season's figure in its opener); how often third down came up, not a conversion rate. |
| `prev_home_off_plays_per_game` | Float64 | Median plays the offense ran per game for the home team over all of last season. |
| `prev_home_off_3d_per_game` | Float64 | Median third-down plays per game for the home team over all of last season. |
| `prev_home_off_epa` | Float64 | Mean EPA per rush or pass for the home team over all of last season, from load_cfb_adv_team_gamelog's EPA model (one model for every season). |
| `prev_home_off_pass_epa` | Float64 | Mean EPA per pass for the home team over all of last season, from load_cfb_adv_team_gamelog's EPA model. |
| `prev_home_off_rush_epa` | Float64 | Mean EPA per rush for the home team over all of last season, from load_cfb_adv_team_gamelog's EPA model. |
| `prev_home_off_rroe` | Float64 | Rush rate over expected for the home team over all of last season: the mean of rush (1 or 0) minus the modeled chance of a rush in that situation. |
| `prev_home_off_1st_down_rush_rate` | Float64 | Share of first-down plays that were rushes for the home team over all of last season. |
| `prev_home_off_scoring_opp_rate_oe` | Float64 | Scoring-opportunity rate over expected for the home team over all of last season: the mean over drives started more than 40 yards out of reaching a first down inside the 40 (or scoring a touchdown) minus the modeled chance of it. |
| `prev_home_off_pts_per_scoring_opp` | Float64 | Mean points on the drives that became a scoring opportunity for the home team over all of last season. |
| `prev_home_off_starting_fp` | Float64 | Mean yards to the end zone at the start of drives that followed a punt for the home team over all of last season; lower is better field position for the offense. |
| `prev_home_off_wepa` | Float64 | Mean weighted EPA per play for the home team over all of last season: play-by-play EPA scaled by 120 fitted situational weights. Its 2026 values come from a newer expected-points model and run higher than earlier seasons. |
| `prev_home_off_success_rate` | Float64 | Share of plays that were successful for the home team over all of last season, 0 to 1. |
| `prev_home_off_early_success_rate` | Float64 | Success rate on first and second down for the home team over all of last season, 0 to 1. |
| `prev_home_off_late_success_rate` | Float64 | Success rate on third down for the home team over all of last season, 0 to 1. |
| `prev_home_off_pass_success_rate` | Float64 | Success rate on passes for the home team over all of last season, 0 to 1. |
| `prev_home_off_rush_success_rate` | Float64 | Success rate on rushes for the home team over all of last season, 0 to 1. |
| `prev_home_off_3rd_down_pct` | Float64 | Share of first-, second- and third-down plays that were third downs for the home team over all of last season; how often third down came up, not a conversion rate. |
| `prev_home_def_plays_per_game` | Float64 | Median plays the opponents ran per game by opponents of the home team over all of last season. |
| `prev_home_def_3d_per_game` | Float64 | Median third-down plays per game by opponents of the home team over all of last season. |
| `prev_home_def_epa` | Float64 | Mean EPA per rush or pass by opponents of the home team over all of last season, from load_cfb_adv_team_gamelog's EPA model (one model for every season). |
| `prev_home_def_pass_epa` | Float64 | Mean EPA per pass by opponents of the home team over all of last season, from load_cfb_adv_team_gamelog's EPA model. |
| `prev_home_def_rush_epa` | Float64 | Mean EPA per rush by opponents of the home team over all of last season, from load_cfb_adv_team_gamelog's EPA model. |
| `prev_home_def_rroe` | Float64 | Rush rate over expected by opponents of the home team over all of last season: the mean of rush (1 or 0) minus the modeled chance of a rush in that situation. |
| `prev_home_def_1st_down_rush_rate` | Float64 | Share of first-down plays that were rushes by opponents of the home team over all of last season. |
| `prev_home_def_scoring_opp_rate_oe` | Float64 | Scoring-opportunity rate over expected by opponents of the home team over all of last season: the mean over drives started more than 40 yards out of reaching a first down inside the 40 (or scoring a touchdown) minus the modeled chance of it. |
| `prev_home_def_pts_per_scoring_opp` | Float64 | Mean points on the drives that became a scoring opportunity by opponents of the home team over all of last season. |
| `prev_home_def_starting_fp` | Float64 | Mean yards to the end zone at the start of drives that followed a punt by opponents of the home team over all of last season; lower is better field position for the offense. |
| `prev_home_def_wepa` | Float64 | Mean weighted EPA per play by opponents of the home team over all of last season: play-by-play EPA scaled by 120 fitted situational weights. Its 2026 values come from a newer expected-points model and run higher than earlier seasons. |
| `prev_home_def_success_rate` | Float64 | Share of plays that were successful by opponents of the home team over all of last season, 0 to 1. |
| `prev_home_def_early_success_rate` | Float64 | Success rate on first and second down by opponents of the home team over all of last season, 0 to 1. |
| `prev_home_def_late_success_rate` | Float64 | Success rate on third down by opponents of the home team over all of last season, 0 to 1. |
| `prev_home_def_pass_success_rate` | Float64 | Success rate on passes by opponents of the home team over all of last season, 0 to 1. |
| `prev_home_def_rush_success_rate` | Float64 | Success rate on rushes by opponents of the home team over all of last season, 0 to 1. |
| `prev_home_def_3rd_down_pct` | Float64 | Share of first-, second- and third-down plays that were third downs by opponents of the home team over all of last season; how often third down came up, not a conversion rate. |
| `prev_away_off_plays_per_game` | Float64 | Median plays the offense ran per game for the away team over all of last season. |
| `prev_away_off_3d_per_game` | Float64 | Median third-down plays per game for the away team over all of last season. |
| `prev_away_off_epa` | Float64 | Mean EPA per rush or pass for the away team over all of last season, from load_cfb_adv_team_gamelog's EPA model (one model for every season). |
| `prev_away_off_pass_epa` | Float64 | Mean EPA per pass for the away team over all of last season, from load_cfb_adv_team_gamelog's EPA model. |
| `prev_away_off_rush_epa` | Float64 | Mean EPA per rush for the away team over all of last season, from load_cfb_adv_team_gamelog's EPA model. |
| `prev_away_off_rroe` | Float64 | Rush rate over expected for the away team over all of last season: the mean of rush (1 or 0) minus the modeled chance of a rush in that situation. |
| `prev_away_off_1st_down_rush_rate` | Float64 | Share of first-down plays that were rushes for the away team over all of last season. |
| `prev_away_off_scoring_opp_rate_oe` | Float64 | Scoring-opportunity rate over expected for the away team over all of last season: the mean over drives started more than 40 yards out of reaching a first down inside the 40 (or scoring a touchdown) minus the modeled chance of it. |
| `prev_away_off_pts_per_scoring_opp` | Float64 | Mean points on the drives that became a scoring opportunity for the away team over all of last season. |
| `prev_away_off_starting_fp` | Float64 | Mean yards to the end zone at the start of drives that followed a punt for the away team over all of last season; lower is better field position for the offense. |
| `prev_away_off_wepa` | Float64 | Mean weighted EPA per play for the away team over all of last season: play-by-play EPA scaled by 120 fitted situational weights. Its 2026 values come from a newer expected-points model and run higher than earlier seasons. |
| `prev_away_off_success_rate` | Float64 | Share of plays that were successful for the away team over all of last season, 0 to 1. |
| `prev_away_off_early_success_rate` | Float64 | Success rate on first and second down for the away team over all of last season, 0 to 1. |
| `prev_away_off_late_success_rate` | Float64 | Success rate on third down for the away team over all of last season, 0 to 1. |
| `prev_away_off_pass_success_rate` | Float64 | Success rate on passes for the away team over all of last season, 0 to 1. |
| `prev_away_off_rush_success_rate` | Float64 | Success rate on rushes for the away team over all of last season, 0 to 1. |
| `prev_away_off_3rd_down_pct` | Float64 | Share of first-, second- and third-down plays that were third downs for the away team over all of last season; how often third down came up, not a conversion rate. |
| `prev_away_def_plays_per_game` | Float64 | Median plays the opponents ran per game by opponents of the away team over all of last season. |
| `prev_away_def_3d_per_game` | Float64 | Median third-down plays per game by opponents of the away team over all of last season. |
| `prev_away_def_epa` | Float64 | Mean EPA per rush or pass by opponents of the away team over all of last season, from load_cfb_adv_team_gamelog's EPA model (one model for every season). |
| `prev_away_def_pass_epa` | Float64 | Mean EPA per pass by opponents of the away team over all of last season, from load_cfb_adv_team_gamelog's EPA model. |
| `prev_away_def_rush_epa` | Float64 | Mean EPA per rush by opponents of the away team over all of last season, from load_cfb_adv_team_gamelog's EPA model. |
| `prev_away_def_rroe` | Float64 | Rush rate over expected by opponents of the away team over all of last season: the mean of rush (1 or 0) minus the modeled chance of a rush in that situation. |
| `prev_away_def_1st_down_rush_rate` | Float64 | Share of first-down plays that were rushes by opponents of the away team over all of last season. |
| `prev_away_def_scoring_opp_rate_oe` | Float64 | Scoring-opportunity rate over expected by opponents of the away team over all of last season: the mean over drives started more than 40 yards out of reaching a first down inside the 40 (or scoring a touchdown) minus the modeled chance of it. |
| `prev_away_def_pts_per_scoring_opp` | Float64 | Mean points on the drives that became a scoring opportunity by opponents of the away team over all of last season. |
| `prev_away_def_starting_fp` | Float64 | Mean yards to the end zone at the start of drives that followed a punt by opponents of the away team over all of last season; lower is better field position for the offense. |
| `prev_away_def_wepa` | Float64 | Mean weighted EPA per play by opponents of the away team over all of last season: play-by-play EPA scaled by 120 fitted situational weights. Its 2026 values come from a newer expected-points model and run higher than earlier seasons. |
| `prev_away_def_success_rate` | Float64 | Share of plays that were successful by opponents of the away team over all of last season, 0 to 1. |
| `prev_away_def_early_success_rate` | Float64 | Success rate on first and second down by opponents of the away team over all of last season, 0 to 1. |
| `prev_away_def_late_success_rate` | Float64 | Success rate on third down by opponents of the away team over all of last season, 0 to 1. |
| `prev_away_def_pass_success_rate` | Float64 | Success rate on passes by opponents of the away team over all of last season, 0 to 1. |
| `prev_away_def_rush_success_rate` | Float64 | Success rate on rushes by opponents of the away team over all of last season, 0 to 1. |
| `prev_away_def_3rd_down_pct` | Float64 | Share of first-, second- and third-down plays that were third downs by opponents of the away team over all of last season; how often third down came up, not a conversion rate. |
| `home_off_sec_per_play_mean` | Float64 | Mean game-clock seconds between consecutive rush or pass plays of a drive for the home team over its earlier games of the season (last season's figure in its opener). |
| `home_off_sec_per_play_median` | Float64 | Median game-clock seconds between consecutive rush or pass plays of a drive for the home team over its earlier games of the season (last season's figure in its opener). |
| `home_def_sec_per_play_mean` | Float64 | Mean game-clock seconds between consecutive rush or pass plays of a drive by opponents of the home team over its earlier games of the season (last season's figure in its opener). |
| `home_def_sec_per_play_median` | Float64 | Median game-clock seconds between consecutive rush or pass plays of a drive by opponents of the home team over its earlier games of the season (last season's figure in its opener). |
| `away_off_sec_per_play_mean` | Float64 | Mean game-clock seconds between consecutive rush or pass plays of a drive for the away team over its earlier games of the season (last season's figure in its opener). |
| `away_off_sec_per_play_median` | Float64 | Median game-clock seconds between consecutive rush or pass plays of a drive for the away team over its earlier games of the season (last season's figure in its opener). |
| `away_def_sec_per_play_mean` | Float64 | Mean game-clock seconds between consecutive rush or pass plays of a drive by opponents of the away team over its earlier games of the season (last season's figure in its opener). |
| `away_def_sec_per_play_median` | Float64 | Median game-clock seconds between consecutive rush or pass plays of a drive by opponents of the away team over its earlier games of the season (last season's figure in its opener). |
| `spread_open` | Float64 | Opening point spread, home team's side (negative = home team favored): mean over the sportsbooks CollegeFootballData lists. |
| `spread` | Float64 | Latest point spread, home team's side (negative = home team favored): mean over the sportsbooks CollegeFootballData lists. |
| `over_under` | Float64 | Latest total points line: mean over the sportsbooks CollegeFootballData lists. |
| `over_under_open` | Float64 | Opening total points line: mean over the sportsbooks CollegeFootballData lists. |
| `temperature` | Float64 | Temperature at the game, in degrees Fahrenheit. |
| `dew_point` | Float64 | Dew point at the game, in degrees Fahrenheit. |
| `humidity` | Float64 | Relative humidity, 0 to 100. |
| `precipitation` | Float64 | Precipitation, in inches. |
| `snowfall` | Int64 | Snowfall, in inches. |
| `wind_direction` | Int64 | Direction the wind came from, in degrees. |
| `wind_speed` | Float64 | Wind speed, in miles per hour. |
| `pressure` | Float64 | Air pressure, in millibars. The source writes 0 where it has none, so read 0 as missing. |
| `weather_condition_code` | Int64 | Weather condition code of the source (Int64). |
| `weather_condition` | String | Weather condition in words ("Clear", "Fog"). |
| `prev_season` | Int64 | The season before: season minus 1 (Int64). |
| `home_mascot` | String | Mascot of the home team. |
| `home_abbreviation` | String | Abbreviation of the home team. |
| `home_alt_name1` | String | First alternate name of the home team. |
| `home_alt_name2` | String | Second alternate name of the home team. |
| `home_alt_name3` | String | Third alternate name of the home team. |
| `home_classification` | String | Classification of the home team ("fbs"). |
| `home_color` | String | Primary color of the home team, as a hex code. |
| `home_alt_color` | String | Secondary color of the home team, as a hex code. |
| `home_logo` | String | Address of the home team's logo. |
| `home_logo_2` | String | Address of the home team's logo for dark backgrounds. |
| `home_twitter` | String | Twitter handle of the home team. |
| `home_venue_id` | Int64 | ESPN id of the home team's home venue (even when the game is elsewhere) (Int64). |
| `home_venue_name` | String | Name of the home team's home venue (even when the game is elsewhere). |
| `home_city` | String | City of the home team's home venue (even when the game is elsewhere). |
| `home_state` | String | State of the home team's home venue (even when the game is elsewhere). |
| `home_zip` | String | ZIP code of the home team's home venue (even when the game is elsewhere). |
| `home_country_code` | String | Country code of the home team's home venue (even when the game is elsewhere). |
| `home_timezone` | String | Time zone of the home team's home venue (even when the game is elsewhere). |
| `home_latitude` | Float64 | Latitude of the home team's home venue (even when the game is elsewhere). |
| `home_longitude` | Float64 | Longitude of the home team's home venue (even when the game is elsewhere). |
| `home_elevation` | Float64 | Elevation of the home team's home venue (even when the game is elsewhere), in meters. |
| `home_capacity` | Int64 | Capacity of the home team's home venue (even when the game is elsewhere). |
| `home_year_constructed` | Int64 | Year the home team's home venue (even when the game is elsewhere) was built. |
| `home_grass` | Boolean | Whether the home team's home venue (even when the game is elsewhere) has natural grass. |
| `home_dome` | Boolean | Whether the home team's home venue (even when the game is elsewhere) has a dome. |
| `away_mascot` | String | Mascot of the away team. |
| `away_abbreviation` | String | Abbreviation of the away team. |
| `away_alt_name1` | String | First alternate name of the away team. |
| `away_alt_name2` | String | Second alternate name of the away team. |
| `away_alt_name3` | String | Third alternate name of the away team. |
| `away_classification` | String | Classification of the away team ("fbs"). |
| `away_color` | String | Primary color of the away team, as a hex code. |
| `away_alt_color` | String | Secondary color of the away team, as a hex code. |
| `away_logo` | String | Address of the away team's logo. |
| `away_logo_2` | String | Address of the away team's logo for dark backgrounds. |
| `away_twitter` | String | Twitter handle of the away team. |
| `away_venue_id` | Int64 | ESPN id of the away team's home venue (even when the game is elsewhere) (Int64). |
| `away_venue_name` | String | Name of the away team's home venue (even when the game is elsewhere). |
| `away_city` | String | City of the away team's home venue (even when the game is elsewhere). |
| `away_state` | String | State of the away team's home venue (even when the game is elsewhere). |
| `away_zip` | String | ZIP code of the away team's home venue (even when the game is elsewhere). |
| `away_country_code` | String | Country code of the away team's home venue (even when the game is elsewhere). |
| `away_timezone` | String | Time zone of the away team's home venue (even when the game is elsewhere). |
| `away_latitude` | Float64 | Latitude of the away team's home venue (even when the game is elsewhere). |
| `away_longitude` | Float64 | Longitude of the away team's home venue (even when the game is elsewhere). |
| `away_elevation` | Float64 | Elevation of the away team's home venue (even when the game is elsewhere), in meters. |
| `away_capacity` | Int64 | Capacity of the away team's home venue (even when the game is elsewhere). |
| `away_year_constructed` | Int64 | Year the away team's home venue (even when the game is elsewhere) was built. |
| `away_grass` | Boolean | Whether the away team's home venue (even when the game is elsewhere) has natural grass. |
| `away_dome` | Boolean | Whether the away team's home venue (even when the game is elsewhere) has a dome. |
| `home_opp_elo_roll_avg` | Float64 | Mean of the pregame Elo ratings of the FBS opponents the home team had faced before the game; last season's final figure in week 1. |
| `home_opp_elo_roll_median` | Float64 | Median of the pregame Elo ratings of the FBS opponents the home team had faced before the game; last season's final figure in week 1. |
| `home_opp_elo_roll_sum` | Float64 | Sum of the pregame Elo ratings of the FBS opponents the home team had faced before the game; last season's final figure in week 1. |
| `away_opp_elo_roll_avg` | Float64 | Mean of the pregame Elo ratings of the FBS opponents the away team had faced before the game; last season's final figure in week 1. |
| `away_opp_elo_roll_median` | Float64 | Median of the pregame Elo ratings of the FBS opponents the away team had faced before the game; last season's final figure in week 1. |
| `away_opp_elo_roll_sum` | Float64 | Sum of the pregame Elo ratings of the FBS opponents the away team had faced before the game; last season's final figure in week 1. |
| `game_type` | String | "regular", or "playoff" for a College Football Playoff game. |

```python
load_cfb_matchup_line(seasons=2025)
```
