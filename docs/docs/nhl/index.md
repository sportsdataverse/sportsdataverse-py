---
title: NHL
sidebar_label: NHL
description: "sdv-py NHL: endpoint references, dataset loaders and parsers for NHL in the SportsDataverse Python package."
---
# NHL (`sportsdataverse.nhl`)

## Data sources

| Source | APIs / hosts | Functions | Auth |
|---|---|---:|---|
| [ESPN](#espn) | `cdn.espn.com`, `site.api.espn.com`, `site.web.api.espn.com` +1 more | 121 | none |
| [sportsdataverse-data releases](#sportsdataverse-data-releases) | `github.com` | 64 | none |
| [NHL Web API](#nhl-web-api) | `api-web.nhle.com` | 39 | none |
| [NHL EDGE](#nhl-edge) | `api-web.nhle.com` | 38 | none |
| [NHL Stats REST](#nhl-stats-rest) | `api.nhle.com` | 21 | none |
| [NHL Records](#nhl-records) | `records.nhl.com` | 50 | none |
| [Fox Sports API](#fox-sports-api) | `api.foxsports.com` | 25 | none |
| [Additional functions](reference/additional) | hand-written wrappers & helpers | 119 | — |

## ESPN {#espn}

| Reference | Functions |
|---|---:|
| [ESPN site API (v2)](reference/site) | 23 |
| [ESPN web API (v3)](reference/web) | 6 |
| [ESPN core API (v2)](reference/core) | 84 |
| [ESPN FPI API (fitt v3)](reference/fitt) | 1 |
| [ESPN CDN API (cdn.espn.com)](reference/cdn) | 1 |
| [Hand-written wrappers](reference/additional/espn) | 6 |

## sportsdataverse-data releases {#sportsdataverse-data-releases}

| Reference | Functions |
|---|---:|
| [sportsdataverse-data releases](reference/loaders) | 58 |
| [Hand-written wrappers](reference/additional/sportsdataverse-data-releases) | 6 |

## NHL Web API {#nhl-web-api}

| Reference | Functions |
|---|---:|
| [NHL Web API](reference/nhl_api_web) | 38 |
| [Hand-written wrappers](reference/additional/nhl-web-api) | 1 |

## NHL EDGE {#nhl-edge}

| Reference | Functions |
|---|---:|
| [NHL EDGE API](reference/nhl_edge) | 35 |
| [Hand-written wrappers](reference/additional/nhl-edge) | 3 |

## NHL Stats REST {#nhl-stats-rest}

| Reference | Functions |
|---|---:|
| [NHL Stats REST API](reference/nhl_stats_rest) | 21 |

## NHL Records {#nhl-records}

| Reference | Functions |
|---|---:|
| [NHL Records API](reference/nhl_records) | 44 |
| [Hand-written wrappers](reference/additional/nhl-records) | 6 |

## Fox Sports API {#fox-sports-api}

| Reference | Functions |
|---|---:|
| [Hand-written wrappers](reference/additional/fox-sports-api) | 25 |
## Tools and helpers

### Play-by-play processing {#play-by-play-processing}

- [`nhl_game_pbp`](reference/additional/play-by-play-processing#nhl_game_pbp)
- [`nhl_microstat_pbp`](reference/additional/play-by-play-processing#nhl_microstat_pbp)
- [`nhl_pbp_disk`](reference/additional/play-by-play-processing#nhl_pbp_disk)
- [`nhl_web_pbp_to_full`](reference/additional/play-by-play-processing#nhl_web_pbp_to_full)
- [`nhl_web_pbp_to_microstat`](reference/additional/play-by-play-processing#nhl_web_pbp_to_microstat)

### Models and calculators {#models-and-calculators}

- [`ImpactConfig`](reference/additional/models-and-calculators#ImpactConfig)
- [`LeagueConstants`](reference/additional/models-and-calculators#LeagueConstants)
- [`add_shot_geometry`](reference/additional/models-and-calculators#add_shot_geometry)
- [`adjust_rate_opponent`](reference/additional/models-and-calculators#adjust_rate_opponent)
- [`as_of_ratings_split`](reference/additional/models-and-calculators#as_of_ratings_split)
- [`booster_cache_dir`](reference/additional/models-and-calculators#booster_cache_dir)
- [`brier_score`](reference/additional/models-and-calculators#brier_score)
- [`build_design`](reference/additional/models-and-calculators#build_design)
- [`build_stints`](reference/additional/models-and-calculators#build_stints)
- [`calibration_table`](reference/additional/models-and-calculators#calibration_table)
- [`ensure_xg_models`](reference/additional/models-and-calculators#ensure_xg_models)
- [`get_constants`](reference/additional/models-and-calculators#get_constants)
- [`load_shot_quality_models`](reference/additional/models-and-calculators#load_shot_quality_models)
- [`load_xg_models`](reference/additional/models-and-calculators#load_xg_models)
- [`log_loss_score`](reference/additional/models-and-calculators#log_loss_score)
- [`mae`](reference/additional/models-and-calculators#mae)
- [`nhl_arena_adjusted_shots`](reference/additional/models-and-calculators#nhl_arena_adjusted_shots)
- [`nhl_deserve_to_win`](reference/additional/models-and-calculators#nhl_deserve_to_win)
- [`nhl_expected_assists`](reference/additional/models-and-calculators#nhl_expected_assists)
- [`nhl_goalie_games`](reference/additional/models-and-calculators#nhl_goalie_games)
- [`nhl_goalie_gsax`](reference/additional/models-and-calculators#nhl_goalie_gsax)
- [`nhl_line_games`](reference/additional/models-and-calculators#nhl_line_games)
- [`nhl_shooting_talent`](reference/additional/models-and-calculators#nhl_shooting_talent)
- [`nhl_shot_features`](reference/additional/models-and-calculators-2#nhl_shot_features)
- [`nhl_shot_quality`](reference/additional/models-and-calculators-2#nhl_shot_quality)
- [`nhl_shot_shift_context`](reference/additional/models-and-calculators-2#nhl_shot_shift_context)
- [`nhl_shot_value`](reference/additional/models-and-calculators-2#nhl_shot_value)
- [`nhl_shot_value_summary`](reference/additional/models-and-calculators-2#nhl_shot_value_summary)
- [`nhl_skater_games`](reference/additional/models-and-calculators-2#nhl_skater_games)
- [`nhl_skater_rapm`](reference/additional/models-and-calculators-2#nhl_skater_rapm)
- [`nhl_skater_totals`](reference/additional/models-and-calculators-3#nhl_skater_totals)
- [`nhl_skater_war`](reference/additional/models-and-calculators-3#nhl_skater_war)
- [`nhl_team_games`](reference/additional/models-and-calculators-3#nhl_team_games)
- [`nhl_team_ratings`](reference/additional/models-and-calculators-3#nhl_team_ratings)
- [`nhl_team_ratings_history`](reference/additional/models-and-calculators-3#nhl_team_ratings_history)
- [`nhl_unit_ratings`](reference/additional/models-and-calculators-3#nhl_unit_ratings)
- [`nhl_xg`](reference/additional/models-and-calculators-3#nhl_xg)
- [`prepare_xg_features`](reference/additional/models-and-calculators-4#prepare_xg_features)
- [`spearman_corr`](reference/additional/models-and-calculators-4#spearman_corr)
- [`team_fullname_to_abbr`](reference/additional/models-and-calculators-4#team_fullname_to_abbr)
- [`team_game_xg_rates`](reference/additional/models-and-calculators-4#team_game_xg_rates)
- [`weighted_ridge`](reference/additional/models-and-calculators-4#weighted_ridge)

### Analytics {#analytics}

- [`expected_goals`](reference/additional/analytics#expected_goals)
- [`in_game_features`](reference/additional/analytics#in_game_features)
- [`nhl_edge_skating_value`](reference/additional/analytics#nhl_edge_skating_value)
- [`nhl_faceoff_value`](reference/additional/analytics#nhl_faceoff_value)
- [`nhl_game_story`](reference/additional/analytics#nhl_game_story)
- [`nhl_game_total`](reference/additional/analytics#nhl_game_total)
- [`nhl_goalie_saves`](reference/additional/analytics#nhl_goalie_saves)
- [`nhl_in_game_win_prob`](reference/additional/analytics#nhl_in_game_win_prob)
- [`nhl_penalty_value`](reference/additional/analytics#nhl_penalty_value)
- [`nhl_player_projection`](reference/additional/analytics#nhl_player_projection)
- [`nhl_player_props`](reference/additional/analytics#nhl_player_props)
- [`nhl_predict_games`](reference/additional/analytics#nhl_predict_games)
- [`nhl_projected_starters`](reference/additional/analytics#nhl_projected_starters)
- [`nhl_score_distribution`](reference/additional/analytics#nhl_score_distribution)
- [`nhl_special_teams_value`](reference/additional/analytics#nhl_special_teams_value)
- [`nhl_starting_goalies`](reference/additional/analytics#nhl_starting_goalies)
- [`nhl_total_goals_distribution`](reference/additional/analytics#nhl_total_goals_distribution)
- [`nhl_zone_transitions`](reference/additional/analytics#nhl_zone_transitions)
- [`predict_margin`](reference/additional/analytics#predict_margin)
- [`predict_total`](reference/additional/analytics#predict_total)
- [`regulation_goal_means`](reference/additional/analytics#regulation_goal_means)
- [`special_teams_split`](reference/additional/analytics#special_teams_split)
- [`win_prob_from_margin`](reference/additional/analytics#win_prob_from_margin)

### Dates and seasons {#dates-and-seasons}

- [`most_recent_nhl_season`](reference/additional/dates-and-seasons#most_recent_nhl_season)
- [`year_to_season`](reference/additional/dates-and-seasons#year_to_season)


## See also

- [sdvplot](https://sdvplot.sportsdataverse.org/) — `surface("nhl")` draws the rink in a team's colors; `team_colors(id_system="nhl_id")` takes NHL stats ids
- [sportypy](https://sportypy.sportsdataverse.org/) — the regulation NHL rink sdvplot draws with

## Examples

Worked examples — executed notebooks rendered as pages (refreshed weekly against the live APIs):

- [Quickstart](../tutorials/01_quickstart.md)
- [NHL tutorial](../tutorials/07_nhl_intro.md)

## Python ↔ R parity

Each `sportsdataverse` function and its equivalent in the sister R package, [`fastRhockey`](https://fastRhockey.sportsdataverse.org). Same-named where possible; the R column links the package's pkgdown reference.

| `sportsdataverse.nhl` (Python) | `fastRhockey` (R) |
|---|---|
| [`espn_nhl_award`](reference/core/other#espn_nhl_award) | [`espn_nhl_award`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_award.html) |
| [`espn_nhl_awards`](reference/core/other#espn_nhl_awards) | [`espn_nhl_awards`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_awards.html) |
| [`espn_nhl_calendar`](reference/site/other#espn_nhl_calendar) | [`espn_nhl_calendar`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_calendar.html) |
| [`espn_nhl_coach`](reference/core/other#espn_nhl_coach) | [`espn_nhl_coach`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_coach.html) |
| [`espn_nhl_coach_record`](reference/core/other#espn_nhl_coach_record) | [`espn_nhl_coach_record`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_coach_record.html) |
| [`espn_nhl_coach_season`](reference/core/other#espn_nhl_coach_season) | [`espn_nhl_coach_season`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_coach_season.html) |
| [`espn_nhl_conferences`](reference/site/other#espn_nhl_conferences) | [`espn_nhl_conferences`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_conferences.html) |
| [`espn_nhl_draft`](reference/site/other#espn_nhl_draft) | [`espn_nhl_draft`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_draft.html) |
| [`espn_nhl_franchise`](reference/core/other#espn_nhl_franchise) | [`espn_nhl_franchise`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_franchise.html) |
| [`espn_nhl_franchises`](reference/core/other#espn_nhl_franchises) | [`espn_nhl_franchises`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_franchises.html) |
| [`espn_nhl_game`](reference/core/other#espn_nhl_game) | [`espn_nhl_game`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game.html) |
| [`espn_nhl_game_broadcasts`](reference/core/game-2#espn_nhl_game_broadcasts) | [`espn_nhl_game_broadcasts`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_broadcasts.html) |
| [`espn_nhl_game_competition`](reference/core/game#espn_nhl_game_competition) | [`espn_nhl_game_competition`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_competition.html) |
| [`espn_nhl_game_leaders`](reference/core/game-2#espn_nhl_game_leaders) | [`espn_nhl_game_leaders`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_leaders.html) |
| [`espn_nhl_game_odds`](reference/core/game#espn_nhl_game_odds) | [`espn_nhl_game_odds`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_odds.html) |
| [`espn_nhl_game_official_detail`](reference/core/game-2#espn_nhl_game_official_detail) | [`espn_nhl_game_official_detail`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_official_detail.html) |
| [`espn_nhl_game_officials`](reference/core/game-2#espn_nhl_game_officials) | [`espn_nhl_game_officials`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_officials.html) |
| [`espn_nhl_game_play`](reference/core/game#espn_nhl_game_play) | [`espn_nhl_game_play`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_play.html) |
| [`espn_nhl_game_play_personnel`](reference/core/game-2#espn_nhl_game_play_personnel) | [`espn_nhl_game_play_personnel`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_play_personnel.html) |
| [`espn_nhl_game_plays`](reference/core/game#espn_nhl_game_plays) | [`espn_nhl_game_plays`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_plays.html) |
| [`espn_nhl_game_powerindex`](reference/core/game-2#espn_nhl_game_powerindex) | [`espn_nhl_game_powerindex`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_powerindex.html) |
| [`espn_nhl_game_predictor`](reference/core/game-2#espn_nhl_game_predictor) | [`espn_nhl_game_predictor`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_predictor.html) |
| [`espn_nhl_game_probabilities`](reference/core/game#espn_nhl_game_probabilities) | [`espn_nhl_game_probabilities`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_probabilities.html) |
| [`espn_nhl_game_propbets`](reference/core/game-2#espn_nhl_game_propbets) | [`espn_nhl_game_propbets`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_propbets.html) |
| [`espn_nhl_game_scoringplays`](reference/core/game-2#espn_nhl_game_scoringplays) | [`espn_nhl_game_scoringplays`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_scoringplays.html) |
| [`espn_nhl_game_situation`](reference/core/game-2#espn_nhl_game_situation) | [`espn_nhl_game_situation`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_situation.html) |
| [`espn_nhl_game_status`](reference/core/game-2#espn_nhl_game_status) | [`espn_nhl_game_status`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_status.html) |
| [`espn_nhl_game_team`](reference/core/game#espn_nhl_game_team) | [`espn_nhl_game_team`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_team.html) |
| [`espn_nhl_game_team_leaders`](reference/core/game#espn_nhl_game_team_leaders) | [`espn_nhl_game_team_leaders`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_team_leaders.html) |
| [`espn_nhl_game_team_linescores`](reference/core/game#espn_nhl_game_team_linescores) | [`espn_nhl_game_team_linescores`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_team_linescores.html) |
| [`espn_nhl_game_team_record`](reference/core/game#espn_nhl_game_team_record) | [`espn_nhl_game_team_record`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_team_record.html) |
| [`espn_nhl_game_team_roster`](reference/core/game#espn_nhl_game_team_roster) | [`espn_nhl_game_team_roster`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_team_roster.html) |
| [`espn_nhl_game_team_statistics`](reference/core/game#espn_nhl_game_team_statistics) | [`espn_nhl_game_team_statistics`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_team_statistics.html) |
| [`espn_nhl_game_teams`](reference/core/game#espn_nhl_game_teams) | [`espn_nhl_game_teams`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_game_teams.html) |
| [`espn_nhl_games`](reference/core/other#espn_nhl_games) | [`espn_nhl_games`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_games.html) |
| [`espn_nhl_injuries`](reference/site/other#espn_nhl_injuries) | [`espn_nhl_injuries`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_injuries.html) |
| [`espn_nhl_leaders`](reference/web#espn_nhl_leaders) | [`espn_nhl_leaders`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_leaders.html) |
| [`espn_nhl_leaders_core`](reference/core/other#espn_nhl_leaders_core) | [`espn_nhl_leaders_core`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_leaders_core.html) |
| [`espn_nhl_league_notes`](reference/core/league#espn_nhl_league_notes) | [`espn_nhl_league_notes`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_league_notes.html) |
| [`espn_nhl_league_root`](reference/core/league#espn_nhl_league_root) | [`espn_nhl_league_root`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_league_root.html) |
| [`espn_nhl_news`](reference/site/other#espn_nhl_news) | [`espn_nhl_news`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_news.html) |
| [`espn_nhl_pbp`](reference/additional/espn#espn_nhl_pbp) | [`espn_nhl_pbp`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_pbp.html) |
| [`espn_nhl_player_awards`](reference/core/player#espn_nhl_player_awards) | [`espn_nhl_player_awards`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_awards.html) |
| [`espn_nhl_player_bio`](reference/web#espn_nhl_player_bio) | [`espn_nhl_player_bio`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_bio.html) |
| [`espn_nhl_player_career_stats`](reference/core/player#espn_nhl_player_career_stats) | [`espn_nhl_player_career_stats`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_career_stats.html) |
| [`espn_nhl_player_contracts`](reference/core/player#espn_nhl_player_contracts) | [`espn_nhl_player_contracts`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_contracts.html) |
| [`espn_nhl_player_core`](reference/core/player#espn_nhl_player_core) | [`espn_nhl_player_core`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_core.html) |
| [`espn_nhl_player_eventlog`](reference/core/player#espn_nhl_player_eventlog) | [`espn_nhl_player_eventlog`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_eventlog.html) |
| [`espn_nhl_player_gamelog`](reference/web#espn_nhl_player_gamelog) | [`espn_nhl_player_gamelog`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_gamelog.html) |
| [`espn_nhl_player_info`](reference/site/other#espn_nhl_player_info) | [`espn_nhl_player_info`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_info.html) |
| [`espn_nhl_player_injuries`](reference/core/player#espn_nhl_player_injuries) | [`espn_nhl_player_injuries`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_injuries.html) |
| [`espn_nhl_player_news`](reference/site/other#espn_nhl_player_news) | [`espn_nhl_player_news`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_news.html) |
| [`espn_nhl_player_notes`](reference/core/player#espn_nhl_player_notes) | [`espn_nhl_player_notes`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_notes.html) |
| [`espn_nhl_player_overview`](reference/web#espn_nhl_player_overview) | [`espn_nhl_player_overview`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_overview.html) |
| [`espn_nhl_player_records`](reference/core/player#espn_nhl_player_records) | [`espn_nhl_player_records`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_records.html) |
| [`espn_nhl_player_seasons`](reference/core/player#espn_nhl_player_seasons) | [`espn_nhl_player_seasons`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_seasons.html) |
| [`espn_nhl_player_splits`](reference/web#espn_nhl_player_splits) | [`espn_nhl_player_splits`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_splits.html) |
| [`espn_nhl_player_statisticslog`](reference/core/player#espn_nhl_player_statisticslog) | [`espn_nhl_player_statisticslog`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_statisticslog.html) |
| [`espn_nhl_player_stats_v3`](reference/web#espn_nhl_player_stats_v3) | [`espn_nhl_player_stats_v3`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_stats_v3.html) |
| [`espn_nhl_player_vs_player`](reference/core/player#espn_nhl_player_vs_player) | [`espn_nhl_player_vs_player`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_player_vs_player.html) |
| [`espn_nhl_players_index`](reference/core/player#espn_nhl_players_index) | [`espn_nhl_players_index`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_players_index.html) |
| [`espn_nhl_position`](reference/core/other#espn_nhl_position) | [`espn_nhl_position`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_position.html) |
| [`espn_nhl_positions`](reference/core/other#espn_nhl_positions) | [`espn_nhl_positions`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_positions.html) |
| [`espn_nhl_schedule`](reference/additional/espn#espn_nhl_schedule) | [`espn_nhl_schedule`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_schedule.html) |
| [`espn_nhl_scoreboard`](reference/site/other#espn_nhl_scoreboard) | [`espn_nhl_scoreboard`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_scoreboard.html) |
| [`espn_nhl_season_awards`](reference/core/season-2#espn_nhl_season_awards) | [`espn_nhl_season_awards`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_awards.html) |
| [`espn_nhl_season_coaches`](reference/core/season#espn_nhl_season_coaches) | [`espn_nhl_season_coaches`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_coaches.html) |
| [`espn_nhl_season_draft`](reference/core/season#espn_nhl_season_draft) | [`espn_nhl_season_draft`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_draft.html) |
| [`espn_nhl_season_draft_round_picks`](reference/core/season#espn_nhl_season_draft_round_picks) | [`espn_nhl_season_draft_round_picks`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_draft_round_picks.html) |
| [`espn_nhl_season_freeagents`](reference/core/season#espn_nhl_season_freeagents) | [`espn_nhl_season_freeagents`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_freeagents.html) |
| [`espn_nhl_season_futures`](reference/core/season#espn_nhl_season_futures) | [`espn_nhl_season_futures`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_futures.html) |
| [`espn_nhl_season_group`](reference/core/season#espn_nhl_season_group) | [`espn_nhl_season_group`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_group.html) |
| [`espn_nhl_season_group_children`](reference/core/season#espn_nhl_season_group_children) | [`espn_nhl_season_group_children`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_group_children.html) |
| [`espn_nhl_season_group_teams`](reference/core/season#espn_nhl_season_group_teams) | [`espn_nhl_season_group_teams`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_group_teams.html) |
| [`espn_nhl_season_groups`](reference/core/season#espn_nhl_season_groups) | [`espn_nhl_season_groups`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_groups.html) |
| [`espn_nhl_season_info`](reference/core/season#espn_nhl_season_info) | [`espn_nhl_season_info`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_info.html) |
| [`espn_nhl_season_players`](reference/core/season#espn_nhl_season_players) | [`espn_nhl_season_players`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_players.html) |
| [`espn_nhl_season_pointer`](reference/core/season#espn_nhl_season_pointer) | [`espn_nhl_season_pointer`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_pointer.html) |
| [`espn_nhl_season_powerindex`](reference/core/season-2#espn_nhl_season_powerindex) | [`espn_nhl_season_powerindex`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_powerindex.html) |
| [`espn_nhl_season_powerindex_leaders`](reference/core/season-2#espn_nhl_season_powerindex_leaders) | [`espn_nhl_season_powerindex_leaders`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_powerindex_leaders.html) |
| [`espn_nhl_season_team`](reference/core/season#espn_nhl_season_team) | [`espn_nhl_season_team`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_team.html) |
| [`espn_nhl_season_teams`](reference/core/season#espn_nhl_season_teams) | [`espn_nhl_season_teams`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_teams.html) |
| [`espn_nhl_season_type`](reference/core/season#espn_nhl_season_type) | [`espn_nhl_season_type`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_type.html) |
| [`espn_nhl_season_type_corrections`](reference/core/season#espn_nhl_season_type_corrections) | [`espn_nhl_season_type_corrections`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_type_corrections.html) |
| [`espn_nhl_season_type_leaders`](reference/core/season#espn_nhl_season_type_leaders) | [`espn_nhl_season_type_leaders`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_type_leaders.html) |
| [`espn_nhl_season_types`](reference/core/season#espn_nhl_season_types) | [`espn_nhl_season_types`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_types.html) |
| [`espn_nhl_season_week`](reference/core/season#espn_nhl_season_week) | [`espn_nhl_season_week`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_week.html) |
| [`espn_nhl_season_week_games`](reference/core/season#espn_nhl_season_week_games) | [`espn_nhl_season_week_games`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_week_games.html) |
| [`espn_nhl_season_weeks`](reference/core/season#espn_nhl_season_weeks) | [`espn_nhl_season_weeks`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_season_weeks.html) |
| [`espn_nhl_seasons`](reference/core/other#espn_nhl_seasons) | [`espn_nhl_seasons`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_seasons.html) |
| [`espn_nhl_standings`](reference/site/other#espn_nhl_standings) | [`espn_nhl_standings`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_standings.html) |
| [`espn_nhl_standings_core`](reference/core/other#espn_nhl_standings_core) | [`espn_nhl_standings_core`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_standings_core.html) |
| [`espn_nhl_statistics_league`](reference/site/other#espn_nhl_statistics_league) | [`espn_nhl_statistics_league`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_statistics_league.html) |
| [`espn_nhl_summary`](reference/site/other#espn_nhl_summary) | [`espn_nhl_summary`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_summary.html) |
| [`espn_nhl_talentpicks`](reference/core/other#espn_nhl_talentpicks) | [`espn_nhl_talentpicks`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_talentpicks.html) |
| [`espn_nhl_team`](reference/site/team#espn_nhl_team) | [`espn_nhl_team`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_team.html) |
| [`espn_nhl_team_core`](reference/core/other#espn_nhl_team_core) | [`espn_nhl_team_core`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_team_core.html) |
| [`espn_nhl_team_depthcharts`](reference/site/team#espn_nhl_team_depthcharts) | [`espn_nhl_team_depthcharts`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_team_depthcharts.html) |
| [`espn_nhl_team_history`](reference/site/team#espn_nhl_team_history) | [`espn_nhl_team_history`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_team_history.html) |
| [`espn_nhl_team_injuries`](reference/site/team#espn_nhl_team_injuries) | [`espn_nhl_team_injuries`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_team_injuries.html) |
| [`espn_nhl_team_leaders`](reference/site/team#espn_nhl_team_leaders) | [`espn_nhl_team_leaders`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_team_leaders.html) |
| [`espn_nhl_team_news`](reference/site/team#espn_nhl_team_news) | [`espn_nhl_team_news`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_team_news.html) |
| [`espn_nhl_team_record`](reference/site/team#espn_nhl_team_record) | [`espn_nhl_team_record`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_team_record.html) |
| [`espn_nhl_team_roster`](reference/site/team#espn_nhl_team_roster) | [`espn_nhl_team_roster`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_team_roster.html) |
| [`espn_nhl_team_schedule`](reference/site/team#espn_nhl_team_schedule) | [`espn_nhl_team_schedule`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_team_schedule.html) |
| [`espn_nhl_team_transactions`](reference/site/team#espn_nhl_team_transactions) | [`espn_nhl_team_transactions`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_team_transactions.html) |
| [`espn_nhl_teams`](reference/additional/espn#espn_nhl_teams) | [`espn_nhl_teams`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_teams.html) |
| [`espn_nhl_teams_core`](reference/core/other#espn_nhl_teams_core) | [`espn_nhl_teams_core`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_teams_core.html) |
| [`espn_nhl_teams_site`](reference/site/team#espn_nhl_teams_site) | [`espn_nhl_teams_site`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_teams_site.html) |
| [`espn_nhl_tournaments`](reference/core/other#espn_nhl_tournaments) | [`espn_nhl_tournaments`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_tournaments.html) |
| [`espn_nhl_transactions`](reference/site/other#espn_nhl_transactions) | [`espn_nhl_transactions`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_transactions.html) |
| [`espn_nhl_venue`](reference/core/other#espn_nhl_venue) | [`espn_nhl_venue`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_venue.html) |
| [`espn_nhl_venues`](reference/core/other#espn_nhl_venues) | [`espn_nhl_venues`](https://fastRhockey.sportsdataverse.org/reference/espn_nhl_venues.html) |
| [`fox_nhl_boxscore`](reference/additional/fox-sports-api#fox_nhl_boxscore) | [`fox_nhl_boxscore`](https://fastRhockey.sportsdataverse.org/reference/fox_nhl_boxscore.html) |
| [`fox_nhl_league_leaders`](reference/additional/fox-sports-api#fox_nhl_league_leaders) | [`fox_nhl_league_leaders`](https://fastRhockey.sportsdataverse.org/reference/fox_nhl_league_leaders.html) |
| [`fox_nhl_odds`](reference/additional/fox-sports-api#fox_nhl_odds) | [`fox_nhl_odds`](https://fastRhockey.sportsdataverse.org/reference/fox_nhl_odds.html) |
| [`fox_nhl_pbp`](reference/additional/fox-sports-api#fox_nhl_pbp) | [`fox_nhl_pbp`](https://fastRhockey.sportsdataverse.org/reference/fox_nhl_pbp.html) |
| [`fox_nhl_standings`](reference/additional/fox-sports-api#fox_nhl_standings) | [`fox_nhl_standings`](https://fastRhockey.sportsdataverse.org/reference/fox_nhl_standings.html) |
| [`fox_nhl_team_gamelog`](reference/additional/fox-sports-api#fox_nhl_team_gamelog) | [`fox_nhl_team_gamelog`](https://fastRhockey.sportsdataverse.org/reference/fox_nhl_team_gamelog.html) |
| [`fox_nhl_team_roster`](reference/additional/fox-sports-api#fox_nhl_team_roster) | [`fox_nhl_team_roster`](https://fastRhockey.sportsdataverse.org/reference/fox_nhl_team_roster.html) |
| [`fox_nhl_team_stats`](reference/additional/fox-sports-api#fox_nhl_team_stats) | [`fox_nhl_team_stats`](https://fastRhockey.sportsdataverse.org/reference/fox_nhl_team_stats.html) |
| [`load_nhl_game_info`](reference/loaders/other#load_nhl_game_info) | [`load_nhl_game_info`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_game_info.html) |
| [`load_nhl_game_predictions`](reference/loaders/other-2#load_nhl_game_predictions) | [`load_nhl_game_predictions`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_game_predictions.html) |
| [`load_nhl_game_rosters`](reference/loaders/other#load_nhl_game_rosters) | [`load_nhl_game_rosters`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_game_rosters.html) |
| [`load_nhl_goalie_box`](reference/additional/sportsdataverse-data-releases#load_nhl_goalie_box) | [`load_nhl_goalie_box`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_goalie_box.html) |
| [`load_nhl_goalie_boxscores`](reference/loaders/other#load_nhl_goalie_boxscores) | [`load_nhl_goalie_boxscores`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_goalie_boxscores.html) |
| [`load_nhl_goalie_gsax`](reference/loaders/other-2#load_nhl_goalie_gsax) | [`load_nhl_goalie_gsax`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_goalie_gsax.html) |
| [`load_nhl_group_aliases`](reference/loaders/other#load_nhl_group_aliases) | [`load_nhl_group_aliases`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_group_aliases.html) |
| [`load_nhl_group_seasons`](reference/loaders/other#load_nhl_group_seasons) | [`load_nhl_group_seasons`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_group_seasons.html) |
| [`load_nhl_groups`](reference/loaders/other#load_nhl_groups) | [`load_nhl_groups`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_groups.html) |
| [`load_nhl_linescore`](reference/loaders/other#load_nhl_linescore) | [`load_nhl_linescore`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_linescore.html) |
| [`load_nhl_officials`](reference/loaders/other#load_nhl_officials) | [`load_nhl_officials`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_officials.html) |
| [`load_nhl_pbp`](reference/loaders/pbp#load_nhl_pbp) | [`load_nhl_pbp`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_pbp.html) |
| [`load_nhl_pbp_full`](reference/loaders/pbp#load_nhl_pbp_full) | [`load_nhl_pbp_full`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_pbp_full.html) |
| [`load_nhl_pbp_lite`](reference/loaders/pbp#load_nhl_pbp_lite) | [`load_nhl_pbp_lite`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_pbp_lite.html) |
| [`load_nhl_penalties`](reference/loaders/other#load_nhl_penalties) | [`load_nhl_penalties`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_penalties.html) |
| [`load_nhl_player_box`](reference/additional/sportsdataverse-data-releases#load_nhl_player_box) | [`load_nhl_player_box`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_player_box.html) |
| [`load_nhl_player_boxscore`](reference/loaders/other#load_nhl_player_boxscore) | [`load_nhl_player_boxscore`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_player_boxscore.html) |
| [`load_nhl_player_boxscores`](reference/loaders/other#load_nhl_player_boxscores) | [`load_nhl_player_boxscores`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_player_boxscores.html) |
| [`load_nhl_rosters`](reference/loaders/other#load_nhl_rosters) | [`load_nhl_rosters`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_rosters.html) |
| [`load_nhl_schedule`](reference/loaders/other#load_nhl_schedule) | [`load_nhl_schedule`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_schedule.html) |
| [`load_nhl_schedules`](reference/loaders/other#load_nhl_schedules) | [`load_nhl_schedules`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_schedules.html) |
| [`load_nhl_score_distribution`](reference/loaders/other-2#load_nhl_score_distribution) | [`load_nhl_score_distribution`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_score_distribution.html) |
| [`load_nhl_scoring`](reference/loaders/other#load_nhl_scoring) | [`load_nhl_scoring`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_scoring.html) |
| [`load_nhl_scratches`](reference/loaders/other#load_nhl_scratches) | [`load_nhl_scratches`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_scratches.html) |
| [`load_nhl_shifts`](reference/loaders/other#load_nhl_shifts) | [`load_nhl_shifts`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_shifts.html) |
| [`load_nhl_shootout`](reference/loaders/other#load_nhl_shootout) | [`load_nhl_shootout`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_shootout.html) |
| [`load_nhl_shots_by_period`](reference/loaders/other#load_nhl_shots_by_period) | [`load_nhl_shots_by_period`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_shots_by_period.html) |
| [`load_nhl_skater_box`](reference/additional/sportsdataverse-data-releases#load_nhl_skater_box) | [`load_nhl_skater_box`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_skater_box.html) |
| [`load_nhl_skater_boxscores`](reference/loaders/other#load_nhl_skater_boxscores) | [`load_nhl_skater_boxscores`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_skater_boxscores.html) |
| [`load_nhl_special_teams_value`](reference/loaders/other-2#load_nhl_special_teams_value) | [`load_nhl_special_teams_value`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_special_teams_value.html) |
| [`load_nhl_team_aliases`](reference/loaders/team#load_nhl_team_aliases) | [`load_nhl_team_aliases`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_team_aliases.html) |
| [`load_nhl_team_box`](reference/additional/sportsdataverse-data-releases#load_nhl_team_box) | [`load_nhl_team_box`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_team_box.html) |
| [`load_nhl_team_boxscore`](reference/loaders/team#load_nhl_team_boxscore) | [`load_nhl_team_boxscore`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_team_boxscore.html) |
| [`load_nhl_team_boxscores`](reference/loaders/team#load_nhl_team_boxscores) | [`load_nhl_team_boxscores`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_team_boxscores.html) |
| [`load_nhl_team_group_seasons`](reference/loaders/team#load_nhl_team_group_seasons) | [`load_nhl_team_group_seasons`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_team_group_seasons.html) |
| [`load_nhl_team_ratings`](reference/loaders/team#load_nhl_team_ratings) | [`load_nhl_team_ratings`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_team_ratings.html) |
| [`load_nhl_three_stars`](reference/loaders/other#load_nhl_three_stars) | [`load_nhl_three_stars`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_three_stars.html) |
| [`load_nhl_total_goals_distribution`](reference/loaders/other-2#load_nhl_total_goals_distribution) | [`load_nhl_total_goals_distribution`](https://fastRhockey.sportsdataverse.org/reference/load_nhl_total_goals_distribution.html) |
| [`most_recent_nhl_season`](reference/additional/dates-and-seasons#most_recent_nhl_season) | [`most_recent_nhl_season`](https://fastRhockey.sportsdataverse.org/reference/most_recent_nhl_season.html) |
| [`nhl_boxscore`](reference/nhl_api_web/other#nhl_boxscore) | [`nhl_game_boxscore`](https://fastRhockey.sportsdataverse.org/reference/nhl_game_boxscore.html) |
| [`nhl_club_schedule_season`](reference/nhl_api_web/club#nhl_club_schedule_season) | [`nhl_club_schedule`](https://fastRhockey.sportsdataverse.org/reference/nhl_club_schedule.html) |
| [`nhl_club_stats`](reference/nhl_api_web/club#nhl_club_stats) | [`nhl_teams_stats`](https://fastRhockey.sportsdataverse.org/reference/nhl_teams_stats.html) |
| [`nhl_club_stats_season`](reference/nhl_api_web/club#nhl_club_stats_season) | [`nhl_club_stats_season`](https://fastRhockey.sportsdataverse.org/reference/nhl_club_stats_season.html) |
| [`nhl_draft_picks`](reference/nhl_api_web/draft#nhl_draft_picks) | [`nhl_draft_year`](https://fastRhockey.sportsdataverse.org/reference/nhl_draft_year.html) |
| [`nhl_draft_picks_now`](reference/nhl_api_web/draft#nhl_draft_picks_now) | [`nhl_draft`](https://fastRhockey.sportsdataverse.org/reference/nhl_draft.html) |
| [`nhl_draft_rankings`](reference/nhl_api_web/draft#nhl_draft_rankings) | [`nhl_draft_rankings`](https://fastRhockey.sportsdataverse.org/reference/nhl_draft_rankings.html) |
| [`nhl_draft_rankings_now`](reference/nhl_api_web/draft#nhl_draft_rankings_now) | [`nhl_draft_prospects`](https://fastRhockey.sportsdataverse.org/reference/nhl_draft_prospects.html) |
| [`nhl_draft_tracker_picks_now`](reference/nhl_api_web/draft#nhl_draft_tracker_picks_now) | [`nhl_draft_tracker`](https://fastRhockey.sportsdataverse.org/reference/nhl_draft_tracker.html) |
| [`nhl_edge_cat_goalie_detail`](reference/nhl_edge/cat#nhl_edge_cat_goalie_detail) | [`nhl_cat_edge_goalie_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_cat_edge_goalie_detail.html) |
| [`nhl_edge_cat_skater_detail`](reference/nhl_edge/cat#nhl_edge_cat_skater_detail) | [`nhl_cat_edge_skater_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_cat_edge_skater_detail.html) |
| [`nhl_edge_goalie_5v5_detail`](reference/nhl_edge/goalie#nhl_edge_goalie_5v5_detail) | [`nhl_edge_goalie_5v5_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_goalie_5v5_detail.html) |
| [`nhl_edge_goalie_5v5_top_10`](reference/nhl_edge/goalie#nhl_edge_goalie_5v5_top_10) | [`nhl_edge_goalie_5v5_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_goalie_5v5_top_10.html) |
| [`nhl_edge_goalie_comparison`](reference/nhl_edge/goalie#nhl_edge_goalie_comparison) | [`nhl_edge_goalie_comparison`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_goalie_comparison.html) |
| [`nhl_edge_goalie_detail`](reference/nhl_edge/goalie#nhl_edge_goalie_detail) | [`nhl_edge_goalie_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_goalie_detail.html) |
| [`nhl_edge_goalie_edge_save_pctg_top_10`](reference/nhl_edge/goalie#nhl_edge_goalie_edge_save_pctg_top_10) | [`nhl_edge_goalie_edge_save_pctg_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_goalie_edge_save_pctg_top_10.html) |
| [`nhl_edge_goalie_landing`](reference/nhl_edge/goalie#nhl_edge_goalie_landing) | [`nhl_edge_goalie_landing`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_goalie_landing.html) |
| [`nhl_edge_goalie_save_percentage_detail`](reference/nhl_edge/goalie#nhl_edge_goalie_save_percentage_detail) | [`nhl_edge_goalie_save_percentage_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_goalie_save_percentage_detail.html) |
| [`nhl_edge_goalie_shot_location_detail`](reference/nhl_edge/goalie#nhl_edge_goalie_shot_location_detail) | [`nhl_edge_goalie_shot_location_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_goalie_shot_location_detail.html) |
| [`nhl_edge_goalie_shot_location_top_10`](reference/nhl_edge/goalie#nhl_edge_goalie_shot_location_top_10) | [`nhl_edge_goalie_shot_location_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_goalie_shot_location_top_10.html) |
| [`nhl_edge_skater_comparison`](reference/nhl_edge/skater#nhl_edge_skater_comparison) | [`nhl_edge_skater_comparison`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_comparison.html) |
| [`nhl_edge_skater_detail`](reference/nhl_edge/skater#nhl_edge_skater_detail) | [`nhl_edge_skater_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_detail.html) |
| [`nhl_edge_skater_distance_top_10`](reference/nhl_edge/skater-2#nhl_edge_skater_distance_top_10) | [`nhl_edge_skater_distance_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_distance_top_10.html) |
| [`nhl_edge_skater_landing`](reference/nhl_edge/skater-2#nhl_edge_skater_landing) | [`nhl_edge_skater_landing`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_landing.html) |
| [`nhl_edge_skater_shot_location_detail`](reference/nhl_edge/skater#nhl_edge_skater_shot_location_detail) | [`nhl_edge_skater_shot_location_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_shot_location_detail.html) |
| [`nhl_edge_skater_shot_location_top_10`](reference/nhl_edge/skater#nhl_edge_skater_shot_location_top_10) | [`nhl_edge_skater_shot_location_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_shot_location_top_10.html) |
| [`nhl_edge_skater_shot_speed_detail`](reference/nhl_edge/skater#nhl_edge_skater_shot_speed_detail) | [`nhl_edge_skater_shot_speed_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_shot_speed_detail.html) |
| [`nhl_edge_skater_shot_speed_top_10`](reference/nhl_edge/skater#nhl_edge_skater_shot_speed_top_10) | [`nhl_edge_skater_shot_speed_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_shot_speed_top_10.html) |
| [`nhl_edge_skater_skating_distance_detail`](reference/nhl_edge/skater#nhl_edge_skater_skating_distance_detail) | [`nhl_edge_skater_skating_distance_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_skating_distance_detail.html) |
| [`nhl_edge_skater_skating_speed_detail`](reference/nhl_edge/skater#nhl_edge_skater_skating_speed_detail) | [`nhl_edge_skater_skating_speed_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_skating_speed_detail.html) |
| [`nhl_edge_skater_speed_top_10`](reference/nhl_edge/skater#nhl_edge_skater_speed_top_10) | [`nhl_edge_skater_speed_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_speed_top_10.html) |
| [`nhl_edge_skater_zone_time`](reference/nhl_edge/skater-2#nhl_edge_skater_zone_time) | [`nhl_edge_skater_zone_time`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_zone_time.html) |
| [`nhl_edge_skater_zone_time_top_10`](reference/nhl_edge/skater-2#nhl_edge_skater_zone_time_top_10) | [`nhl_edge_skater_zone_time_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_skater_zone_time_top_10.html) |
| [`nhl_edge_team_detail`](reference/nhl_edge/team#nhl_edge_team_detail) | [`nhl_edge_team_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_team_detail.html) |
| [`nhl_edge_team_landing`](reference/nhl_edge/team#nhl_edge_team_landing) | [`nhl_edge_team_landing`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_team_landing.html) |
| [`nhl_edge_team_shot_location_detail`](reference/nhl_edge/team#nhl_edge_team_shot_location_detail) | [`nhl_edge_team_shot_location_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_team_shot_location_detail.html) |
| [`nhl_edge_team_shot_location_top_10`](reference/nhl_edge/team#nhl_edge_team_shot_location_top_10) | [`nhl_edge_team_shot_location_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_team_shot_location_top_10.html) |
| [`nhl_edge_team_shot_speed_detail`](reference/nhl_edge/team#nhl_edge_team_shot_speed_detail) | [`nhl_edge_team_shot_speed_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_team_shot_speed_detail.html) |
| [`nhl_edge_team_skating_distance_detail`](reference/nhl_edge/team#nhl_edge_team_skating_distance_detail) | [`nhl_edge_team_skating_distance_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_team_skating_distance_detail.html) |
| [`nhl_edge_team_skating_distance_top_10`](reference/nhl_edge/team#nhl_edge_team_skating_distance_top_10) | [`nhl_edge_team_skating_distance_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_team_skating_distance_top_10.html) |
| [`nhl_edge_team_skating_speed_detail`](reference/nhl_edge/team#nhl_edge_team_skating_speed_detail) | [`nhl_edge_team_skating_speed_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_team_skating_speed_detail.html) |
| [`nhl_edge_team_skating_speed_top_10`](reference/nhl_edge/team#nhl_edge_team_skating_speed_top_10) | [`nhl_edge_team_skating_speed_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_team_skating_speed_top_10.html) |
| [`nhl_edge_team_zone_time_details`](reference/nhl_edge/team#nhl_edge_team_zone_time_details) | [`nhl_edge_team_zone_time_details`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_team_zone_time_details.html) |
| [`nhl_edge_team_zone_time_top_10`](reference/nhl_edge/team#nhl_edge_team_zone_time_top_10) | [`nhl_edge_team_zone_time_top_10`](https://fastRhockey.sportsdataverse.org/reference/nhl_edge_team_zone_time_top_10.html) |
| [`nhl_game_pbp`](reference/additional/play-by-play-processing#nhl_game_pbp) | [`nhl_game_pbp`](https://fastRhockey.sportsdataverse.org/reference/nhl_game_pbp.html) |
| [`nhl_game_story`](reference/additional/analytics#nhl_game_story) | [`nhl_pbp_game_story`](https://fastRhockey.sportsdataverse.org/reference/nhl_pbp_game_story.html) |
| [`nhl_goalie_gsax`](reference/additional/models-and-calculators#nhl_goalie_gsax) | [`nhl_goalie_gsax`](https://fastRhockey.sportsdataverse.org/reference/nhl_goalie_gsax.html) |
| [`nhl_goalie_leaders`](reference/nhl_api_web/other#nhl_goalie_leaders) | [`nhl_goalie_stats_leaders`](https://fastRhockey.sportsdataverse.org/reference/nhl_goalie_stats_leaders.html) |
| [`nhl_landing`](reference/nhl_api_web/other#nhl_landing) | [`nhl_gamecenter_landing`](https://fastRhockey.sportsdataverse.org/reference/nhl_gamecenter_landing.html) |
| [`nhl_location`](reference/nhl_api_web/other#nhl_location) | [`nhl_location`](https://fastRhockey.sportsdataverse.org/reference/nhl_location.html) |
| [`nhl_partner_game_odds`](reference/nhl_api_web/other#nhl_partner_game_odds) | [`nhl_partner_game_odds`](https://fastRhockey.sportsdataverse.org/reference/nhl_partner_game_odds.html) |
| [`nhl_player_game_log`](reference/nhl_api_web/player#nhl_player_game_log) | [`nhl_player_game_log`](https://fastRhockey.sportsdataverse.org/reference/nhl_player_game_log.html) |
| [`nhl_player_landing`](reference/nhl_api_web/player#nhl_player_landing) | [`nhl_player_info`](https://fastRhockey.sportsdataverse.org/reference/nhl_player_info.html) |
| [`nhl_player_spotlight`](reference/nhl_api_web/player#nhl_player_spotlight) | [`nhl_player_spotlight`](https://fastRhockey.sportsdataverse.org/reference/nhl_player_spotlight.html) |
| [`nhl_playoff_bracket`](reference/nhl_api_web/playoff#nhl_playoff_bracket) | [`nhl_playoff_bracket`](https://fastRhockey.sportsdataverse.org/reference/nhl_playoff_bracket.html) |
| [`nhl_playoff_carousel`](reference/nhl_api_web/playoff#nhl_playoff_carousel) | [`nhl_playoff_carousel`](https://fastRhockey.sportsdataverse.org/reference/nhl_playoff_carousel.html) |
| [`nhl_playoff_series`](reference/nhl_api_web/playoff#nhl_playoff_series) | [`nhl_playoff_schedule`](https://fastRhockey.sportsdataverse.org/reference/nhl_playoff_schedule.html) |
| [`nhl_postal_lookup`](reference/nhl_api_web/other#nhl_postal_lookup) | [`nhl_postal_lookup`](https://fastRhockey.sportsdataverse.org/reference/nhl_postal_lookup.html) |
| [`nhl_ppt_replay`](reference/nhl_api_web/ppt#nhl_ppt_replay) | [`nhl_ppt_replay`](https://fastRhockey.sportsdataverse.org/reference/nhl_ppt_replay.html) |
| [`nhl_ppt_replay_goal`](reference/nhl_api_web/ppt#nhl_ppt_replay_goal) | [`nhl_ppt_replay_goal`](https://fastRhockey.sportsdataverse.org/reference/nhl_ppt_replay_goal.html) |
| [`nhl_records_attendance`](reference/nhl_records/other#nhl_records_attendance) | [`nhl_records_attendance`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_attendance.html) |
| [`nhl_records_awards`](reference/nhl_records/other#nhl_records_awards) | [`nhl_records_award_details`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_award_details.html) |
| [`nhl_records_draft`](reference/nhl_records/draft#nhl_records_draft) | [`nhl_records_draft`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_draft.html) |
| [`nhl_records_draft_lottery_odds`](reference/nhl_records/draft#nhl_records_draft_lottery_odds) | [`nhl_records_draft_lottery_odds`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_draft_lottery_odds.html) |
| [`nhl_records_draft_prospect`](reference/nhl_records/draft#nhl_records_draft_prospect) | [`nhl_records_draft_prospect`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_draft_prospect.html) |
| [`nhl_records_franchise_detail`](reference/nhl_records/franchise#nhl_records_franchise_detail) | [`nhl_records_franchise_detail`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_franchise_detail.html) |
| [`nhl_records_franchise_playoff_appearances`](reference/nhl_records/franchise#nhl_records_franchise_playoff_appearances) | [`nhl_records_franchise_playoff_appearances`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_franchise_playoff_appearances.html) |
| [`nhl_records_franchise_season_results`](reference/nhl_records/franchise#nhl_records_franchise_season_results) | [`nhl_records_franchise_season_results`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_franchise_season_results.html) |
| [`nhl_records_franchise_team_totals`](reference/nhl_records/franchise#nhl_records_franchise_team_totals) | [`nhl_records_franchise_team_totals`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_franchise_team_totals.html) |
| [`nhl_records_franchise_totals`](reference/nhl_records/franchise#nhl_records_franchise_totals) | [`nhl_records_franchise_totals`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_franchise_totals.html) |
| [`nhl_records_franchises`](reference/nhl_records/franchise#nhl_records_franchises) | [`nhl_records_franchise`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_franchise.html) |
| [`nhl_records_goalie_career_stats`](reference/nhl_records/goalie#nhl_records_goalie_career_stats) | [`nhl_records_goalie_career_stats`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_goalie_career_stats.html) |
| [`nhl_records_goalie_season_stats`](reference/nhl_records/goalie#nhl_records_goalie_season_stats) | [`nhl_records_goalie_season_stats`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_goalie_season_stats.html) |
| [`nhl_records_goalie_shutout_streak`](reference/nhl_records/goalie#nhl_records_goalie_shutout_streak) | [`nhl_records_goalie_shutout_streak`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_goalie_shutout_streak.html) |
| [`nhl_records_hof_players`](reference/nhl_records/other#nhl_records_hof_players) | [`nhl_records_hof_players`](https://fastRhockey.sportsdataverse.org/reference/nhl_records_hof_players.html) |
| [`nhl_right_rail`](reference/nhl_api_web/other#nhl_right_rail) | [`nhl_gamecenter_right_rail`](https://fastRhockey.sportsdataverse.org/reference/nhl_gamecenter_right_rail.html) |
| [`nhl_roster`](reference/nhl_api_web/other#nhl_roster) | [`nhl_teams_roster`](https://fastRhockey.sportsdataverse.org/reference/nhl_teams_roster.html) |
| [`nhl_roster_season`](reference/nhl_api_web/other#nhl_roster_season) | [`nhl_roster_season`](https://fastRhockey.sportsdataverse.org/reference/nhl_roster_season.html) |
| [`nhl_schedule_calendar`](reference/nhl_api_web/other#nhl_schedule_calendar) | [`nhl_schedule_calendar`](https://fastRhockey.sportsdataverse.org/reference/nhl_schedule_calendar.html) |
| [`nhl_score`](reference/nhl_api_web/other#nhl_score) | [`nhl_scores`](https://fastRhockey.sportsdataverse.org/reference/nhl_scores.html) |
| [`nhl_scoreboard`](reference/additional/nhl-web-api#nhl_scoreboard) | [`nhl_scoreboard`](https://fastRhockey.sportsdataverse.org/reference/nhl_scoreboard.html) |
| [`nhl_skater_leaders`](reference/nhl_api_web/other#nhl_skater_leaders) | [`nhl_skater_stats_leaders`](https://fastRhockey.sportsdataverse.org/reference/nhl_skater_stats_leaders.html) |
| [`nhl_smartlinks`](reference/nhl_api_web/other#nhl_smartlinks) | [`nhl_smartlinks`](https://fastRhockey.sportsdataverse.org/reference/nhl_smartlinks.html) |
| [`nhl_standings`](reference/nhl_api_web/other#nhl_standings) | [`nhl_standings`](https://fastRhockey.sportsdataverse.org/reference/nhl_standings.html) |
| [`nhl_standings_season`](reference/nhl_api_web/other#nhl_standings_season) | [`nhl_standings_season`](https://fastRhockey.sportsdataverse.org/reference/nhl_standings_season.html) |
| [`nhl_stats_rest_config`](reference/nhl_stats_rest#nhl_stats_rest_config) | [`nhl_stats_config`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_config.html) |
| [`nhl_stats_rest_content_module`](reference/nhl_stats_rest#nhl_stats_rest_content_module) | [`nhl_stats_content_module`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_content_module.html) |
| [`nhl_stats_rest_country`](reference/nhl_stats_rest#nhl_stats_rest_country) | [`nhl_stats_country`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_country.html) |
| [`nhl_stats_rest_draft`](reference/nhl_stats_rest#nhl_stats_rest_draft) | [`nhl_stats_draft`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_draft.html) |
| [`nhl_stats_rest_franchise`](reference/nhl_stats_rest#nhl_stats_rest_franchise) | [`nhl_stats_franchise`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_franchise.html) |
| [`nhl_stats_rest_game`](reference/nhl_stats_rest#nhl_stats_rest_game) | [`nhl_stats_game_listing`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_game_listing.html) |
| [`nhl_stats_rest_glossary`](reference/nhl_stats_rest#nhl_stats_rest_glossary) | [`nhl_stats_glossary`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_glossary.html) |
| [`nhl_stats_rest_goalie_report`](reference/nhl_stats_rest#nhl_stats_rest_goalie_report) | [`nhl_stats_goalies`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_goalies.html) |
| [`nhl_stats_rest_leaders_goalies`](reference/nhl_stats_rest#nhl_stats_rest_leaders_goalies) | [`nhl_stats_goalie_leaders`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_goalie_leaders.html) |
| [`nhl_stats_rest_leaders_skaters`](reference/nhl_stats_rest#nhl_stats_rest_leaders_skaters) | [`nhl_stats_skater_leaders`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_skater_leaders.html) |
| [`nhl_stats_rest_milestones_goalies`](reference/nhl_stats_rest#nhl_stats_rest_milestones_goalies) | [`nhl_stats_goalie_milestones`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_goalie_milestones.html) |
| [`nhl_stats_rest_milestones_skaters`](reference/nhl_stats_rest#nhl_stats_rest_milestones_skaters) | [`nhl_stats_skater_milestones`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_skater_milestones.html) |
| [`nhl_stats_rest_ping`](reference/nhl_stats_rest#nhl_stats_rest_ping) | [`nhl_stats_ping`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_ping.html) |
| [`nhl_stats_rest_players`](reference/nhl_stats_rest#nhl_stats_rest_players) | [`nhl_stats_players`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_players.html) |
| [`nhl_stats_rest_season`](reference/nhl_stats_rest#nhl_stats_rest_season) | [`nhl_stats_seasons`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_seasons.html) |
| [`nhl_stats_rest_skater_report`](reference/nhl_stats_rest#nhl_stats_rest_skater_report) | [`nhl_stats_skaters`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_skaters.html) |
| [`nhl_stats_rest_team`](reference/nhl_stats_rest#nhl_stats_rest_team) | [`nhl_stats_team_listing`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_team_listing.html) |
| [`nhl_stats_rest_team_by_id`](reference/nhl_stats_rest#nhl_stats_rest_team_by_id) | [`nhl_stats_team_listing`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_team_listing.html) |
| [`nhl_stats_rest_team_report`](reference/nhl_stats_rest#nhl_stats_rest_team_report) | [`nhl_stats_teams`](https://fastRhockey.sportsdataverse.org/reference/nhl_stats_teams.html) |
| [`nhl_team_prospects`](reference/nhl_api_web/other#nhl_team_prospects) | [`nhl_team_prospects`](https://fastRhockey.sportsdataverse.org/reference/nhl_team_prospects.html) |
| [`nhl_teams`](reference/additional/sportsdataverse-data-releases#nhl_teams) | [`nhl_teams`](https://fastRhockey.sportsdataverse.org/reference/nhl_teams.html) |
| [`nhl_tv_schedule`](reference/nhl_api_web/other#nhl_tv_schedule) | [`nhl_tv_schedule`](https://fastRhockey.sportsdataverse.org/reference/nhl_tv_schedule.html) |
| [`nhl_web_schedule`](reference/nhl_api_web/web#nhl_web_schedule) | [`nhl_schedule`](https://fastRhockey.sportsdataverse.org/reference/nhl_schedule.html) |
| [`nhl_where_to_watch`](reference/nhl_api_web/other#nhl_where_to_watch) | [`nhl_where_to_watch`](https://fastRhockey.sportsdataverse.org/reference/nhl_where_to_watch.html) |
| [`nhl_xg`](reference/additional/models-and-calculators-3#nhl_xg) | [`helper_nhl_calculate_xg`](https://fastRhockey.sportsdataverse.org/reference/helper_nhl_calculate_xg.html) |
