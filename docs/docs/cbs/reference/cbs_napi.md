---
title: CBS Sports — CBS Sports NAPI (api.cbssports.com/napi)
sidebar_label: CBS Sports NAPI (api.cbssports.com/napi)
description: "CBS Sports — CBS Sports NAPI (api.cbssports.com/napi) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# CBS Sports — CBS Sports NAPI (api.cbssports.com/napi)

`sportsdataverse.providers.cbs` — 82 endpoints.

> **Note:** CBS serves this API only to callers presenting the public `access_token` its web/app JS carries; the runtime sends it automatically (override or clear it with `SDV_PY_CBS_ACCESS_TOKEN`). A rejected or cleared token answers HTTP 401, which raises `AssetFetchError`.

**See also** (this API family):

- [CBS Sports NAPI registry](https://api.cbssports.com/napi/resource/endpoint/registry) — the API's own self-documenting endpoint catalog (data origin)
- [nflfastR](https://www.nflfastr.com) — R sister package; NAPI is cross-sport, this is its NFL counterpart

## Game

| Function | Summary |
|---|---|
| [cbs_game_betting_splits](cbs_napi/game.md#cbs_game_betting_splits) | Get a BettingSplits resource for a particular game. |
| [cbs_game_boxscore](cbs_napi/game.md#cbs_game_boxscore) | Get boxscore resource |
| [cbs_game_content_preview](cbs_napi/game.md#cbs_game_content_preview) | Get content for game preview |
| [cbs_game_content_recap](cbs_napi/game.md#cbs_game_content_recap) | Get content for game recap |
| [cbs_game_content_story](cbs_napi/game.md#cbs_game_content_story) | Get content for game story |
| [cbs_game_featured](cbs_napi/game.md#cbs_game_featured) | Get a FeaturedGame resource. |
| [cbs_game_lineup](cbs_napi/game.md#cbs_game_lineup) | Get a lineup resource for a particular game. |
| [cbs_game_odds](cbs_napi/game.md#cbs_game_odds) | Get an odds resource for a particular game. |
| [cbs_game_odds_hq](cbs_napi/game.md#cbs_game_odds_hq) | Get an HQ odds resource for a particular game. |
| [cbs_game_outcomes](cbs_napi/game.md#cbs_game_outcomes) | Get an odds outcome for a particular game. |
| [cbs_game_probable_players](cbs_napi/game.md#cbs_game_probable_players) | Get a list of players who are probably playing in a particular game. |
| [cbs_game_props](cbs_napi/game.md#cbs_game_props) | Get game props for a game. |
| [cbs_game_rtwp](cbs_napi/game.md#cbs_game_rtwp) | Get a rtwp resource for a particular game. |
| [cbs_game_ruwt_highlights](cbs_napi/game.md#cbs_game_ruwt_highlights) | Get the RUWT highlights resource for a particular game. |
| [cbs_game_scoring_boxscores](cbs_napi/game.md#cbs_game_scoring_boxscores) | Get an scoring box scores resource for a particular game. |
| [cbs_game_scoring_drives](cbs_napi/game.md#cbs_game_scoring_drives) | Get a drives resource for a particular game. |
| [cbs_game_scoring_leaders](cbs_napi/game.md#cbs_game_scoring_leaders) | Get an scoring leaders resource for a particular game. |
| [cbs_game_scoring_player_stats](cbs_napi/game.md#cbs_game_scoring_player_stats) | Get an scoring player stats resource for a particular game. |
| [cbs_game_scoring_plays](cbs_napi/game.md#cbs_game_scoring_plays) | Get an scoring plays resource for a particular game. |
| [cbs_game_scoring_rosters](cbs_napi/game.md#cbs_game_scoring_rosters) | Get an scoring rosters resource for a particular game. |
| [cbs_game_scoring_scoreboard](cbs_napi/game.md#cbs_game_scoring_scoreboard) | Get an scoring scoreboard resource for a particular game. |
| [cbs_game_scoring_scores](cbs_napi/game.md#cbs_game_scoring_scores) | Get an scoring scores resource for a particular game. |
| [cbs_game_scoring_team_stats](cbs_napi/game.md#cbs_game_scoring_team_stats) | Get an scoring team stats resource for a particular game. |
| [cbs_game_scoring_winprob](cbs_napi/game.md#cbs_game_scoring_winprob) | Get an scoring winprob resource for a particular game. |
| [cbs_game_scoring_ytd_player_stats](cbs_napi/game.md#cbs_game_scoring_ytd_player_stats) | Get an scoring YTD player stats resource for a particular game. |
| [cbs_game_scoring_ytd_team_stats](cbs_napi/game.md#cbs_game_scoring_ytd_team_stats) | Get an scoring YTD team stats resource for a particular game. |
| [cbs_game_ticket](cbs_napi/game.md#cbs_game_ticket) | Get a ticket resource for a particular game. |
| [cbs_game_weather](cbs_napi/game.md#cbs_game_weather) | Get a Weather resource for a particular game. |

## Player

| Function | Summary |
|---|---|
| [cbs_player](cbs_napi/player.md#cbs_player) | Get a player resource |
| [cbs_player_combine_data](cbs_napi/player.md#cbs_player_combine_data) | Get draft related info for a particular player. |
| [cbs_player_depth_charts](cbs_napi/player.md#cbs_player_depth_charts) | Get depth charts for a particular player. |
| [cbs_player_draft_info](cbs_napi/player.md#cbs_player_draft_info) | Get draft info for a particular player. |
| [cbs_player_encyclopedia](cbs_napi/player.md#cbs_player_encyclopedia) | Get encyclopedia resource for a particular player. |
| [cbs_player_futures](cbs_napi/player.md#cbs_player_futures) | Get futures for a player. |
| [cbs_player_game_stats](cbs_napi/player.md#cbs_player_game_stats) | Get game stats for a particular player. |
| [cbs_player_hockey_meta](cbs_napi/player.md#cbs_player_hockey_meta) | Get the hockey meta data resource for a particular player. |
| [cbs_player_injuries](cbs_napi/player.md#cbs_player_injuries) | Get injuries for a particular player. |
| [cbs_player_meta_baseball](cbs_napi/player.md#cbs_player_meta_baseball) | Get meta data associated to a particular baseball player. |
| [cbs_player_meta_golf](cbs_napi/player.md#cbs_player_meta_golf) | Get a metadata resource for a particular golf player. |
| [cbs_player_outlook](cbs_napi/player.md#cbs_player_outlook) | Get outlook for a player (context is now) |
| [cbs_player_position_rankings](cbs_napi/player.md#cbs_player_position_rankings) | Get position rankings for a player |
| [cbs_player_rankings](cbs_napi/player.md#cbs_player_rankings) | Get all rankings for a player. |
| [cbs_player_recruit_associations](cbs_napi/player.md#cbs_player_recruit_associations) | Get recruit associations for a particular player. |
| [cbs_player_standings](cbs_napi/player.md#cbs_player_standings) | Get standings for a particular player |
| [cbs_player_stats](cbs_napi/player.md#cbs_player_stats) | Get all statistics for a player. |
| [cbs_player_team_associations](cbs_napi/player.md#cbs_player_team_associations) | Get team associations for a particular player. |
| [cbs_player_transactions](cbs_napi/player.md#cbs_player_transactions) | Get transactions resource for a particular player. |

## Team

| Function | Summary |
|---|---|
| [cbs_team_futures](cbs_napi/team.md#cbs_team_futures) | Get futures for a team. |
| [cbs_team_metadata](cbs_napi/team.md#cbs_team_metadata) | Get a team metadata resource |
| [cbs_team_players](cbs_napi/team.md#cbs_team_players) | Get player resources on a team. |
| [cbs_team_polls](cbs_napi/team.md#cbs_team_polls) | Retrieve team rankings data from our various polls. |
| [cbs_team_rankings](cbs_napi/team.md#cbs_team_rankings) | Get rankings for a team (by season) |
| [cbs_team_rankings_sportsline](cbs_napi/team.md#cbs_team_rankings_sportsline) | Get sportsline rankings for a team |
| [cbs_team_seasons](cbs_napi/team.md#cbs_team_seasons) | Get a list of Season resources associated to a Team. |
| [cbs_team_standings](cbs_napi/team.md#cbs_team_standings) | Get standings for a particular team. |
| [cbs_team_standings_sportsline](cbs_napi/team.md#cbs_team_standings_sportsline) | Get SportsLine standings for a particular team. |
| [cbs_team_stats](cbs_napi/team.md#cbs_team_stats) | Get all statistics for a team. |

## Other

| Function | Summary |
|---|---|
| [cbs_bulk](cbs_napi/other.md#cbs_bulk) | Resolve resources in bulk to save HTTP traffic. |
| [cbs_client_config](cbs_napi/other.md#cbs_client_config) | Get configuration for how a client should access our APIs, or any additional settings they want supplied to them. |
| [cbs_coach_rankings](cbs_napi/other.md#cbs_coach_rankings) | Get rankings resource for a coach. |
| [cbs_coach_team_associations](cbs_napi/other.md#cbs_coach_team_associations) | Get team associations for a particular coach. |
| [cbs_division_subdivisions](cbs_napi/other.md#cbs_division_subdivisions) | Get subdivisions for a division from Atlas. |
| [cbs_endpoint_registry](cbs_napi/other.md#cbs_endpoint_registry) | Get the resource endpoint registry |
| [cbs_event](cbs_napi/other.md#cbs_event) | Get an event resource |
| [cbs_event_entrants](cbs_napi/other.md#cbs_event_entrants) | Get players entered in a particular event. |
| [cbs_event_leaderboard](cbs_napi/other.md#cbs_event_leaderboard) | Get a leaderboard data resource for a particular event. |
| [cbs_event_seasons](cbs_napi/other.md#cbs_event_seasons) | Get seasons associated to a particular event. |
| [cbs_event_venues](cbs_napi/other.md#cbs_event_venues) | Get venues associated to a particular event. |
| [cbs_game](cbs_napi/other.md#cbs_game) | Get a game resource |
| [cbs_golf_event_markets](cbs_napi/other.md#cbs_golf_event_markets) | Get markets for an event. |
| [cbs_golf_player_markets](cbs_napi/other.md#cbs_golf_player_markets) | Get markets for a golfer. |
| [cbs_golfer_results](cbs_napi/other.md#cbs_golfer_results) | Get golfer tournament results resource for a particular player. |
| [cbs_league](cbs_napi/other.md#cbs_league) | Get a league resource |
| [cbs_league_teams](cbs_napi/other.md#cbs_league_teams) | Get team resources on a league with optional vendor overlay |
| [cbs_odds](cbs_napi/other.md#cbs_odds) | Get an odds resource for a particular game. |
| [cbs_recruit_rankings](cbs_napi/other.md#cbs_recruit_rankings) | Get rankings resource for a recruit. |
| [cbs_season](cbs_napi/other.md#cbs_season) | Get a season resource from Atlas. |
| [cbs_season_teams](cbs_napi/other.md#cbs_season_teams) | Get team resources associated to a season |
| [cbs_sport](cbs_napi/other.md#cbs_sport) | Get a sport resource from Atlas. |
| [cbs_sport_leagues](cbs_napi/other.md#cbs_sport_leagues) | Get league resources for a sport. |
| [cbs_venue](cbs_napi/other.md#cbs_venue) | Get a venue resource |
| [cbs_venue_metadata](cbs_napi/other.md#cbs_venue_metadata) | Get a venues metadata resource |
