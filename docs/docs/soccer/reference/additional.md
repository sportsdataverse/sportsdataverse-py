---
title: Soccer (all) — additional Python functions
sidebar_label: Additional functions
description: "Soccer (all) — additional Python functions — additional functions in sdv-py, the SportsDataverse Python package."
sidebar_position: 50
---
# Soccer (all) — additional Python functions

Hand-written wrappers, loaders, and helpers in `sportsdataverse.soccer` that are not
generated API-endpoint wrappers (those have their own reference pages).

## kloppy open event data

| Function | Summary |
|---|---|
| [NotFittedError](additional/kloppy-open-event-data.md#NotFittedError) | The grid is all zeros: call `fit` or load a model first. |
| [XThreat](additional/kloppy-open-event-data.md#XThreat) | A fitted Expected Threat grid. |
| [load_xthreat_model](additional/kloppy-open-event-data.md#load_xthreat_model) | The bundled grid fit on StatsBomb open data (see `meta` for competitions, counts and license). |
| [soccer_events_to_frame](additional/kloppy-open-event-data.md#soccer_events_to_frame) | Turn a kloppy dataset (any provider, any file) into a tidy frame. |
| [soccer_match_measures](additional/kloppy-open-event-data.md#soccer_match_measures) | Passing, territory and pressing measures, one row for each team in each match. |
| [soccer_open_dataset](additional/kloppy-open-event-data.md#soccer_open_dataset) | Load one match of a provider's free open event data as a kloppy `EventDataset`. |
| [soccer_open_events](additional/kloppy-open-event-data.md#soccer_open_events) | Load one match of a provider's free open event data as a tidy frame. |
| [soccer_pass_network](additional/kloppy-open-event-data.md#soccer_pass_network) | Who passed to whom, and where each player passed and received. |
| [soccer_progressive_actions](additional/kloppy-open-event-data.md#soccer_progressive_actions) | Flag the passes and carries that move the ball well towards goal. |
| [soccer_spadl](additional/kloppy-open-event-data.md#soccer_spadl) | Convert a kloppy event dataset to SPADL actions on the 105 x 68 pitch. |
| [soccer_xthreat_rate](additional/kloppy-open-event-data.md#soccer_xthreat_rate) | Append `xt_value` (Expected Threat added by each successful pass, dribble or cross) to a SPADL frame. |
| [soccer_xthreat_timeline](additional/kloppy-open-event-data.md#soccer_xthreat_timeline) | Expected Threat each team created through the match, in slices of `minutes`. |

## Wyscout open event data

| Function | Summary |
|---|---|
| [soccer_wyscout_minutes](additional/wyscout-open-event-data.md#soccer_wyscout_minutes) | Minutes each player played in the open Wyscout matches, stoppage time included. |
| [soccer_wyscout_spadl](additional/wyscout-open-event-data.md#soccer_wyscout_spadl) | Convert the open Wyscout events of one or more matches to SPADL actions. |

## reep football id register

| Function | Summary |
|---|---|
| [soccer_espn_reep_team_crosswalk](additional/reep-football-id-register.md#soccer_espn_reep_team_crosswalk) | ESPN soccer team id -> reep team id, with reep's ids for the same club at about 20 providers. |

## Transfermarkt dataset (CC0)

| Function | Summary |
|---|---|
| [load_soccer_transfermarkt_clubs](additional/transfermarkt-dataset-cc0.md#load_soccer_transfermarkt_clubs) | Load the CC0 Transfermarkt clubs table: one row per club of the first-tier leagues the dataset covers. |
| [load_soccer_transfermarkt_competitions](additional/transfermarkt-dataset-cc0.md#load_soccer_transfermarkt_competitions) | Load the CC0 Transfermarkt competitions table: the leagues and cups the dataset covers. |
| [load_soccer_transfermarkt_player_valuations](additional/transfermarkt-dataset-cc0.md#load_soccer_transfermarkt_player_valuations) | Load the CC0 Transfermarkt market-value history: one row per player and valuation date. |
| [load_soccer_transfermarkt_players](additional/transfermarkt-dataset-cc0.md#load_soccer_transfermarkt_players) | Load the CC0 Transfermarkt players table: one row per player, with current club and market value. |
| [load_soccer_transfermarkt_transfers](additional/transfermarkt-dataset-cc0.md#load_soccer_transfermarkt_transfers) | Load the CC0 Transfermarkt transfers table: one row per player move between clubs, with its fee. |
| [soccer_espn_transfermarkt_player_crosswalk](additional/transfermarkt-dataset-cc0.md#soccer_espn_transfermarkt_player_crosswalk) | ESPN soccer athlete id -> Transfermarkt `player_id`, for the first-tier leagues' current ESPN rosters. |
| [soccer_espn_transfermarkt_team_crosswalk](additional/transfermarkt-dataset-cc0.md#soccer_espn_transfermarkt_team_crosswalk) | ESPN soccer team id -> Transfermarkt `club_id`, for the leagues of the ESPN <-> reep crosswalk. |

## International soccer results (CC0)

| Function | Summary |
|---|---|
| [load_soccer_international_former_names](additional/international-soccer-results-cc0.md#load_soccer_international_former_names) | Load the earlier names of national teams that the other files list under their current name. |
| [load_soccer_international_goalscorers](additional/international-soccer-results-cc0.md#load_soccer_international_goalscorers) | Load goals scored in men's internationals since 1916, one row per goal. |
| [load_soccer_international_results](additional/international-soccer-results-cc0.md#load_soccer_international_results) | Load every men's full international since 1872, one row per match. |
| [load_soccer_international_shootouts](additional/international-soccer-results-cc0.md#load_soccer_international_shootouts) | Load the penalty shootouts of men's internationals since 1967, one row per shootout. |

## Football Charts open dataset (CC BY 4.0)

| Function | Summary |
|---|---|
| [load_soccer_football_charts_matches](additional/football-charts-open-dataset-cc-by-4-0.md#load_soccer_football_charts_matches) | Load full-time and half-time scores and goal minutes for 92 leagues, one row per match. |

## Analytics

| Function | Summary |
|---|---|
| [SoccerVAEP](additional/analytics.md#SoccerVAEP) | Value every action by how much it changes the chance to score and to concede in the next ten actions. |
| [soccer_atomic_spadl](additional/analytics.md#soccer_atomic_spadl) | Split SPADL actions into atomic actions, which have a place and a direction but no result. |
| [soccer_game_story](additional/analytics.md#soccer_game_story) | How the winner won it, for one or many soccer matches: edges in goals, the moment, halves, runs, performers. |
| [soccer_player_rating](additional/analytics.md#soccer_player_rating) | Add up what each player's actions were worth, per 90 minutes. |
| [soccer_team_xg](additional/analytics.md#soccer_team_xg) | Estimate each team's expected goals from its box score. |
