---
title: NHL — NHL EDGE API
sidebar_label: NHL EDGE API
description: "NHL — NHL EDGE API — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 11
toc_max_heading_level: 2
---
# NHL — NHL EDGE API

`sportsdataverse.nhl` — 35 endpoints.

## Cat

| Function | Summary |
|---|---|
| [nhl_edge_cat_skater_detail](nhl_edge/cat.md#nhl_edge_cat_skater_detail) | Pull categorized (cat) EDGE detail stats for a single skater. |
| [nhl_edge_cat_goalie_detail](nhl_edge/cat.md#nhl_edge_cat_goalie_detail) | Pull categorized (cat) EDGE detail stats for a single goalie. |

## Goalie

| Function | Summary |
|---|---|
| [nhl_edge_goalie_detail](nhl_edge/goalie.md#nhl_edge_goalie_detail) | Pull EDGE detail stats for a single goalie. |
| [nhl_edge_goalie_5v5_detail](nhl_edge/goalie.md#nhl_edge_goalie_5v5_detail) | Pull EDGE 5-on-5 detail stats for a single goalie. |
| [nhl_edge_goalie_5v5_top_10](nhl_edge/goalie.md#nhl_edge_goalie_5v5_top_10) | Pull the EDGE top-10 goalies by 5-on-5 metrics. |
| [nhl_edge_goalie_comparison](nhl_edge/goalie.md#nhl_edge_goalie_comparison) | Pull EDGE comparison data for a single goalie. |
| [nhl_edge_goalie_save_percentage_detail](nhl_edge/goalie.md#nhl_edge_goalie_save_percentage_detail) | Pull EDGE save-percentage detail for a single goalie. |
| [nhl_edge_goalie_edge_save_pctg_top_10](nhl_edge/goalie.md#nhl_edge_goalie_edge_save_pctg_top_10) | Pull the EDGE top-10 goalies by save-percentage. |
| [nhl_edge_goalie_shot_location_detail](nhl_edge/goalie.md#nhl_edge_goalie_shot_location_detail) | Pull EDGE shot-location detail for a single goalie. |
| [nhl_edge_goalie_shot_location_top_10](nhl_edge/goalie.md#nhl_edge_goalie_shot_location_top_10) | Pull the EDGE top-10 goalies for a shot-location category. |
| [nhl_edge_goalie_landing](nhl_edge/goalie.md#nhl_edge_goalie_landing) | Pull the EDGE goalie landing page (summary across all goalies). |

## Skater

| Function | Summary |
|---|---|
| [nhl_edge_skater_detail](nhl_edge/skater.md#nhl_edge_skater_detail) | Pull EDGE detail stats for a single skater. |
| [nhl_edge_skater_comparison](nhl_edge/skater.md#nhl_edge_skater_comparison) | Pull EDGE comparison data for a single skater. |
| [nhl_edge_skater_shot_location_detail](nhl_edge/skater.md#nhl_edge_skater_shot_location_detail) | Pull EDGE shot-location detail for a single skater. |
| [nhl_edge_skater_shot_location_top_10](nhl_edge/skater.md#nhl_edge_skater_shot_location_top_10) | Pull the EDGE top-10 skaters for a shot-location category. |
| [nhl_edge_skater_shot_speed_detail](nhl_edge/skater.md#nhl_edge_skater_shot_speed_detail) | Pull EDGE shot-speed detail for a single skater. |
| [nhl_edge_skater_shot_speed_top_10](nhl_edge/skater.md#nhl_edge_skater_shot_speed_top_10) | Pull the EDGE top-10 skaters by shot speed. |
| [nhl_edge_skater_skating_distance_detail](nhl_edge/skater.md#nhl_edge_skater_skating_distance_detail) | Pull EDGE skating-distance detail for a single skater. |
| [nhl_edge_skater_skating_speed_detail](nhl_edge/skater.md#nhl_edge_skater_skating_speed_detail) | Pull EDGE skating-speed detail for a single skater. |
| [nhl_edge_skater_speed_top_10](nhl_edge/skater.md#nhl_edge_skater_speed_top_10) | Pull the EDGE top-10 skaters by skating speed. |
| [nhl_edge_skater_distance_top_10](nhl_edge/skater-2.md#nhl_edge_skater_distance_top_10) | Pull the EDGE top-10 skaters by skating distance. |
| [nhl_edge_skater_zone_time](nhl_edge/skater-2.md#nhl_edge_skater_zone_time) | Pull EDGE zone-time detail for a single skater. |
| [nhl_edge_skater_zone_time_top_10](nhl_edge/skater-2.md#nhl_edge_skater_zone_time_top_10) | Pull the EDGE top-10 skaters by zone time. |
| [nhl_edge_skater_landing](nhl_edge/skater-2.md#nhl_edge_skater_landing) | Pull the EDGE skater landing page (summary across all skaters). |

## Team

| Function | Summary |
|---|---|
| [nhl_edge_team_detail](nhl_edge/team.md#nhl_edge_team_detail) | Pull EDGE detail stats for a single team. |
| [nhl_edge_team_landing](nhl_edge/team.md#nhl_edge_team_landing) | Pull the EDGE team landing page (summary across all teams). |
| [nhl_edge_team_shot_location_detail](nhl_edge/team.md#nhl_edge_team_shot_location_detail) | Pull EDGE shot-location detail for a single team. |
| [nhl_edge_team_shot_location_top_10](nhl_edge/team.md#nhl_edge_team_shot_location_top_10) | Pull the EDGE top-10 teams for a shot-location category. |
| [nhl_edge_team_shot_speed_detail](nhl_edge/team.md#nhl_edge_team_shot_speed_detail) | Pull EDGE shot-speed detail for a single team. |
| [nhl_edge_team_skating_distance_detail](nhl_edge/team.md#nhl_edge_team_skating_distance_detail) | Pull EDGE skating-distance detail for a single team. |
| [nhl_edge_team_skating_distance_top_10](nhl_edge/team.md#nhl_edge_team_skating_distance_top_10) | Pull the EDGE top-10 teams by skating distance. |
| [nhl_edge_team_skating_speed_detail](nhl_edge/team.md#nhl_edge_team_skating_speed_detail) | Pull EDGE skating-speed detail for a single team. |
| [nhl_edge_team_skating_speed_top_10](nhl_edge/team.md#nhl_edge_team_skating_speed_top_10) | Pull the EDGE top-10 teams by skating speed. |
| [nhl_edge_team_zone_time_details](nhl_edge/team.md#nhl_edge_team_zone_time_details) | Pull EDGE zone-time details for a single team. |
| [nhl_edge_team_zone_time_top_10](nhl_edge/team.md#nhl_edge_team_zone_time_top_10) | Pull the EDGE top-10 teams by zone time. |
