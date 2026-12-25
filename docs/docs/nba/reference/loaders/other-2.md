---
title: "NBA dataset loaders — Other: playtype–group_aliases"
sidebar_label: "Other: playtype–group_aliases"
sidebar_position: 9
description: "NBA dataset loaders — Other: playtype–group_aliases — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Other: playtype–group_aliases

## load_nba_playtype

Release: [nba_playtype](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_playtype) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_playtype/nba_playtype_{season}.parquet`

:::caution[Coverage]
One row per team per season: opponent-adjusted points per possession by Synergy play type and offensive play-type frequencies. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_playtype-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). Regular season only. |
| `team_id` | Int64 | NBA stats team id. |
| `team_abbreviation` | String | Team abbreviation from the team game log (its latest game that season). |
| `adj_off` | Float64 | Opponent-adjusted offense, points per 100 Synergy-tracked possessions: the sum over play types of off_freq x adj_off_ppp x 100. Higher = better offense. Never null. |
| `adj_def` | Float64 | Opponent-adjusted defense, points allowed per 100 Synergy-tracked defensive possessions, weighted by the team's defensive play-type mix (the seven types with defensive data). Lower = better defense. Never null. |
| `adj_net` | Float64 | adj_off minus adj_def, per 100 Synergy possessions. adj_off covers all 11 play types and adj_def only the 7 with defensive data, so the league mean is positive (+4.8 in 2026): rank teams against each other, not against 0. |
| `adj_off_ppp_Cut` | Float64 | Opponent-adjusted offensive points per possession on cuts (off-ball cuts to the basket): the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Handoff` | Float64 | Opponent-adjusted offensive points per possession on hand-offs: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Isolation` | Float64 | Opponent-adjusted offensive points per possession on isolations: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Misc` | Float64 | Opponent-adjusted offensive points per possession on miscellaneous possessions (Synergy's catch-all): the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_OffRebound` | Float64 | Opponent-adjusted offensive points per possession on offensive-rebound putbacks: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_OffScreen` | Float64 | Opponent-adjusted offensive points per possession on plays coming off an off-ball screen: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_PRBallHandler` | Float64 | Opponent-adjusted offensive points per possession on pick-and-roll ball-handler plays: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_PRRollMan` | Float64 | Opponent-adjusted offensive points per possession on pick-and-roll roll-man plays: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Postup` | Float64 | Opponent-adjusted offensive points per possession on post-ups: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Spotup` | Float64 | Opponent-adjusted offensive points per possession on spot-ups: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Transition` | Float64 | Opponent-adjusted offensive points per possession on transition plays: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_def_ppp_Cut` | Float64 | Opponent-adjusted points allowed per possession on cuts (off-ball cuts to the basket). Always null: Synergy publishes no defensive rows for this play type. |
| `adj_def_ppp_Handoff` | Float64 | Opponent-adjusted points allowed per possession on hand-offs (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_Isolation` | Float64 | Opponent-adjusted points allowed per possession on isolations (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_Misc` | Float64 | Opponent-adjusted points allowed per possession on miscellaneous possessions (Synergy's catch-all). Always null: Synergy publishes no defensive rows for this play type. |
| `adj_def_ppp_OffRebound` | Float64 | Opponent-adjusted points allowed per possession on offensive-rebound putbacks. Always null: Synergy publishes no defensive rows for this play type. |
| `adj_def_ppp_OffScreen` | Float64 | Opponent-adjusted points allowed per possession on plays coming off an off-ball screen (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_PRBallHandler` | Float64 | Opponent-adjusted points allowed per possession on pick-and-roll ball-handler plays (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_PRRollMan` | Float64 | Opponent-adjusted points allowed per possession on pick-and-roll roll-man plays (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_Postup` | Float64 | Opponent-adjusted points allowed per possession on post-ups (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_Spotup` | Float64 | Opponent-adjusted points allowed per possession on spot-ups (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_Transition` | Float64 | Opponent-adjusted points allowed per possession on transition plays. Always null: Synergy publishes no defensive rows for this play type. |
| `off_freq_Cut` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were cuts (off-ball cuts to the basket); the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Handoff` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were hand-offs; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Isolation` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were isolations; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Misc` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were miscellaneous possessions (Synergy's catch-all); the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_OffRebound` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were offensive-rebound putbacks; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_OffScreen` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were plays coming off an off-ball screen; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_PRBallHandler` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were pick-and-roll ball-handler plays; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_PRRollMan` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were pick-and-roll roll-man plays; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Postup` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were post-ups; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Spotup` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were spot-ups; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Transition` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were transition plays; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |

```python
load_nba_playtype(seasons=2026)
```

## load_nba_groups

Release: [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_groups.parquet`

:::caution[Coverage]
One season-less file: one row per group lineage (the league, subdivisions, conferences, divisions) with the first and last season it had members. group_id is SDV's own id (e.g. nba:atlantic) and names a lineage: a rename that keeps continuity keeps the id, a new body gets a new one, and notes records each call. Seasons are the ENDING year (2025 = the 2024-25 season).
:::

### Returns {#load_nba_groups-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nba"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `first_season` | Int32 | First season in which the group had at least one member (ENDING year: 2025 = the 2024-25 season). |
| `last_season` | Int32 | Last season in which the group had at least one member (ENDING year: 2025 = the 2024-25 season). |
| `notes` | String | Builder notes on the group: the lineage decisions behind its group_id and any source caveats. |

```python
load_nba_groups()
```

## load_nba_group_seasons

Release: [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_group_seasons.parquet`

:::caution[Coverage]
One season-less file: one row per group per season it existed, with its name, short name, abbreviation and parent group AS OF that season (never today's label applied to the past) and its member count. season is the ENDING year (2025 = the 2024-25 season).
:::

### Returns {#load_nba_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nba"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `season` | Int32 | Season the row describes (ENDING year: 2025 = the 2024-25 season). |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `name` | String | Full name of the group as of that season -- the label in use then, not today's name. |
| `short_name` | String | Short display name of the group as of that season. |
| `abbreviation` | String | Abbreviation of the group as of that season. |
| `parent_group_id` | String | group_id one level up as of that season (division -> conference -> subdivision -> league); null at the top level or where no higher group applied that season. |
| `n_teams` | Int32 | Number of member teams in the group that season. |

```python
load_nba_group_seasons()
```

## load_nba_group_aliases

Release: [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_group_aliases.parquet`

:::caution[Coverage]
One season-less file: every name, abbreviation, slug and source id that a source (espn, nba_stats, sdv) uses for a group, each with the seasons it is valid for (valid_from / valid_to, inclusive; null = unbounded). Match a source's conference or division label here to reach group_id.
:::

### Returns {#load_nba_group_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nba"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `source` | String | Source that uses this label or id (in this table: espn, nba_stats, sdv); "sdv" marks SDV's own labels. |
| `source_id` | String | The source's own id for the group (ESPN group id, NCAA conf_id, CFBD id, MLB division id) when it has one; null otherwise. |
| `name_kind` | String | Kind of label in value: "name", "short_name", "abbreviation", "slug" or "code". |
| `value` | String | The label exactly as the source writes it; match a source's conference or division label against it to reach group_id. |
| `valid_from` | Int32 | First season the alias is valid for, inclusive (ENDING year: 2025 = the 2024-25 season); null = unbounded. |
| `valid_to` | Int32 | Last season the alias is valid for, inclusive (ENDING year: 2025 = the 2024-25 season); null = unbounded (still in use). |

```python
load_nba_group_aliases()
```
