---
title: "NHL dataset loaders — Team"
sidebar_label: "Team"
sidebar_position: 4
description: "NHL dataset loaders — Team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NHL dataset loaders — Team

## load_nhl_team_boxscore

Release: [nhl_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_team_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_team_boxscores/team_box_{season}.parquet`
### Returns {#load_nhl_team_boxscore-returns}

| col_name | type | description |
|---|---|---|
| `home_away` | String | Home or away indicator. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbrev` | String | Team abbreviation. |
| `team_name` | String | Team name. |
| `goals` | Int64 | Goals scored. |
| `shots_on_goal` | Int64 | Shots that were saved or scored. |
| `pim` | Int64 | Penalty minutes. |
| `hits` | Int64 | Hits. |
| `blocked_shots` | Int64 | Opponents' shot attempts blocked by the team. |
| `giveaways` | Int64 | Giveaways. |
| `takeaways` | Int64 | Takeaways. |
| `power_play_goals` | Int64 | Goals scored on the power play. |
| `faceoff_win_pctg` | Float64 | Faceoff win percentage. |
| `saves` | Int64 | Saves made. |
| `save_pctg` | Float64 | Save percentage. |
| `goals_against` | Int64 | Goals against. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season year (echoed from arg). |
| `game_date` | String | Game date. |

```python
load_nhl_team_boxscore(seasons=2024)
```

## load_nhl_team_boxscores

Release: [nhl_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_team_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_team_boxscores/team_box_{season}.parquet`
### Returns {#load_nhl_team_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `home_away` | String | Home or away indicator. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbrev` | String | Team abbreviation. |
| `team_name` | String | Team name. |
| `goals` | Int64 | Goals scored. |
| `shots_on_goal` | Int64 | Shots that were saved or scored. |
| `pim` | Int64 | Penalty minutes. |
| `hits` | Int64 | Hits. |
| `blocked_shots` | Int64 | Opponents' shot attempts blocked by the team. |
| `giveaways` | Int64 | Giveaways. |
| `takeaways` | Int64 | Takeaways. |
| `power_play_goals` | Int64 | Goals scored on the power play. |
| `faceoff_win_pctg` | Float64 | Faceoff win percentage. |
| `saves` | Int64 | Saves made. |
| `save_pctg` | Float64 | Save percentage. |
| `goals_against` | Int64 | Goals against. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season year (echoed from arg). |
| `game_date` | String | Game date. |

```python
load_nhl_team_boxscores(seasons=2010)
```

## load_nhl_team_group_seasons

Release: [nhl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_groups/nhl_team_group_seasons_{season}.parquet`

:::caution[Coverage]
One row per team per season: the SDV subdivision, conference and division group ids the team belonged to that season (null where a level does not apply), the team name as of that season, where the membership came from, and whether a second source agreed (null when only one source covers the season). team_id is a string: the ESPN team id where ESPN covers the team, otherwise the NHL id; team_id_source names the id space. season is the ENDING year (2025 = the 2024-25 season); seasons 1918-2026. No 2005 asset (the 2004-05 lockout).
:::

### Returns {#load_nhl_team_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nhl"); the prefix of every group_id in it. |
| `season` | Int32 | Season of the membership (ENDING year: 2025 = the 2024-25 season). |
| `team_id` | String | Team id as a string: the ESPN team id where ESPN covers the team, otherwise the league's own id; team_id_source says which. |
| `team_id_source` | String | Id space of team_id (in this table: espn, nhl). |
| `team_name` | String | Team name as of that season, not today's. |
| `subdivision_id` | String | SDV group_id of the team's subdivision that season (e.g. FBS / FCS, Division I); null where the league has no subdivision level. |
| `conference_id` | String | SDV group_id of the team's conference that season; null where the team had no conference (an independent, or a season played without conferences). |
| `division_id` | String | SDV group_id of the team's division that season; null where the level does not apply. |
| `source` | String | Source the membership was taken from -- the most reliable per-season source for that era. |
| `sources_agree` | Boolean | Whether a second source agreed on the membership; null when only one source covers the season. |
| `notes` | String | Builder notes on the team-season, such as a source disagreement or which of several listed memberships was kept. |

```python
load_nhl_team_group_seasons(seasons=2024)
```

## load_nhl_team_aliases

Release: [nhl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_groups/nhl_team_aliases.parquet`

:::caution[Coverage]
One season-less file: every id and name another source (cbs, fox, nhl, yahoo) uses for a team, keyed on the ESPN team id (team_id, a string; team_id_source = espn), with the seasons the source shows it on that team (valid_from / valid_to, inclusive; both null for an undated curated map). id_kind says whether source_id is the source's id for this sport's team or one id for every sport of a school; a name-only row has a null source_id. A source id means something only within its source (Fox 25 is not ESPN 25), so filter on source before joining on source_id. Seasons are the ENDING year (2025 = the 2024-25 season).
:::

### Returns {#load_nhl_team_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nhl"). |
| `team_id` | String | ESPN team id the alias points to, as a string (e.g. "150"); the same id as team_id in load_nhl_team_group_seasons. Join on it to reach ESPN team data. |
| `team_id_source` | String | Id space of team_id; always "espn" in this table. |
| `source` | String | Provider that uses this id or name (in this table: cbs, fox, nhl, yahoo). |
| `source_id` | String | The source's own id for the team (e.g. Fox 25, Yahoo nba.t.1); null for a name-only row. It means something only within its source (Fox 25 is Ohio State, ESPN 25 is California), so filter on source first. |
| `id_kind` | String | "team" when source_id is the source's id for this sport's team, or "school" when it is one id for every sport of a school (the stats.ncaa.org org id, 247Sports institutionKey, On3 orgKey). |
| `name_kind` | String | Kind of label in value: "name" or "abbreviation"; null when the row carries only an id. An id with both a name and an abbreviation is two rows. |
| `value` | String | The source's own spelling of the team name or abbreviation; null when the row carries only an id. |
| `valid_from` | Int32 | First season the source shows this id or name on the team, inclusive (ENDING year: 2025 = the 2024-25 season); null, with valid_to, for an undated curated map. |
| `valid_to` | Int32 | Last season the source shows this id or name on the team, inclusive (ENDING year: 2025 = the 2024-25 season); null, with valid_from, for an undated curated map. A gap in the source splits the window into two rows. |
| `match_method` | String | How the row was tied to the ESPN team: "deterministic" (a formula or shared key, e.g. Yahoo {league}.t.{espn id}; CFBD ids are ESPN ids), "crosswalk" (carried from a published crosswalk leg), "curated" (a cited map), or for a hand-captured team directory row "alias", "exact_name" (normalized name) or "dict" (curated name dictionary). |
| `evidence` | String | The release asset or sportsdataverse/sdv-reference-data file the row came from. |

```python
load_nhl_team_aliases()
```

## load_nhl_team_ratings

Release: [nhl_team_ratings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_team_ratings) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_team_ratings/nhl_team_ratings_{season}.parquet`

:::caution[Coverage]
One row per team and game date: opponent-adjusted expected goals and goals for and against, from the games played before that day, with ranks. Filter to one as_of_date for a table of the league. Built by fastRhockey-nhl-data from the NHL's play-by-play and shift charts. season is the END year, 2010 on.
:::

### Returns {#load_nhl_team_ratings-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `as_of_date` | Date | Date the rating is for (Date): it uses only games played before that day. |
| `team` | String | Team abbreviation. |
| `adj_xgf` | Float64 | Opponent-adjusted, shrunk even-strength expected-goals-for rate of the team. It is the primary offensive rating, where higher is better. |
| `adj_xga` | Float64 | Opponent-adjusted, shrunk even-strength expected-goals-against rate of the team. It is the primary defensive rating, where lower is better. |
| `adj_xg_net` | Float64 | Net opponent-adjusted, shrunk even-strength expected-goals rating of the team, combining the for and against xG rates. Higher is better. |
| `adj_gf` | Float64 | Opponent-adjusted, shrunk even-strength rate of actual goals scored. It is computed alongside the xG rating as a realized-goal sanity check. |
| `adj_ga` | Float64 | Opponent-adjusted, shrunk even-strength rate of actual goals allowed. It is computed alongside the xG rating as a realized-goal sanity check, where lower is better. |
| `games` | Int64 | Regular-season games of the team behind the rating. |
| `off_rank` | Int64 | Ordinal rank of the team's adj_xgf among the rated teams, where 1 is the highest adjusted xG-for rate. Ties get distinct ranks. |
| `def_rank` | Int64 | Ordinal rank of the team's adj_xga among the rated teams, where 1 is the lowest adjusted xG-against rate. Ties get distinct ranks. |
| `net_rank` | Int64 | Ordinal rank of the team's adj_xg_net among the rated teams, where 1 is the best net xG rating. Ties get distinct ranks. |
| `net_z` | Float64 | Z-score of the team's adj_xg_net relative to the mean and standard deviation across the rated teams. It is 0.0 when that spread is zero or undefined. |

```python
load_nhl_team_ratings(seasons=2026)
```
