---
title: "CFB dataset loaders — Team: group–opponent"
sidebar_label: "Team: group–opponent"
sidebar_position: 16
description: "CFB dataset loaders — Team: group–opponent — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# CFB dataset loaders — Team: group–opponent

## load_cfb_team_group_seasons

Release: [cfb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_groups/cfb_team_group_seasons_{season}.parquet`

:::caution[Coverage]
One row per team per season: the SDV subdivision, conference and division group ids the team belonged to that season (null where a level does not apply), the team name as of that season, where the membership came from, and whether a second source agreed (null when only one source covers the season). team_id is a string: the ESPN team id where ESPN covers the team, otherwise the CFBD id; team_id_source names the id space. season is the STARTING year (2025 = the fall 2025 season); seasons 1869-2026. No 1871 asset.
:::

### Returns {#load_cfb_team_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("cfb"); the prefix of every group_id in it. |
| `season` | Int32 | Season of the membership (STARTING year: 2025 = the fall 2025 season). |
| `team_id` | String | Team id as a string: the ESPN team id where ESPN covers the team, otherwise the league's own id; team_id_source says which. |
| `team_id_source` | String | Id space of team_id (in this table: cfbd, espn). |
| `team_name` | String | Team name as of that season, not today's. |
| `subdivision_id` | String | SDV group_id of the team's subdivision that season (e.g. FBS / FCS, Division I); null where the league has no subdivision level. |
| `conference_id` | String | SDV group_id of the team's conference that season; null where the team had no conference (an independent, or a season played without conferences). |
| `division_id` | String | SDV group_id of the team's division that season; null where the level does not apply. |
| `source` | String | Source the membership was taken from -- the most reliable per-season source for that era. |
| `sources_agree` | Boolean | Whether a second source agreed on the membership; null when only one source covers the season. |
| `notes` | String | Builder notes on the team-season, such as a source disagreement or which of several listed memberships was kept. |

```python
load_cfb_team_group_seasons(seasons=2024)
```

## load_cfb_team_aliases

Release: [cfb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_groups/cfb_team_aliases.parquet`

:::caution[Coverage]
One season-less file: every id and name another source (cbs, cfbd, fox, on3, sports247, yahoo) uses for a team, keyed on the ESPN team id (team_id, a string; team_id_source = espn), with the seasons the source shows it on that team (valid_from / valid_to, inclusive; both null for an undated curated map). id_kind says whether source_id is the source's id for this sport's team or one id for every sport of a school; a name-only row has a null source_id. A source id means something only within its source (Fox 25 is not ESPN 25), so filter on source before joining on source_id. Seasons are the STARTING year (2025 = the fall 2025 season).
:::

### Returns {#load_cfb_team_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("cfb"). |
| `team_id` | String | ESPN team id the alias points to, as a string (e.g. "150"); the same id as team_id in load_cfb_team_group_seasons. Join on it to reach ESPN team data. |
| `team_id_source` | String | Id space of team_id; always "espn" in this table. |
| `source` | String | Provider that uses this id or name (in this table: cbs, cfbd, fox, on3, sports247, yahoo). "sports247" is 247Sports. |
| `source_id` | String | The source's own id for the team (e.g. Fox 25, Yahoo nba.t.1); null for a name-only row. It means something only within its source (Fox 25 is Ohio State, ESPN 25 is California), so filter on source first. |
| `id_kind` | String | "team" when source_id is the source's id for this sport's team, or "school" when it is one id for every sport of a school (the stats.ncaa.org org id, 247Sports institutionKey, On3 orgKey). |
| `name_kind` | String | Kind of label in value: "name" or "abbreviation"; null when the row carries only an id. An id with both a name and an abbreviation is two rows. |
| `value` | String | The source's own spelling of the team name or abbreviation; null when the row carries only an id. |
| `valid_from` | Int32 | First season the source shows this id or name on the team, inclusive (STARTING year: 2025 = the fall 2025 season); null, with valid_to, for an undated curated map. |
| `valid_to` | Int32 | Last season the source shows this id or name on the team, inclusive (STARTING year: 2025 = the fall 2025 season); null, with valid_from, for an undated curated map. A gap in the source splits the window into two rows. |
| `match_method` | String | How the row was tied to the ESPN team: "deterministic" (a formula or shared key, e.g. Yahoo {league}.t.{espn id}; CFBD ids are ESPN ids), "crosswalk" (carried from a published crosswalk leg), "curated" (a cited map), or for a hand-captured team directory row "alias", "exact_name" (normalized name) or "dict" (curated name dictionary). |
| `evidence` | String | The release asset or sportsdataverse/sdv-reference-data file the row came from. |

```python
load_cfb_team_aliases()
```

## load_cfb_team_opponent_splits

Release: [cfb_team_opponent_splits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_team_opponent_splits) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_team_opponent_splits/cfb_team_opponent_splits_{season}.parquet`

:::caution[Coverage]
One row per team per game (two rows per game): the team's offensive EPA per play, success rate, pass / rush splits and the final score, projected from cfbfastR-cfb-data's adv_team_gamelog and left-joined to adv_situational on (game_id, team_id) (derived.py). Every game is kept, FCS opponents, bowls and all-star games included; filter season_type or opponent_fbs for narrower views. Published 2004-2026; a season with no asset is skipped. epa_per_play, epa_per_pass and epa_per_rush carry two decimals in the published asset (checked on 2026).
:::

### Returns {#load_cfb_team_opponent_splits-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) of the game. |
| `season_type` | Int64 | ESPN season type of the game: 2 regular season, 3 postseason; 4 is an all-star game (e.g. East-West Shrine), 5 the 2020-21 spring games. |
| `week` | Int64 | ESPN week of the game; the postseason restarts at 1. |
| `game_id` | Int64 | ESPN game id (Int64). |
| `team_id` | Int64 | ESPN team id (Int64) of the team the row describes. |
| `opponent_id` | Int64 | ESPN team id (Int64) of its opponent in the game. |
| `opponent` | String | Opponent's display name (e.g. 'Utah Utes'). |
| `is_home` | Boolean | True when the team was the listed home side (also at a neutral site). |
| `points_for` | Int64 | The team's final score. |
| `points_against` | Int64 | The opponent's final score. |
| `plays` | Int64 | The team's offensive scrimmage plays in the game (adv_team_gamelog.scrimmage_plays), the plays epa_per_play averages over. |
| `epa_per_play` | Float64 | The team's offensive EPA per scrimmage play in the game (adv_team_gamelog.EPA_per_play). |
| `success_rate` | Float64 | The team's offensive EPA success rate in the game, 0-1 (adv_situational.EPA_success_rate); null when the game has no adv_situational row for the team. |
| `pass_plays` | Int64 | The team's offensive pass plays in the game (adv_team_gamelog.passes), the plays epa_per_pass averages over. |
| `rush_plays` | Int64 | The team's offensive rush plays in the game (adv_team_gamelog.rushes), the plays epa_per_rush averages over. |
| `epa_per_pass` | Float64 | The team's offensive EPA per pass play in the game (adv_team_gamelog.EPA_passing_per_play). |
| `epa_per_rush` | Float64 | The team's offensive EPA per rush play in the game (adv_team_gamelog.EPA_rushing_per_play). |
| `success_rate_pass` | Float64 | The team's EPA success rate on pass plays, 0-1 (adv_situational.EPA_success_pass_rate); null when the game has no adv_situational row for the team. |
| `success_rate_rush` | Float64 | The team's EPA success rate on rush plays, 0-1 (adv_situational.EPA_success_rush_rate); null when the game has no adv_situational row for the team. |
| `is_conference_game` | Boolean | ESPN's conferenceCompetition flag (schedule master conference_competition): false for conference title games, bowls and the CFP; null before 2014, when ESPN did not set it. |
| `neutral_site` | Boolean | True when the game was at a neutral site (is_home is then the listed home side). |
| `opponent_fbs` | Boolean | True when the opponent was FBS that season (cfb_teams.is_fbs); null if ESPN lists no such team. |
| `game_date` | Date | Kickoff's calendar day in US/Eastern. |
| `win` | Boolean | points_for > points_against: true for a win, false for a loss; null when the game has no final score or ended tied. |

```python
load_cfb_team_opponent_splits(seasons=2026)
```
