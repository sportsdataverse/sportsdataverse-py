---
title: "NBA dataset loaders — Team"
sidebar_label: "Team"
sidebar_position: 10
description: "NBA dataset loaders — Team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Team

## load_nba_team_boxscore

Release: [espn_nba_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_team_boxscores/team_box_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/team_box.md)
### Returns {#load_nba_team_boxscore-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int32 | Unique game identifier. |
| `season` | Int32 | Season year. |
| `season_type` | Int32 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `game_date_time` | Datetime(time_unit='us', time_zone='America/New_York') | Game start date/time (ISO 8601). |
| `team_id` | Int32 | Unique team identifier. |
| `team_uid` | String | ESPN universal team identifier (UID format 's:40~l:...~t:...'). |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_location` | String | Team city or location string. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name (e.g. 'Aces'). |
| `team_color` | String | Team primary color (hex without leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex without leading '#'). |
| `team_logo` | String | Team logo image URL. |
| `team_home_away` | String | Whether the row's team was "home" or "away". |
| `team_score` | Int32 | Team's score / final score. |
| `team_winner` | Boolean | TRUE if the team won this game. |
| `assists` | Int32 | Total assists. |
| `blocks` | Int32 | Total blocks. |
| `defensive_rebounds` | Int32 | Defensive rebounds. |
| `fast_break_points` | String | Fast-break points scored. |
| `field_goal_pct` | Float64 | Field goal percentage (0-1). |
| `field_goals_made` | Int32 | Field goals made (2-pt + 3-pt). |
| `field_goals_attempted` | Int32 | Field goal attempts (2-pt + 3-pt). |
| `flagrant_fouls` | Int32 | Total flagrant fouls. |
| `fouls` | Int32 | Personal fouls. |
| `free_throw_pct` | Float64 | Free throw percentage (0-1). |
| `free_throws_made` | Int32 | Free throws made. |
| `free_throws_attempted` | Int32 | Free throw attempts. |
| `largest_lead` | String | Largest lead during the game. |
| `offensive_rebounds` | Int32 | Offensive rebounds. |
| `points_in_paint` | String | Points scored in the paint. |
| `steals` | Int32 | Total steals. |
| `team_turnovers` | Int32 | Team turnovers (turnovers credited to the team rather than a player). |
| `technical_fouls` | Int32 | Total technical fouls. |
| `three_point_field_goal_pct` | Float64 | Three-point field goal percentage (0-1). |
| `three_point_field_goals_made` | Int32 | Three-point field goals made. |
| `three_point_field_goals_attempted` | Int32 | Three-point field goal attempts. |
| `total_rebounds` | Int32 | Offensive plus defensive rebounds. |
| `total_technical_fouls` | Int32 | Total technical fouls (player + team). |
| `total_turnovers` | Int32 | Total turnovers (player + team). |
| `turnover_points` | String | Points scored off the opponent's turnovers. |
| `turnovers` | Int32 | Total turnovers. |
| `opponent_team_id` | Int32 | Unique identifier for the opponent team. |
| `opponent_team_uid` | String | ESPN universal id string of the opponent. |
| `opponent_team_slug` | String | URL slug of the opponent. |
| `opponent_team_location` | String | Opponent team city / location. |
| `opponent_team_name` | String | Opponent team display name. |
| `opponent_team_abbreviation` | String | Opponent team abbreviation. |
| `opponent_team_display_name` | String | Opponent team full display name. |
| `opponent_team_short_display_name` | String | Short name of the opponent. |
| `opponent_team_color` | String | Opponent team primary color (hex). |
| `opponent_team_alternate_color` | String | Opponent team alternate color (hex). |
| `opponent_team_logo` | String | Opponent team logo URL. |
| `opponent_team_score` | Int32 | Opponent team's score. |
| `lead_changes` | String | Times the lead changed hands in the game. |
| `lead_percentage` | String | Percentage of the game the team held the lead, from ESPN's team box score stats. |
| `sc_poss` | Int64 | Possessions with an offensive rebound. |
| `sc_fga` | Int64 | Second-chance field-goal attempts: the offense's attempts after its first offensive rebound of the possession (a missed end-of-period heave left out, as the box leaves it out). |
| `sc_fgm` | Int64 | Second-chance field goals made. |
| `sc_fg3a` | Int64 | Second-chance three-point attempts. |
| `sc_fg3m` | Int64 | Second-chance threes made. |
| `sc_fta` | Int64 | Second-chance free-throw attempts (the offense's technical free throws in the window included). |
| `sc_ftm` | Int64 | Second-chance free throws made. |
| `sc_fg_pts` | Int64 | Second-chance field-goal points: 2 * sc_fgm + sc_fg3m. |
| `sc_ft_pts` | Int64 | Second-chance free-throw points: sc_ftm. |
| `sc_pts` | Int64 | Second-chance points from the running score: the rise of the offense's highest score so far on each play after its first offensive rebound, to the end of the possession. The game story's second_chance_points. |
| `sc_ast` | Int64 | Assisted second-chance field goals: makes whose play text credits an assist and names the passer. |
| `sc_pts_unattributed` | Int64 | sc_pts - sc_fg_pts - sc_ft_pts: 0 unless the feed's running score and its plays disagree (a stale or corrected score row). |
| `sc_fg_pct` | Float64 | sc_fgm / sc_fga; null without an attempt. |
| `sc_fg3_pct` | Float64 | sc_fg3m / sc_fg3a; null without an attempt. |
| `sc_ft_pct` | Float64 | sc_ftm / sc_fta; null without an attempt. |
| `sc_ppp` | Float64 | Second-chance points per second-chance possession, sc_pts / sc_poss; null without one. |
| `opp_sc_poss` | Int64 | The opponent's sc_poss. |
| `opp_sc_fga` | Int64 | The opponent's sc_fga. |
| `opp_sc_fgm` | Int64 | The opponent's sc_fgm. |
| `opp_sc_fg3a` | Int64 | The opponent's sc_fg3a. |
| `opp_sc_fg3m` | Int64 | The opponent's sc_fg3m. |
| `opp_sc_fta` | Int64 | The opponent's sc_fta. |
| `opp_sc_ftm` | Int64 | The opponent's sc_ftm. |
| `opp_sc_fg_pts` | Int64 | The opponent's sc_fg_pts. |
| `opp_sc_ft_pts` | Int64 | The opponent's sc_ft_pts. |
| `opp_sc_pts` | Int64 | The opponent's sc_pts. |
| `opp_sc_ast` | Int64 | The opponent's sc_ast. |
| `opp_sc_fg_pct` | Float64 | The opponent's sc_fg_pct. |
| `opp_sc_ppp` | Float64 | The opponent's sc_ppp. |

```python
load_nba_team_boxscore(seasons=2024)
```

## load_nba_team_season_stats

Release: [espn_nba_team_season_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_season_stats) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_team_season_stats/team_season_stats_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/team_season_stats.md)
### Returns {#load_nba_team_season_stats-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `team_id` | Int32 | Unique team identifier. |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name (e.g. 'Aces'). |
| `team_color` | String | Team primary color (hex without leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex without leading '#'). |
| `team_logo` | String | Team logo image URL. |
| `category` | String | Category label. |
| `stat_label` | String | Short abbreviated label for the team statistic on this row, as ESPN displays it in stat tables (e.g., "RPG", "AST/TO", "GP"). |
| `stat_name` | String | Stat key. |
| `stat_display_name` | String | Stat display name. |
| `stat_description` | String | ESPN's prose definition of the team statistic on this row, for example the average number of assists a team records per turnover. |
| `display_value` | String | Display-formatted value. |
| `value` | Float64 | Numeric or string value field. |

```python
load_nba_team_season_stats(seasons=2025)
```

## load_nba_team_crosswalk

Release: [nba_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_crosswalk) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_crosswalk/nba_team_crosswalk_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/team_crosswalk.md)

:::caution[Coverage]
nba_team_id is Int64, as NBA Stats ships team_id, so the bridge joins without a cast.
:::

### Returns {#load_nba_team_crosswalk-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `espn_team_id` | Int32 | ESPN team id (canonical key). |
| `espn_abbreviation` | String | ESPN abbreviation. |
| `espn_display_name` | String | ESPN display name (school + mascot). |
| `espn_short_name` | String | ESPN short name. |
| `espn_location` | String | ESPN school/location only. |
| `espn_mascot` | String | ESPN mascot/nickname. |
| `nba_team_id` | Int64 | NBA Stats team id side of the ESPN-to-NBA team crosswalk. |
| `nba_team_abbreviation` | String | Team abbreviation as listed by the NBA Stats API. |
| `nba_team_name` | String | Full NBA team name from the NBA Stats API, city followed by nickname (e.g. 'Boston Celtics'). |
| `nba_team_city` | String | Team city as listed by the NBA Stats API. |
| `nba_team_slug` | String | URL-friendly slug for the team's name on NBA Stats. |
| `nba_conference` | String | Team's conference as listed by the NBA Stats API. |
| `nba_division` | String | Team's division as listed by the NBA Stats API. |
| `fox_team_id` | String | Fox Bifrost team id (NA if unmatched). |
| `fox_team_name` | String | Fox team name (NA if unmatched). |
| `yahoo_team_id` | String | Yahoo Sports team id, nba.t.<espn_team_id> (Yahoo's NBA ids equal ESPN's), from the 2014 season on; null for earlier seasons. |
| `yahoo_team_abbreviation` | String | Yahoo abbreviation (NA placeholder). |
| `yahoo_team_name` | String | Yahoo team name (NA placeholder). |
| `match_method` | String | Combination of matched sources, e.g. "fox+bart" / "fox_only" / "bart_only" / "espn_only". |
| `match_confidence` | Float64 | Jaro-Winkler score or 1 for exact (NA if none). |

```python
load_nba_team_crosswalk(seasons=2026)
```

## load_nba_team_power_index

Release: [espn_nba_team_power_index](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_power_index) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_team_power_index/team_power_index_{season}.parquet`

:::caution[Coverage]
ESPN's Basketball Power Index table, one row per team and read date (as_of_date): the rating, its offense and defense parts, projected record, playoff odds and draft slot. Season is the ending year, so 2025 is 2024-25. ESPN has no usable 2021 table, so that season is not published. Don't read 2017 to 2020 (all computed in October 2020) and later seasons as one series: 2018 to 2020 follow opponent-adjusted regular-season results almost exactly (correlation 0.99), 2022 on less closely (0.84 to 0.97). Seasons to 2026 were read once; from 2027 a row per team is added every day, so keep the last as_of_date for the newest table. last_updated says when ESPN computed it.
:::

### Returns {#load_nba_team_power_index-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | UTC date the table was read from ESPN. The current season has one read a day; a season finished before daily reads began has one. Use `last_updated` for the age of the ratings. |
| `league` | String | League of the table, always `nba` here. |
| `season` | Int64 | Season, named by the year it ends (2024 is 2023-24). |
| `last_updated` | Datetime(time_unit='us', time_zone='UTC') | UTC time ESPN stamps on the table. It can predate the rest of the row: NFL 2022 and NBA 2022 say December 2022 beside a full-season record. |
| `team_id` | Int64 | ESPN team identifier, the same id as the league's ESPN schedule and roster loaders. |
| `team_uid` | String | ESPN composite unique identifier for the team, combining the sport, league and team ids. |
| `team_abbreviation` | String | ESPN's team abbreviation. |
| `team_display_name` | String | Full team name including location. |
| `team_short_display_name` | String | Shortened team name ESPN uses where space is tight. |
| `team_nickname` | String | Always null: ESPN sends no nickname for NBA teams in this table. |
| `bpi` | Float64 | Basketball Power Index: expected point margin against an average opponent on a neutral court. |
| `bpirank` | Float64 | Rank by `bpi` among the 30 teams, 1 the strongest. Null for 2017 to 2020, when ESPN's number is not a rank. |
| `bpioffense` | Float64 | Offensive part of `bpi`, in points; the two parts add up to `bpi`. |
| `bpidefense` | Float64 | Defensive part of `bpi`, in points, where a higher value is a better defense. |
| `playoffbpi` | Float64 | Average BPI over the playoffs, counting past, scheduled and possible later playoff games. Null before 2022. |
| `offtalent` | Float64 | Player-based part of offensive BPI, from ESPN's RPM. Filled for 2022 only. |
| `deftalent` | Float64 | Player-based part of defensive BPI, from ESPN's RPM. Filled for 2022 only. |
| `numwins` | Float64 | Wins in the team's record, playoffs included from 2022 on. |
| `numlosses` | Float64 | Losses in the team's record, playoffs included from 2022 on. |
| `projectedw` | Float64 | Projected overall wins: results to date plus BPI projections of the games left. |
| `projectedl` | Float64 | Projected overall losses: results to date plus BPI projections of the games left. |
| `probwindiv` | Float64 | Chance to win the division, as a percentage. |
| `probmakeplayoffs` | Float64 | Chance to make the playoffs, as a percentage. |
| `top6seed` | Float64 | Chance of a top 6 playoff seed, as a percentage. Null before 2022. |
| `playinchance` | Float64 | Chance of being in a Play-In game, as a percentage. Null before 2022. |
| `playoffseed` | Float64 | Projected playoff seed. Null before 2022. |
| `projdraftslot` | Float64 | Projected draft slot of the team's own pick. |
| `probno1draftpick` | Float64 | Chance of the first overall draft pick after all pick trades and swaps, as a percentage. |
| `playoffbpi_playoffs` | Float64 | `playoffbpi` as ESPN repeats it in its playoffs block. |
| `playoffoff` | Float64 | Offensive part of the playoff BPI, in points. Null before 2022. |
| `playoffdef` | Float64 | Defensive part of the playoff BPI, in points, where a higher value is a better defense. Null before 2022. |
| `probmakeplayoffs_playoffs` | Float64 | `probmakeplayoffs` as ESPN repeats it in its playoffs block. |
| `probmakeconfsemi` | Float64 | Chance to reach the conference semifinals, as a percentage. |
| `probmakeconfchamp` | Float64 | Chance to reach the conference finals, as a percentage. |
| `probmaketitlegame` | Float64 | Chance to reach the NBA Finals, as a percentage. |
| `probwintitle` | Float64 | Chance to win the NBA Finals, as a percentage. |

```python
load_nba_team_power_index(seasons=2025)
```

## load_nba_team_group_seasons

Release: [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_team_group_seasons_{season}.parquet`

:::caution[Coverage]
One row per team per season: the SDV subdivision, conference and division group ids the team belonged to that season (null where a level does not apply), the team name as of that season, where the membership came from, and whether a second source agreed (null when only one source covers the season). team_id is a string: the ESPN team id; team_id_source names the id space. season is the ENDING year (2025 = the 2024-25 season); seasons 1971-2027.
:::

### Returns {#load_nba_team_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nba"); the prefix of every group_id in it. |
| `season` | Int32 | Season of the membership (ENDING year: 2025 = the 2024-25 season). |
| `team_id` | String | Team id as a string: the ESPN team id where ESPN covers the team, otherwise the league's own id; team_id_source says which. |
| `team_id_source` | String | Id space of team_id (in this table: espn). |
| `team_name` | String | Team name as of that season, not today's. |
| `subdivision_id` | String | SDV group_id of the team's subdivision that season (e.g. FBS / FCS, Division I); null where the league has no subdivision level. |
| `conference_id` | String | SDV group_id of the team's conference that season; null where the team had no conference (an independent, or a season played without conferences). |
| `division_id` | String | SDV group_id of the team's division that season; null where the level does not apply. |
| `source` | String | Source the membership was taken from -- the most reliable per-season source for that era. |
| `sources_agree` | Boolean | Whether a second source agreed on the membership; null when only one source covers the season. |
| `notes` | String | Builder notes on the team-season, such as a source disagreement or which of several listed memberships was kept. |

```python
load_nba_team_group_seasons(seasons=2024)
```

## load_nba_team_aliases

Release: [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_team_aliases.parquet`

:::caution[Coverage]
One season-less file: every id and name another source (cbs, fox, nba_stats, yahoo) uses for a team, keyed on the ESPN team id (team_id, a string; team_id_source = espn), with the seasons the source shows it on that team (valid_from / valid_to, inclusive; both null for an undated curated map). id_kind says whether source_id is the source's id for this sport's team or one id for every sport of a school; a name-only row has a null source_id. A source id means something only within its source (Fox 25 is not ESPN 25), so filter on source before joining on source_id. Seasons are the ENDING year (2025 = the 2024-25 season).
:::

### Returns {#load_nba_team_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nba"). |
| `team_id` | String | ESPN team id the alias points to, as a string (e.g. "150"); the same id as team_id in load_nba_team_group_seasons. Join on it to reach ESPN team data. |
| `team_id_source` | String | Id space of team_id; always "espn" in this table. |
| `source` | String | Provider that uses this id or name (in this table: cbs, fox, nba_stats, yahoo). |
| `source_id` | String | The source's own id for the team (e.g. Fox 25, Yahoo nba.t.1); null for a name-only row. It means something only within its source (Fox 25 is Ohio State, ESPN 25 is California), so filter on source first. |
| `id_kind` | String | "team" when source_id is the source's id for this sport's team, or "school" when it is one id for every sport of a school (the stats.ncaa.org org id, 247Sports institutionKey, On3 orgKey). |
| `name_kind` | String | Kind of label in value: "name" or "abbreviation"; null when the row carries only an id. An id with both a name and an abbreviation is two rows. |
| `value` | String | The source's own spelling of the team name or abbreviation; null when the row carries only an id. |
| `valid_from` | Int32 | First season the source shows this id or name on the team, inclusive (ENDING year: 2025 = the 2024-25 season); null, with valid_to, for an undated curated map. |
| `valid_to` | Int32 | Last season the source shows this id or name on the team, inclusive (ENDING year: 2025 = the 2024-25 season); null, with valid_from, for an undated curated map. A gap in the source splits the window into two rows. |
| `match_method` | String | How the row was tied to the ESPN team: "deterministic" (a formula or shared key, e.g. Yahoo {league}.t.{espn id}; CFBD ids are ESPN ids), "crosswalk" (carried from a published crosswalk leg), "curated" (a cited map), or for a hand-captured team directory row "alias", "exact_name" (normalized name) or "dict" (curated name dictionary). |
| `evidence` | String | The release asset or sportsdataverse/sdv-reference-data file the row came from. |

```python
load_nba_team_aliases()
```
