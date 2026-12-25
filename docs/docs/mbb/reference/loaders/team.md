---
title: "MBB dataset loaders — Team"
sidebar_label: "Team"
sidebar_position: 5
description: "MBB dataset loaders — Team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MBB dataset loaders — Team

## load_mbb_team_boxscore

Release: [espn_mens_college_basketball_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_team_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_team_boxscores/team_box_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-mbb-data/blob/main/docs/datasets/team_box.md)
### Returns {#load_mbb_team_boxscore-returns}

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
| `lead_percentage` | String | Share of game time the team held the lead, as reported in ESPN's team boxscore. |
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
load_mbb_team_boxscore(seasons=2024)
```

## load_mbb_team_adjustment_ledger

Release: [mbb_team_adjustment_ledger](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_team_adjustment_ledger) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mbb_team_adjustment_ledger/mbb_team_adjustment_ledger_{season}.parquet`

:::caution[Coverage]
How each game adds up to a men's college team's season rating: one row per (season, game_id, team_id) with the game's opponent-adjusted offense, defense and margin, built by mbb_adjustment_ledger. contribution_em is the game's share of adj_em (the shares add up to it), not how far the game moved it: loo_influence is that. Seasons start in 2005, the first with team boxes for most games. A team with no schedule link to the rest is left out of its season. adj_em is the season rating without the preseason prior, as in load_mbb_ratings; the two can differ by a few points for a team with a game that had no ESPN team box, until that season's ratings are rebuilt. Season is the ending year, so 2025 is 2024-25.
:::

### Returns {#load_mbb_team_adjustment_ledger-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 = 2024-25). |
| `game_id` | String | ESPN game id (text). |
| `date` | Date | Calendar day the game was played (ESPN's game_date), the key an as-of cutoff compares against. |
| `team_id` | String | ESPN team id (text) of the team this row describes. |
| `opp_team_id` | String | ESPN team id (text) of its opponent. |
| `is_home` | Boolean | True when the team is the home side. |
| `neutral_site` | Boolean | True for a neutral-site game (no home edge). |
| `poss` | Float64 | Possessions in the game (box estimate averaged over both teams). |
| `off_eff` | Float64 | Points scored per 100 possessions in the game. |
| `def_eff` | Float64 | Points allowed per 100 possessions in the game. |
| `league_avg` | Float64 | The season's mean off_eff over every game row: the solver's baseline. |
| `home_term` | Float64 | Home edge on the net rating for this row: +hfa at home, -hfa away, 0 neutral (split +-hfa/2 between the offense and defense terms). |
| `opp_adj_o` | Float64 | The opponent's season adjusted offensive efficiency (adj_o) at the fixed point. |
| `opp_adj_d` | Float64 | The opponent's season adjusted defensive efficiency (adj_d) at the fixed point. |
| `opp_adj_em` | Float64 | The opponent's season adjusted efficiency margin (adj_em). |
| `game_adj_o` | Float64 | The game's offensive term: off_eff - (opp_adj_d - league_avg) - home_term / 2. The team's adj_o is the mean of these over its games. |
| `game_adj_d` | Float64 | The game's defensive term: def_eff - (opp_adj_o - league_avg) + home_term / 2. The team's adj_d is the mean over its games. |
| `game_adj_em` | Float64 | game_adj_o - game_adj_d = (off_eff - def_eff) + opp_adj_em - home_term: the game's term in the season adj_em. |
| `games` | Int64 | The team's games in the season (the solver's count). |
| `weight` | Float64 | The game's weight in the team's season rating: 1 / games. |
| `contribution_o` | Float64 | game_adj_o * weight: per team these sum to adj_o (to 1e-6). |
| `contribution_d` | Float64 | game_adj_d * weight: per team these sum to adj_d (to 1e-6). |
| `contribution_em` | Float64 | game_adj_em * weight: per team these sum to adj_em (to 1e-6). |
| `adj_o` | Float64 | The team's season adjusted offensive efficiency (no preseason prior), solved to 1e-12; mbb_team_ratings stops at 1e-4, so it can differ by about 4e-4. |
| `adj_d` | Float64 | The team's season adjusted defensive efficiency (no preseason prior), on the same basis as adj_o (lower is better). |
| `adj_em` | Float64 | adj_o - adj_d: the team's season adjusted efficiency margin. |
| `loo_influence` | Float64 | How far the team's adj_em would move without this game: adj_em minus the adj_em of a rerun without it (exact, from the graph-Laplacian form). Null for a team whose only game it is. |
| `team` | String | The rated team's display name, from the schedule. |
| `opponent` | String | The opponent's display name, from the schedule. |

```python
load_mbb_team_adjustment_ledger(seasons=2025)
```

## load_mbb_team_season_stats

Release: [espn_mens_college_basketball_team_season_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_team_season_stats) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_team_season_stats/team_season_stats_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-mbb-data/blob/main/docs/datasets/team_season_stats.md)
### Returns {#load_mbb_team_season_stats-returns}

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
| `stat_label` | String | Short abbreviated label ESPN uses as the column header for the statistic in stat_name (e.g., "RPG", "AST/TO", "GP"). |
| `stat_name` | String | Stat key. |
| `stat_display_name` | String | Stat display name. |
| `stat_description` | String | ESPN's prose glossary definition of the statistic named in stat_name, for example defining field goal percentage as the ratio of field goals made to field goals attempted. |
| `display_value` | String | Display-formatted value. |
| `value` | Float64 | Numeric or string value field. |

```python
load_mbb_team_season_stats(seasons=2025)
```

## load_mbb_team_power_index

Release: [espn_mbb_team_power_index](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mbb_team_power_index) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mbb_team_power_index/team_power_index_{season}.parquet`

:::caution[Coverage]
ESPN's men's college Basketball Power Index table, one row per Division I team and read date (as_of_date): the rating, its offense and defense parts, record, strength of record, schedule ranks and NCAA tournament projections. Season is the ending year, so 2025 is 2024-25. Seasons to 2026 were read once and hold the last table ESPN computed: after the title game in most years, that morning in 2014 to 2016, and 12 March in 2020. From 2027 a row per team is added every day, so keep the last as_of_date for the newest table. last_updated says when ESPN computed it.
:::

### Returns {#load_mbb_team_power_index-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | UTC date the table was read from ESPN. The current season has one read a day; a season finished before daily reads began has one. Use `last_updated` for the age of the ratings. |
| `league` | String | League of the table, always `mbb` here. |
| `season` | Int64 | Season, named by the year it ends (2024 is 2023-24). |
| `last_updated` | Datetime(time_unit='us', time_zone='UTC') | UTC time ESPN stamps on the table. The 2014 to 2016 tables are stamped the morning of the title game, so they leave that game out. |
| `team_id` | Int64 | ESPN team identifier, the same id as the league's ESPN schedule and roster loaders. |
| `team_uid` | String | ESPN composite unique identifier for the team, combining the sport, league and team ids. |
| `team_abbreviation` | String | ESPN's team abbreviation. |
| `team_display_name` | String | Full team name including location. |
| `team_short_display_name` | String | Shortened team name ESPN uses where space is tight. |
| `team_nickname` | String | Short school name, without the mascot. |
| `bpi` | Float64 | Basketball Power Index: expected point margin against an average opponent on a neutral court. |
| `bpirank` | Float64 | Rank by `bpi` in Division I, 1 the strongest. |
| `bpisevendaychangerank` | Float64 | Change in BPI rank over the past seven days. Null before 2017. |
| `bpioffense` | Float64 | Offensive part of `bpi`, in points; the two parts add up to `bpi`. |
| `bpidefense` | Float64 | Defensive part of `bpi`, in points, where a higher value is a better defense. |
| `chancewinconfortie` | Float64 | Chance to win or share the conference regular-season title, as a percentage; 0 or 100 once a season is over. Null for the few teams with no conference play, such as independents. |
| `sosremrank` | Float64 | Rank of the schedule still to play by difficulty, 1 the hardest. Null for a team with no games left, so almost empty in a finished season. |
| `wins` | Float64 | Wins in the team's record, conference and NCAA tournaments included. |
| `losses` | Float64 | Losses in the team's record, conference and NCAA tournaments included. |
| `projtotalwins` | Float64 | Projected overall wins: results to date plus BPI projections of the games left. |
| `projtotallosses` | Float64 | Projected overall losses: results to date plus BPI projections of the games left. |
| `confwins` | Float64 | Conference wins. Null for the few teams with no conference play, such as independents. |
| `conflosses` | Float64 | Conference losses. Null for the few teams with no conference play, such as independents. |
| `projconfwins` | Float64 | Projected conference wins: results to date plus BPI projections of the games left. |
| `projconflosses` | Float64 | Projected conference losses: results to date plus BPI projections of the games left. |
| `sorrank` | Float64 | Strength of record rank: how hard the team's record would be for a strong team to match against the same schedule. Many teams share a rank. |
| `projectedtournamentseed` | Float64 | Projected NCAA tournament seed, 1 to 16. Null for teams outside the projected field. |
| `projectedtournamentorder` | Float64 | Place of the team in ESPN's projected tournament order, 1 the first team in. |
| `top50bpiwins` | Float64 | Wins over teams in the BPI top 50. |
| `top50bpilosses` | Float64 | Losses to teams in the BPI top 50. |
| `sospastrank` | Float64 | Rank of the schedule played so far by difficulty, 1 the hardest. |
| `sosoutofconfpastrank` | Float64 | Rank of the non-conference schedule played so far by difficulty, 1 the hardest. Null in 2021. |
| `projectedtournamentseed_tournament` | Float64 | `projectedtournamentseed` as ESPN repeats it in its tournament block. |
| `projectedtournamentseedactual` | Float64 | Seed the team was given in the NCAA tournament. Null before 2018. In 2020, when no tournament was played, it is an average projected seed with decimals. |
| `tournamentregion` | Float64 | Always null: ESPN sends no region. |
| `chancencaachampion` | Float64 | Chance to win the NCAA tournament, as a percentage; 100 marks the champion of a finished season. Null before 2017. |
| `chancechampgame` | Float64 | Chance to reach the title game, as a percentage. Null before 2017. |
| `chancefinal4` | Float64 | Chance to reach the Final Four, as a percentage. Null before 2017. |
| `chanceelite8` | Float64 | Chance to reach the Elite Eight, as a percentage. Null before 2017. |
| `chancesweet16` | Float64 | Chance to reach the Sweet 16, as a percentage. Null before 2017. |
| `chanceroundof32` | Float64 | Chance to reach the round of 32, as a percentage. Null before 2017. |

```python
load_mbb_team_power_index(seasons=2025)
```

## load_mbb_team_crosswalk

Release: [mbb_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_crosswalk) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mbb_crosswalk/mbb_team_crosswalk_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-mbb-data/blob/main/docs/datasets/team_crosswalk.md)
### Returns {#load_mbb_team_crosswalk-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `espn_team_id` | Int32 | ESPN team id (canonical key). |
| `espn_abbreviation` | String | ESPN abbreviation. |
| `espn_display_name` | String | ESPN display name (school + mascot). |
| `espn_short_name` | String | ESPN short name. |
| `espn_location` | String | ESPN school/location only. |
| `espn_mascot` | String | ESPN mascot/nickname. |
| `espn_conference` | String | ESPN conference name. |
| `fox_team_id` | String | Fox Bifrost team id (NA if unmatched). |
| `fox_team_name` | String | Fox team name (NA if unmatched). |
| `fox_section` | String | Fox conference/section label (NA if unmatched). |
| `bart_team` | String | Torvik team name (NA if unmatched). |
| `bart_conf` | String | Torvik conference abbreviation (NA if unmatched). |
| `kp_team` | String | KenPom team name (NA if unmatched). |
| `kp_conf` | String | KenPom conference abbreviation (NA if unmatched). |
| `ncaa_team` | String | NCAA (stats.ncaa.org) team name, from the bundled mbb_team_names table (hoopR's data-raw/dict_hoopR.csv, as that 2023 source recorded them, so some predate a rename); the same for every season, null where unknown. |
| `espn_pbp_name` | String | Team name as ESPN play-by-play prints it, from the bundled mbb_team_names table; the same for every season, null where unknown. |
| `warren_nolan_team` | String | Warren Nolan team name, from the bundled mbb_team_names table; the same for every season, null where unknown. |
| `team_247` | String | 247Sports team name, from the bundled mbb_team_names table; the same for every season, null where unknown. |
| `sref_slug` | String | Sports-Reference school URL slug (the last part of the /cbb/schools/ address), from the bundled mbb_team_names table; the same for every season, null where unknown. |
| `sref_team` | String | Sports-Reference school name, from the bundled mbb_team_names table; the same for every season, null where unknown. |
| `yahoo_team_id` | String | Dotted Yahoo Sports team id (e.g. 'ncaab.t.173'), filled when built with yahoo=True from Yahoo's team listing joined on full name, short name, then nickname; null otherwise and where no Yahoo team matched. |
| `yahoo_team_name` | String | Yahoo Sports full team name for yahoo_team_id; null when yahoo_team_id is. |
| `fox_match_confidence` | Float64 | 1 for matched, NA for unmatched. |
| `bart_match_confidence` | Float64 | 1 for matched, NA for unmatched. |
| `kp_match_confidence` | Float64 | 1 for matched, NA for unmatched. |
| `match_method` | String | Combination of matched sources, e.g. "fox+bart" / "fox_only" / "bart_only" / "espn_only". |

```python
load_mbb_team_crosswalk(seasons=2026)
```

## load_mbb_team_group_seasons

Release: [mbb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mbb_groups/mbb_team_group_seasons_{season}.parquet`

:::caution[Coverage]
One row per team per season: the SDV subdivision, conference and division group ids the team belonged to that season (null where a level does not apply), the team name as of that season, where the membership came from, and whether a second source agreed (null when only one source covers the season). team_id is a string: the ESPN team id; team_id_source names the id space. season is the ENDING year (2025 = the 2024-25 season); seasons 2002-2027.
:::

### Returns {#load_mbb_team_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("mbb"); the prefix of every group_id in it. |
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
load_mbb_team_group_seasons(seasons=2024)
```

## load_mbb_team_aliases

Release: [mbb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mbb_groups/mbb_team_aliases.parquet`

:::caution[Coverage]
One season-less file: every id and name another source (fox, kenpom, ncaa, on3, sports247, torvik, yahoo) uses for a team, keyed on the ESPN team id (team_id, a string; team_id_source = espn), with the seasons the source shows it on that team (valid_from / valid_to, inclusive; both null for an undated curated map). id_kind says whether source_id is the source's id for this sport's team or one id for every sport of a school; a name-only row has a null source_id. A source id means something only within its source (Fox 25 is not ESPN 25), so filter on source before joining on source_id. Seasons are the ENDING year (2025 = the 2024-25 season).
:::

### Returns {#load_mbb_team_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("mbb"). |
| `team_id` | String | ESPN team id the alias points to, as a string (e.g. "150"); the same id as team_id in load_mbb_team_group_seasons. Join on it to reach ESPN team data. |
| `team_id_source` | String | Id space of team_id; always "espn" in this table. |
| `source` | String | Provider that uses this id or name (in this table: fox, kenpom, ncaa, on3, sports247, torvik, yahoo). "sports247" is 247Sports. |
| `source_id` | String | The source's own id for the team (e.g. Fox 25, Yahoo nba.t.1); null for a name-only row. It means something only within its source (Fox 25 is Ohio State, ESPN 25 is California), so filter on source first. |
| `id_kind` | String | "team" when source_id is the source's id for this sport's team, or "school" when it is one id for every sport of a school (the stats.ncaa.org org id, 247Sports institutionKey, On3 orgKey). |
| `name_kind` | String | Kind of label in value: "name" or "abbreviation"; null when the row carries only an id. An id with both a name and an abbreviation is two rows. |
| `value` | String | The source's own spelling of the team name or abbreviation; null when the row carries only an id. |
| `valid_from` | Int32 | First season the source shows this id or name on the team, inclusive (ENDING year: 2025 = the 2024-25 season); null, with valid_to, for an undated curated map. |
| `valid_to` | Int32 | Last season the source shows this id or name on the team, inclusive (ENDING year: 2025 = the 2024-25 season); null, with valid_from, for an undated curated map. A gap in the source splits the window into two rows. |
| `match_method` | String | How the row was tied to the ESPN team: "deterministic" (a formula or shared key, e.g. Yahoo {league}.t.{espn id}; CFBD ids are ESPN ids), "crosswalk" (carried from a published crosswalk leg), "curated" (a cited map), or for a hand-captured team directory row "alias", "exact_name" (normalized name) or "dict" (curated name dictionary). |
| `evidence` | String | The release asset or sportsdataverse/sdv-reference-data file the row came from. |

```python
load_mbb_team_aliases()
```
