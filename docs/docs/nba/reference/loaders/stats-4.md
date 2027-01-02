---
title: "NBA dataset loaders — Stats: team–transactions"
sidebar_label: "Stats: team–transactions"
sidebar_position: 9
description: "NBA dataset loaders — Stats: team–transactions — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Stats: team–transactions

## load_nba_stats_team_strength

Release: [nba_stats_team_strength](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_team_strength) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_team_strength/team_strength_{season + 1}.parquet`

:::caution[Coverage]
One row per (season, team), regular season only: possession-adjusted offensive, defensive and net ratings (a ridge regression with a home-court term), strength of schedule and of victory, pace and the four factors for and against, built by sportsdataverse.nba.nba_team_strength from the NBA Stats possessions and schedules. Every metric carries _rank (1 = best), _pct (percentile) and _n (its sample). season is the END year, so load_nba_stats_team_strength(2025) returns season 2026. The current season is as of the last nightly refresh.
:::

### Returns {#load_nba_stats_team_strength-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its ENDING year (2026 = 2025-26). |
| `team_id` | Int64 | stats.nba.com team id (e.g. 1610612737 = Atlanta Hawks). |
| `games` | Int64 | Games with at least one possession in the season. |
| `wins` | Int64 | Games won. From the schedule's final scores, regular season only. |
| `losses` | Int64 | Games lost. From the schedule's final scores, regular season only; a game never played counts for neither side. |
| `poss` | Int64 | Possessions. The team's offensive possessions counted from the possession rows. |
| `opp_poss` | Int64 | Defensive possessions in the season (the opponents' offensive possessions). |
| `pts` | Int64 | Points scored by the team. Over its offensive possessions. |
| `opp_pts` | Int64 | Points scored by the opponent. Over the team's defensive possessions. |
| `adj_off_rtg` | Float64 | Adjusted offensive rating: points per 100 possessions against an average defense on a neutral court. The ridge intercept plus the team's offense coefficient (points per 100 on each possession on offense, defense and home terms). |
| `adj_def_rtg` | Float64 | Adjusted defensive rating: points allowed per 100 possessions against an average offense on a neutral court. The ridge intercept plus the team's defense coefficient; lower is better. |
| `adj_net_rtg` | Float64 | Adjusted net rating: adj_off_rtg minus adj_def_rtg. |
| `sos` | Float64 | Strength of schedule: the mean adj_net_rtg of the opponents of the team's completed games, one weight per game (an opponent met four times counts four times). |
| `sov` | Float64 | Strength of victory: the mean adj_net_rtg of the opponents the team beat, one weight per win; null with no win. |
| `off_rtg` | Float64 | Offensive rating: points scored per 100 offensive possessions. |
| `def_rtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions. |
| `net_rtg` | Float64 | Net rating: off_rtg minus def_rtg. |
| `pace` | Float64 | Possessions per 48 minutes, computed from the possessions and their game clock. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. |
| `tov_pct` | Float64 | Turnovers per offensive possession, as a fraction. |
| `orb_pct` | Float64 | Offensive rebound rate: offensive rebounds over offensive-rebound chances (own OREB plus the defense's DREB), as a fraction. |
| `ft_rate` | Float64 | Free-throw rate, FTA / FGA. |
| `opp_efg_pct` | Float64 | Opponents' effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. |
| `opp_tov_pct` | Float64 | Opponents' turnovers per possession (turnovers forced), as a fraction. |
| `opp_orb_pct` | Float64 | Opponents' offensive rebound rate, as a fraction (one minus the team's defensive rebound rate). |
| `opp_ft_rate` | Float64 | Opponents' free-throw rate, FTA / FGA. |
| `adj_off_rtg_rank` | Float64 | Rank of adj_off_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `adj_def_rtg_rank` | Float64 | Rank of adj_def_rtg within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `adj_net_rtg_rank` | Float64 | Rank of adj_net_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `sos_rank` | Float64 | Rank of sos within the season (the highest value ranks 1; the hardest schedule ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `sov_rank` | Float64 | Rank of sov within the season (the highest value ranks 1; the strongest wins rank 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `off_rtg_rank` | Float64 | Rank of off_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose off_rtg_n is at least 1,300 offensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `def_rtg_rank` | Float64 | Rank of def_rtg within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose def_rtg_n is at least 2,000 defensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `net_rtg_rank` | Float64 | Rank of net_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose net_rtg_n is at least 2,000 possessions (offense plus defense) (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `pace_rank` | Float64 | Rank of pace within the season, 1 = fastest. Among teams with at least half the most games played and pace_n of at least 5. |
| `efg_pct_rank` | Float64 | Rank of efg_pct within the season, 1 = best. Among teams with at least half the most games played and efg_pct_n of at least 1,200. |
| `tov_pct_rank` | Float64 | Rank of tov_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose tov_pct_n is at least 1,400 offensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `orb_pct_rank` | Float64 | Rank of orb_pct within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose orb_pct_n is at least 410 offensive-rebound chances (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `ft_rate_rank` | Float64 | Rank of ft_rate within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose ft_rate_n is at least 1,300 field-goal attempts (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_efg_pct_rank` | Float64 | Rank of opp_efg_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_efg_pct_n is at least 1,900 opponent field-goal attempts (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_tov_pct_rank` | Float64 | Rank of opp_tov_pct within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_tov_pct_n is at least 960 defensive possessions (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_orb_pct_rank` | Float64 | Rank of opp_orb_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_orb_pct_n is at least 1,200 opponent offensive-rebound chances (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_ft_rate_rank` | Float64 | Rank of opp_ft_rate within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_ft_rate_n is at least 1,500 opponent field-goal attempts (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `adj_off_rtg_pct` | Float64 | Percentile of adj_off_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_def_rtg_pct` | Float64 | Percentile of adj_def_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_net_rtg_pct` | Float64 | Percentile of adj_net_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `sos_pct` | Float64 | Percentile of sos within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `sov_pct` | Float64 | Percentile of sov within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `off_rtg_pct` | Float64 | Percentile of off_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `def_rtg_pct` | Float64 | Percentile of def_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `net_rtg_pct` | Float64 | Percentile of net_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `pace_pct` | Float64 | Percentile of pace within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `efg_pct_pct` | Float64 | Percentile of efg_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `tov_pct_pct` | Float64 | Percentile of tov_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `orb_pct_pct` | Float64 | Percentile of orb_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `ft_rate_pct` | Float64 | Percentile of ft_rate within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_efg_pct_pct` | Float64 | Percentile of opp_efg_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_tov_pct_pct` | Float64 | Percentile of opp_tov_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_orb_pct_pct` | Float64 | Percentile of opp_orb_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_ft_rate_pct` | Float64 | Percentile of opp_ft_rate within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_off_rtg_n` | Int64 | Sample size of adj_off_rtg: the team's offensive possessions in the season. |
| `adj_def_rtg_n` | Int64 | Sample size of adj_def_rtg: the team's defensive possessions in the season. |
| `adj_net_rtg_n` | Int64 | Sample size of adj_net_rtg: the team's offensive plus defensive possessions in the season. |
| `sos_n` | Int64 | Sample size of sos: the completed games against a rated opponent. |
| `sov_n` | Int64 | Sample size of sov: the wins against a rated opponent. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: the team's offensive possessions in the season. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: the team's defensive possessions in the season. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: the team's offensive plus defensive possessions in the season. |
| `pace_n` | Int64 | Sample size of pace: the game clock the season's possessions used, in regulation games (48 minutes, 40 in the WNBA and college), rounded: about the games played, overtime adding a little. |
| `efg_pct_n` | Int64 | Sample size of efg_pct: the team's field-goal attempts in the season. |
| `tov_pct_n` | Int64 | Sample size of tov_pct: the team's offensive possessions in the season. |
| `orb_pct_n` | Int64 | Sample size of orb_pct: the team's offensive-rebound chances in the season. |
| `ft_rate_n` | Int64 | Sample size of ft_rate: the team's field-goal attempts in the season. |
| `opp_efg_pct_n` | Int64 | Sample size of opp_efg_pct: the opponents' field-goal attempts in the season. |
| `opp_tov_pct_n` | Int64 | Sample size of opp_tov_pct: the team's defensive possessions in the season. |
| `opp_orb_pct_n` | Int64 | Sample size of opp_orb_pct: the opponents' offensive-rebound chances in the season. |
| `opp_ft_rate_n` | Int64 | Sample size of opp_ft_rate: the opponents' field-goal attempts in the season. |

```python
load_nba_stats_team_strength(seasons=2025)
```

## load_nba_stats_zone_defense

Release: [nba_stats_zone_defense](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_zone_defense) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_zone_defense/zone_defense_{season + 1}.parquet`

:::caution[Coverage]
One row per team per season type per type (defense = the team playing zone, offense = the team facing one) from stats.nba.com's zonedefenseteamleaders endpoint (nba.com's Inside the Game team zone defense page), built by hoopR-nba-stats-data stage 24; every participating team is listed (30 per type in the regular season). Ranks are within season type and type, 1 = the highest value even for turnover rates and points per possession. Assets exist for END years 2026-2027, so seasons 2025-2026; nba.com serves no earlier season, and a season with no asset is skipped. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_zone_defense-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs (playin / ist if ever captured); the 2026-27 asset holds regular-season rows only so far. |
| `type` | String | Which side the row measures: defense = the team playing zone on its defensive possessions; offense = the team on offense against opponents' zones. Each team has one row per type per season type. |
| `team_id` | Int64 | stats.nba.com team id (Int64, e.g. 1610612737 = Atlanta Hawks). |
| `team_city` | String | Team city or region ("Atlanta", "LA"). |
| `team_name` | String | Team nickname ("Hawks"). |
| `team_abbreviation` | String | Three-letter team abbreviation ("ATL"). |
| `gp` | Int64 | Games the team played in the season type. |
| `poss` | Int64 | Total possessions in the sample: the team's defensive possessions when type is defense, its offensive possessions when offense. |
| `poss_zone` | Int64 | Possessions with a zone defense on the floor: the team's own zone when type is defense, opponents' zones when offense. |
| `pct_poss_zone` | Float64 | poss_zone / poss as a decimal (0.003-0.082 in 2026-27). |
| `poss_zone_pts` | Int64 | Points scored on the zone possessions. |
| `pts_per_poss_zone` | Float64 | Points per zone possession, poss_zone_pts / poss_zone. |
| `pct_fga_2pt_zone` | Float64 | Two-point field-goal attempts as a share of zone possessions, as a decimal; with the three-point share and the turnover share it sums to less than 1. |
| `pct_fga_3pt_zone` | Float64 | Three-point field-goal attempts as a share of zone possessions, as a decimal. |
| `pct_tov_zone` | Float64 | Turnovers per zone possession, as a decimal. |
| `dreb_pct_zone` | Float64 | Defensive rebound percentage on zone possessions, as a decimal (1 - oreb_pct_zone on every 2026-27 row). |
| `oreb_pct_zone` | Float64 | Offensive rebound percentage on zone possessions, as a decimal. |
| `fg_pct_zone` | Float64 | Field-goal percentage on zone possessions, as a decimal. |
| `fg3_pct_zone` | Float64 | Three-point percentage on zone possessions, as a decimal. |
| `pct_poss_no_zone` | Float64 | Share of possessions with no zone on the floor, as a decimal (1 - pct_poss_zone). |
| `pts_per_poss_no_zone` | Float64 | Points per no-zone (man-to-man or other) possession. |
| `pct_fga_2pt_no_zone` | Float64 | Two-point field-goal attempts as a share of no-zone (man-to-man or other) possessions, as a decimal; with the three-point share and the turnover share it sums to less than 1. |
| `pct_fga_3pt_no_zone` | Float64 | Three-point field-goal attempts as a share of no-zone (man-to-man or other) possessions, as a decimal. |
| `pct_tov_no_zone` | Float64 | Turnovers per no-zone (man-to-man or other) possession, as a decimal. |
| `dreb_pct_no_zone` | Float64 | Defensive rebound percentage on no-zone (man-to-man or other) possessions, as a decimal (1 - oreb_pct_no_zone on every 2026-27 row). |
| `oreb_pct_no_zone` | Float64 | Offensive rebound percentage on no-zone (man-to-man or other) possessions, as a decimal. |
| `fg_pct_no_zone` | Float64 | Field-goal percentage on no-zone (man-to-man or other) possessions, as a decimal. |
| `fg3_pct_no_zone` | Float64 | Three-point percentage on no-zone (man-to-man or other) possessions, as a decimal. |
| `gp_rank` | Int64 | Rank of gp among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_poss_zone_rank` | Int64 | Rank of pct_poss_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pts_per_poss_zone_rank` | Int64 | Rank of pts_per_poss_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_fga_2pt_zone_rank` | Int64 | Rank of pct_fga_2pt_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_fga_3pt_zone_rank` | Int64 | Rank of pct_fga_3pt_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_tov_zone_rank` | Int64 | Rank of pct_tov_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `dreb_pct_zone_rank` | Int64 | Rank of dreb_pct_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `oreb_pct_zone_rank` | Int64 | Rank of oreb_pct_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_zone_rank` | Int64 | Rank of fg_pct_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_zone_rank` | Int64 | Rank of fg3_pct_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_poss_no_zone_rank` | Int64 | Rank of pct_poss_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pts_per_poss_no_zone_rank` | Int64 | Rank of pts_per_poss_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_fga_2pt_no_zone_rank` | Int64 | Rank of pct_fga_2pt_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_fga_3pt_no_zone_rank` | Int64 | Rank of pct_fga_3pt_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `pct_tov_no_zone_rank` | Int64 | Rank of pct_tov_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `dreb_pct_no_zone_rank` | Int64 | Rank of dreb_pct_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `oreb_pct_no_zone_rank` | Int64 | Rank of oreb_pct_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_no_zone_rank` | Int64 | Rank of fg_pct_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_no_zone_rank` | Int64 | Rank of fg3_pct_no_zone among the rows of the same season type and type (1 = the highest value; tied values share a rank), as nba.com ranks it. |

```python
load_nba_stats_zone_defense(seasons=2026)
```

## load_nba_stats_gravity

Release: [nba_stats_gravity](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_gravity) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_gravity/gravity_{season + 1}.parquet`

:::caution[Coverage]
One row per qualified player per season type from stats.nba.com's gravityleaders endpoint: how much defensive attention the player draws on and off the ball, on the perimeter and inside. Built by hoopR-nba-stats-data. The endpoint filters to qualified players server-side (55 games and 8.4 minutes a game for the full 2025-26 season, 234 players), so a missing player was below the bar. Files carry the season's END year, so seasons=2025 returns season 2026 (2025-26); nba.com serves no earlier season, and a season with no asset is skipped. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_gravity-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs. |
| `player_id` | Int64 | stats.nba.com person id of the player (Int64); joins player_id / person_id in the other nba_stats_* loaders. |
| `first_name` | String | Player's first name, as the nba.com feed spells it. |
| `last_name` | String | Player's last name, as the nba.com feed spells it. |
| `jersey_num` | String | Player's jersey number. |
| `team_id` | Int64 | stats.nba.com team id of the player's team (Int64, e.g. 1610612737 = Atlanta Hawks). |
| `team_abbreviation` | String | Three-letter abbreviation of the player's team ("ATL"). |
| `team_name` | String | Nickname of the player's team. |
| `team_city` | String | City or region of the player's team. |
| `frames` | Int64 | Tracking frames counted for the player; the four `*frames` columns below sum to it. |
| `gravity_score` | Float64 | Gravity score: nba.com's model of how much defensive attention the player draws (higher = pulls defenders toward them; can be negative). Unpublished formula. |
| `avg_gravity_score` | Float64 | nba.com's averaged gravity score, a second aggregation of the same measure; its weighting is not published. |
| `on_ball_perimeter_frames` | Int64 | Tracking frames with the player with the ball on the perimeter. |
| `on_ball_perimeter_gravity_score` | Float64 | Gravity score on the frames with the player with the ball on the perimeter. |
| `avg_on_ball_perimeter_gravity_score` | Float64 | Averaged gravity score on the frames with the player with the ball on the perimeter (as `avg_gravity_score`). |
| `off_ball_perimeter_frames` | Int64 | Tracking frames with the player off the ball on the perimeter. |
| `off_ball_perimeter_gravity_score` | Float64 | Gravity score on the frames with the player off the ball on the perimeter. |
| `avg_off_ball_perimeter_gravity_score` | Float64 | Averaged gravity score on the frames with the player off the ball on the perimeter (as `avg_gravity_score`). |
| `on_ball_interior_frames` | Int64 | Tracking frames with the player with the ball in the interior. |
| `on_ball_interior_gravity_score` | Float64 | Gravity score on the frames with the player with the ball in the interior. |
| `avg_on_ball_interior_gravity_score` | Float64 | Averaged gravity score on the frames with the player with the ball in the interior (as `avg_gravity_score`). |
| `off_ball_interior_frames` | Int64 | Tracking frames with the player off the ball in the interior. |
| `off_ball_interior_gravity_score` | Float64 | Gravity score on the frames with the player off the ball in the interior. |
| `avg_off_ball_interior_gravity_score` | Float64 | Averaged gravity score on the frames with the player off the ball in the interior (as `avg_gravity_score`). |
| `games_played` | Int64 | Games played in the season type (Int64). |
| `minutes` | Float64 | Minutes per game, as decimal minutes (e.g. `33.3`), not MM:SS. |
| `pts` | Float64 | Points per game. |
| `reb` | Float64 | Rebounds per game. |
| `ast` | Float64 | Assists per game. |

```python
load_nba_stats_gravity(seasons=2026)
```

## load_nba_stats_leverage

Release: [nba_stats_leverage](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_leverage) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_leverage/leverage_{season + 1}.parquet`

:::caution[Coverage]
One row per qualified player per season type from stats.nba.com's leverageleaders endpoint: modeled offensive and defensive impact with its shooting, turnover, rebounding, creation and on-ball defense parts. Built by hoopR-nba-stats-data. The endpoint filters to qualified players server-side (57 games and 8.5 minutes a game for the full 2025-26 season), so a missing player was below the bar. Files carry the season's END year, so seasons=2025 returns season 2026 (2025-26); nba.com serves no earlier season, and a season with no asset is skipped. The WNBA has no such table. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_leverage-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs. |
| `player_id` | Int64 | stats.nba.com person id of the player (Int64); joins player_id / person_id in the other nba_stats_* loaders. |
| `first_name` | String | Player's first name, as the nba.com feed spells it. |
| `last_name` | String | Player's last name, as the nba.com feed spells it. |
| `team_id` | Int64 | stats.nba.com team id of the player's team (Int64, e.g. 1610612737 = Atlanta Hawks). |
| `team_abbreviation` | String | Three-letter abbreviation of the player's team ("ATL"). |
| `team_name` | String | Nickname of the player's team. |
| `team_city` | String | City or region of the player's team. |
| `offense` | Float64 | Offensive leverage: nba.com's modeled offensive impact (unpublished formula). Not the sum of the four offensive components. |
| `defense` | Float64 | Defensive leverage: nba.com's modeled defensive impact (unpublished formula). |
| `full` | Float64 | Full leverage: offense + defense (to rounding, within 0.0004). |
| `shooting` | Float64 | Shooting component of offensive leverage. |
| `turnovers` | Float64 | Turnover component of offensive leverage; zero or negative, because turnovers cost value. |
| `rebounds` | Float64 | Rebounding component of leverage; positive. |
| `creation` | Float64 | Shot-creation component of offensive leverage. |
| `on_ball_def` | Float64 | On-ball defense component of defensive leverage. |
| `games_played` | Int64 | Games played in the season type (Int64). |
| `minutes` | Float64 | Minutes per game, as decimal minutes (e.g. `33.3`), not MM:SS. |
| `pts` | Float64 | Points per game. |
| `reb` | Float64 | Rebounds per game. |
| `ast` | Float64 | Assists per game. |

```python
load_nba_stats_leverage(seasons=2026)
```

## load_nba_stats_game_rotations

Release: [nba_stats_game_rotations](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_rotations) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_rotations/game_rotations_{season + 1}.parquet`

:::caution[Coverage]
One row per stint of a player in a game, from stats.nba.com's gamerotation: when the player came in and went out, points and scoring margin. Times are tenths of a second of game time since the tip. The league's feed lacks stints in about one team game in 220; rotation_complete is False there. Files carry the season's END year, so seasons=2025 returns season 2026 (2025-26). Built by hoopR-nba-stats-data.
:::

### Returns {#load_nba_stats_game_rotations-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id (String, 10 characters, e.g. 0022500001). |
| `team_id` | Int64 | NBA Stats team id (Int64). |
| `team_city` | String | City in the team's name. |
| `team_name` | String | Nickname of the team. |
| `person_id` | Int64 | NBA Stats player id (Int64); joins player_id in the other NBA Stats datasets. |
| `player_first` | String | Player's first name. |
| `player_last` | String | Player's last name. |
| `in_time_real` | Int64 | Game clock when the player came in, in tenths of a second of game time since the tip: a quarter is 7,200, regulation ends at 28,800 and each overtime adds 3,000. |
| `out_time_real` | Int64 | Game clock when the player went out, on the same scale as in_time_real; the stint lasts (out_time_real - in_time_real) / 600 minutes. |
| `player_pts` | Int64 | Points the player scored in the stint. |
| `pt_diff` | Int64 | Team's scoring margin during the stint: its points less the opponent's. |
| `usg_pct` | Float64 | Player's usage share in the stint, as a fraction (0.3 is 30%). |
| `season` | Int32 | Season (Int32), keyed by its END year (2026 for 2025-26). |
| `season_type_id` | String | NBA Stats season type code (String): "2" regular season, "4" playoffs, "5" play-in, "6" NBA Cup final. |
| `side` | String | "home" or "away". |
| `rotation_complete` | Boolean | Whether the team's stints cover the whole game with five players on the floor. False for about one team game in 220, where the league's feed lacks stints: filter on it before adding up minutes. |

```python
load_nba_stats_game_rotations(seasons=2025)
```

## load_nba_stats_game_hustle

Release: [nba_stats_game_hustle](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_hustle) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_hustle/game_hustle_{season + 1}.parquet`

:::caution[Coverage]
One row per player and game from stats.nba.com's hustle box score: contested shots, deflections, screen assists, loose balls and box outs. 2015-16 is published for the playoffs only, when tracking began, and box outs start in 2017-18. Files carry the season's END year, so seasons=2025 returns season 2026 (2025-26). Built by hoopR-nba-stats-data.
:::

### Returns {#load_nba_stats_game_hustle-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id (String, 10 characters, e.g. 0022500001). |
| `team_id` | Int64 | NBA Stats team id (Int64). |
| `team_abbreviation` | String | Team abbreviation. |
| `team_city` | String | City in the team's name. |
| `player_id` | Int64 | NBA Stats player id (Int64). |
| `player_name` | String | Player's full name. |
| `start_position` | String | Starting position (G, F or C); an empty string for a player who came off the bench. |
| `comment` | String | NBA Stats' note on a player; an empty string on every row so far. |
| `minutes` | String | Minutes played as a "MM:SS" string. |
| `pts` | Int64 | Points the player scored. |
| `contested_shots` | Int64 | Opponent shots the player contested: contested_shots_2_pt + contested_shots_3_pt. |
| `contested_shots_2_pt` | Int64 | Opponent two-point shots the player contested. |
| `contested_shots_3_pt` | Int64 | Opponent three-point shots the player contested. |
| `deflections` | Int64 | Times the player got a hand on the ball on defense on a play that was not a shot attempt. |
| `charges_drawn` | Int64 | Offensive fouls drawn by taking a charge. |
| `screen_assists` | Int64 | Screens that led directly to a teammate's made basket. |
| `screen_ast_pts` | Int64 | Points teammates scored on the player's screen assists. |
| `off_loose_balls_recovered` | Int64 | Loose balls recovered on offense; null before 2017-18, when it was not tracked. |
| `def_loose_balls_recovered` | Int64 | Loose balls recovered on defense; null before 2017-18, when it was not tracked. |
| `loose_balls_recovered` | Int64 | Loose balls recovered, both ends. |
| `off_boxouts` | Int64 | Box outs on the offensive glass; null before 2017-18, when it was not tracked. |
| `def_boxouts` | Int64 | Box outs on the defensive glass; null before 2017-18, when it was not tracked. |
| `box_out_player_team_rebs` | Int64 | Box outs after which the player's team got the rebound; null before 2017-18, when it was not tracked. |
| `box_out_player_rebs` | Int64 | Box outs after which the player got the rebound; null before 2017-18, when it was not tracked. |
| `box_outs` | Int64 | Box outs, both ends; null before 2017-18, when it was not tracked. |
| `season` | Int32 | Season (Int32), keyed by its END year (2026 for 2025-26). |
| `season_type_id` | String | NBA Stats season type code (String): "2" regular season, "4" playoffs, "5" play-in, "6" NBA Cup final. |

```python
load_nba_stats_game_hustle(seasons=2025)
```

## load_nba_stats_l2m

Release: [nba_stats_l2m](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_l2m) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_l2m/l2m_{season + 1}.parquet`

:::caution[Coverage]
One row per play the NBA reviewed in a Last Two Minute report, with its grade in decision: CC (correct call), CNC (correct non-call), IC (incorrect call) or INC (incorrect non-call). Regular season, playoffs and play-in. Player ids are matched to the game's box score by name, and null for a team or a coach. Earlier reports are PDFs and are not included. Files carry the season's END year, so seasons=2025 returns season 2026 (2025-26). Built by hoopR-nba-stats-data from official.nba.com.
:::

### Returns {#load_nba_stats_l2m-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `season_type_id` | String | NBA Stats season type code (String): "2" regular season, "4" playoffs, "5" play-in, "6" NBA Cup final. |
| `game_id` | String | NBA Stats game id (String, 10 characters, e.g. 0022500001). |
| `game_date` | Date | Date the game was played (Date, US Eastern). |
| `home_team_id` | Int64 | NBA Stats team id of the home team (Int64). |
| `away_team_id` | Int64 | NBA Stats team id of the away team (Int64). |
| `home_team_abbr` | String | Home team's three-letter code. |
| `away_team_abbr` | String | Away team's three-letter code. |
| `home_score` | Int64 | Home team's final score, as the report gives it. |
| `away_score` | Int64 | Away team's final score, as the report gives it. |
| `play_num` | Int64 | Place of the play in the game's report, from 1. |
| `period` | Int64 | Period number (1-4; 5 and up are overtimes). |
| `period_name` | String | Period as the report prints it ("Q4"; "Q5" is the first overtime). |
| `pc_time` | String | Game clock at the play, as printed ("01:58.7"). |
| `seconds_remaining` | Float64 | Seconds left in the period at the play. |
| `call_type` | String | What was reviewed, as printed ("Foul: Loose Ball"). |
| `call` | String | FOUL, TURNOVER, VIOLATION, STOPPAGE or INSTANT REPLAY: the part of call_type before the colon. |
| `type` | String | The kind of foul, turnover or violation (SHOOTING, LOOSE BALL): the part of call_type after the colon. |
| `committing` | String | Who committed the foul or violation, or would have: a player, a team or a coach. |
| `committing_player_id` | Int64 | NBA Stats player id of committing (Int64), matched by full name to the game's box score. Null for a team or a coach, and for a name the box score spells another way. |
| `disadvantaged` | String | Who was fouled or hurt by the play, or would have been: a player or a team. |
| `disadvantaged_player_id` | Int64 | NBA Stats player id of disadvantaged (Int64), matched the same way. |
| `decision` | String | The NBA's grade: CC (correct call), CNC (correct non-call), IC (incorrect call) or INC (incorrect non-call). Null where it gave none. |
| `decision_raw` | String | The grade as printed; null when blank. |
| `comment` | String | The NBA's explanation of its grade. |
| `difficulty` | String | How visible the play was, as printed ("Observable", "Undetectable"). |
| `video_event_id` | String | The NBA's id for the clip of the play. |
| `pos_id` | Int64 | Id of the possession in the report's own numbering. |
| `pos_start` | String | Game clock when that possession began. |
| `pos_end` | String | Game clock when that possession ended. |
| `pos_team_id` | Int64 | NBA Stats team id of the team in possession (Int64). |
| `l2m_comments` | String | The NBA's note on the whole report, repeated on each of its rows; null for most games. |

```python
load_nba_stats_l2m(seasons=2025)
```

## load_nba_stats_referee_assignments

Release: [nba_stats_referee_assignments](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_referee_assignments) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_referee_assignments/referee_assignments_{season + 1}.parquet`

:::caution[Coverage]
One row per official per game: the crew the NBA announced that morning, from December 2, 2015 on. A late change can differ from load_nba_stats_officials, which has the officials of the box score. Match the two by official_id first and then by name. The 12 games of April 3, 2019 are missing at the source. Files carry the season's END year, so seasons=2025 returns season 2026 (2025-26). Built by hoopR-nba-stats-data from official.nba.com.
:::

### Returns {#load_nba_stats_referee_assignments-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `season_type_id` | String | NBA Stats season type code (String): "2" regular season, "4" playoffs, "5" play-in, "6" NBA Cup final. |
| `game_id` | String | NBA Stats game id (String, 10 characters, e.g. 0022500001). |
| `game_date` | Date | Date the game was played (Date, US Eastern). |
| `home_team_id` | Int64 | NBA Stats team id of the home team (Int64). |
| `away_team_id` | Int64 | NBA Stats team id of the away team (Int64). |
| `home_team_abbr` | String | Home team's three-letter code. |
| `away_team_abbr` | String | Away team's three-letter code. |
| `crew_position` | Int64 | Place in the NBA's crew list, 1 to 4. The first is the crew chief by custom and the fourth the alternate; the source does not name the roles. |
| `official_id` | Int64 | NBA Stats id of the official (Int64). A few officials carry another id in load_nba_stats_officials. |
| `official_name` | String | The official's full name. |
| `jersey_num` | String | The official's jersey number; null in 2015-16. |

```python
load_nba_stats_referee_assignments(seasons=2025)
```

## load_nba_stats_transactions

Release: [nba_stats_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_transactions/nba_transactions_{season + 1}.parquet`

:::caution[Coverage]
The NBA's own transaction log: signings, waivers, trades, waiver claims and contract conversions since July 1, 2015, one row per player or asset moved. A season runs from July 1 to June 30. It does not list G League assignments and recalls; load_nbagl_stats_transactions does. load_nba_transactions reads ESPN's feed, a different source. Files carry the season's END year, so seasons=2025 returns season 2026 (2025-26). Built daily, all year, by hoopR-nba-stats-data.
:::

### Returns {#load_nba_stats_transactions-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26); it starts on July 1. |
| `transaction_date` | Date | Day the league dates the move (Date). |
| `transaction_id` | String | The league's id of the move, its kind and a number ("Trade 2015001"). Not unique: a trade is one id with a row per player or asset. |
| `transaction_type` | String | Kind of move, as the league writes it: Signing, Waive, Trade, ContractConverted or AwardOnWaivers. |
| `transaction_description` | String | The league's text on the move. |
| `team_id` | Int64 | NBA Stats team id of the team that made the move or received the player (Int64). |
| `team_slug` | String | That team's short name in the league's site addresses. |
| `other_team_id` | Int64 | Id of the other team, where the log names one (Int64). |
| `player_id` | Int64 | NBA Stats player id (Int64); null for draft picks, cash and other assets. |
| `player_slug` | String | The player's name in the league's site addresses. |

```python
load_nba_stats_transactions(seasons=2025)
```
