---
title: "WNBA dataset loaders — Stats: team–injury"
sidebar_label: "Stats: team–injury"
sidebar_position: 5
description: "WNBA dataset loaders — Stats: team–injury — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WNBA dataset loaders — Stats: team–injury

## load_wnba_stats_team_strength

Release: [wnba_stats_team_strength](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_team_strength) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_team_strength/team_strength_{season}.parquet`

:::caution[Coverage]
One row per (season, team), regular season only: possession-adjusted offensive, defensive and net ratings (a ridge regression with a home-court term), strength of schedule and of victory, pace and the four factors for and against, built by sportsdataverse.wnba.wnba_team_strength from the WNBA Stats possessions and schedules. Every metric carries _rank (1 = best), _pct (percentile) and _n (its sample). season is the calendar year. The current season is as of the last nightly refresh.
:::

### Returns {#load_wnba_stats_team_strength-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (calendar year). |
| `team_id` | Int64 | stats.wnba.com team id (e.g. 1611661313 = New York Liberty). |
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
| `pace` | Float64 | Possessions per 40 minutes, computed from the possessions and their game clock. |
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
| `off_rtg_rank` | Float64 | Rank of off_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose off_rtg_n is at least 660 offensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `def_rtg_rank` | Float64 | Rank of def_rtg within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose def_rtg_n is at least 810 defensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `net_rtg_rank` | Float64 | Rank of net_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose net_rtg_n is at least 840 possessions (offense plus defense) (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `pace_rank` | Float64 | Rank of pace within the season, 1 = fastest. Among teams with at least half the most games played and pace_n of at least 7. |
| `efg_pct_rank` | Float64 | Rank of efg_pct within the season, 1 = best. Among teams with at least half the most games played and efg_pct_n of at least 750. |
| `tov_pct_rank` | Float64 | Rank of tov_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose tov_pct_n is at least 1,100 offensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `orb_pct_rank` | Float64 | Rank of orb_pct within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose orb_pct_n is at least 220 offensive-rebound chances (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `ft_rate_rank` | Float64 | Rank of ft_rate within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose ft_rate_n is at least 720 field-goal attempts (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_efg_pct_rank` | Float64 | Rank of opp_efg_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_efg_pct_n is at least 1,300 opponent field-goal attempts (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_tov_pct_rank` | Float64 | Rank of opp_tov_pct within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_tov_pct_n is at least 350 defensive possessions (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_orb_pct_rank` | Float64 | Rank of opp_orb_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_orb_pct_n is at least 860 opponent offensive-rebound chances (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_ft_rate_rank` | Float64 | Rank of opp_ft_rate within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_ft_rate_n is at least 880 opponent field-goal attempts (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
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
load_wnba_stats_team_strength(seasons=2026)
```

## load_wnba_stats_gravity

Release: [wnba_stats_gravity](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_gravity) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_gravity/gravity_{season}.parquet`

:::caution[Coverage]
One row per qualified player per season type from stats.wnba.com's gravityleaders endpoint, built by wehoop-wnba-stats-data; columns match load_nba_stats_gravity. The endpoint filters to qualified players server-side, so a missing player was below the bar. Published for seasons 2025-2026 (calendar-year seasons; earlier seasons answer HTTP 500), regular season and playoffs; a season with no asset is skipped. Ids are returned as published (no casts).
:::

### Returns {#load_wnba_stats_gravity-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its calendar year (2026 = the 2026 WNBA season), equal to the loader's seasons argument and the asset filename (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs. |
| `player_id` | Int64 | stats.wnba.com person id of the player (Int64); joins player_id / person_id in the other wnba_stats_* loaders. |
| `first_name` | String | Player's first name, as the wnba.com feed spells it. |
| `last_name` | String | Player's last name, as the wnba.com feed spells it. |
| `jersey_num` | String | Player's jersey number. |
| `team_id` | Int64 | stats.wnba.com team id of the player's team (Int64, e.g. 1611661313 = New York Liberty). |
| `team_abbreviation` | String | Three-letter abbreviation of the player's team ("NYL"). |
| `team_name` | String | Nickname of the player's team. |
| `team_city` | String | City or region of the player's team. |
| `frames` | Int64 | Tracking frames counted for the player; the four `*frames` columns below sum to it. |
| `gravity_score` | Float64 | Gravity score: wnba.com's model of how much defensive attention the player draws (higher = pulls defenders toward them; can be negative). Unpublished formula. |
| `avg_gravity_score` | Float64 | wnba.com's averaged gravity score, a second aggregation of the same measure; its weighting is not published. |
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
load_wnba_stats_gravity(seasons=2026)
```

## load_wnba_stats_transactions

Release: [wnba_stats_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_transactions/wnba_transactions_{season}.parquet`

:::caution[Coverage]
The WNBA's own transaction log: signings, waivers, trades, drafts, releases and waiver claims, one row per player moved. The league serves the current season only, so the table starts on April 3, 2026 and grows from there. Qualifying offers, options, suspensions and activations are under Other, spelled out in transaction_description. load_wnba_transactions reads ESPN's feed, a different source. Built daily, all year, by hoopR-nba-stats-data.
:::

### Returns {#load_wnba_stats_transactions-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), the calendar year. |
| `transaction_date` | Date | Day the league dates the move (Date). |
| `transaction_id` | String | The league's id of the move, its kind and a number ("Trade 20263000"). Not unique: a trade is one id with a row per player. |
| `transaction_type` | String | Kind of move, as the league writes it: Signing, Waive, Trade, Drafted, Expansion Drafted, Released, ClaimedOffWaivers or Other. |
| `transaction_description` | String | The league's text on the move. |
| `team_id` | Int64 | WNBA Stats team id of the team that made the move or received the player (Int64). |
| `team_slug` | String | That team's short name in the league's site addresses. |
| `other_team_id` | Int64 | Id of the other team, where the log names one (Int64). |
| `player_id` | Int64 | WNBA Stats player id (Int64). |
| `player_slug` | String | The player's name in the league's site addresses. |

```python
load_wnba_stats_transactions(seasons=2026)
```

## load_wnba_stats_referee_assignments

Release: [wnba_stats_referee_assignments](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_referee_assignments) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_referee_assignments/referee_assignments_{season}.parquet`

:::caution[Coverage]
One row per official per WNBA game, the crew the league announced that day, in the league's crew order, from May 22, 2018 on. A late change can differ from load_wnba_stats_officials, which has the officials of the box score. Built by wehoop-wnba-stats-data from official.nba.com.
:::

### Returns {#load_wnba_stats_referee_assignments-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), the calendar year. |
| `season_type_id` | String | Season type code (String): "2" regular season, "4" playoffs. |
| `game_id` | String | WNBA Stats game id (String, 10 characters, e.g. 1022600001). |
| `game_date` | Date | Date the game was played (Date, US Eastern). |
| `home_team_id` | Int64 | Home team's id at the league's stats site (Int64). |
| `away_team_id` | Int64 | Away team's id at the league's stats site (Int64). |
| `home_team_abbr` | String | Home team's three-letter code. |
| `away_team_abbr` | String | Away team's three-letter code. |
| `crew_position` | Int64 | Place in the league's crew list, 1 to 4. The first is the crew chief by custom and the fourth the alternate; the source does not name the roles. |
| `official_id` | Int64 | WNBA Stats id of the official (Int64). |
| `official_name` | String | The official's full name. |
| `jersey_num` | String | The official's jersey number. |

```python
load_wnba_stats_referee_assignments(seasons=2026)
```

## load_wnba_stats_injury_report

Release: [wnba_stats_injury_report](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_injury_report) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_injury_report/injury_report_{season}.parquet`

:::caution[Coverage]
The WNBA's official injury report since the first on May 7, 2026: one version per change, with a few unchanged ones at midnight. A player repeats once per version. For the final word keep the rows of the last report_datetime of each game_date and report_matchup, not of each team or player: a later version can drop a player, and a team missing from a game's last version listed nobody. load_wnba_injuries reads ESPN's feed, a different source. Built by wehoop-wnba-stats-data.
:::

### Returns {#load_wnba_stats_injury_report-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), the calendar year. |
| `report_datetime` | Datetime(time_unit='us', time_zone=None) | Publish time of the report version the row comes from (US Eastern, naive). |
| `game_date` | Date | Game date as the report prints it (Date, US Eastern). |
| `game_time` | String | Tip time as the report prints it ("07:30 (ET)", no AM/PM). |
| `report_matchup` | String | Game as the report prints it, away@home codes ("CON@NYL"). |
| `away_team_abbr` | String | Away team's code as the report prints it. |
| `home_team_abbr` | String | Home team's code as the report prints it. |
| `team` | String | Team the listing belongs to, full name as printed ("Connecticut Sun"). |
| `report_player_name` | String | Player as the report prints it, "Last, First"; null on a team's NOT YET SUBMITTED row. |
| `current_status` | String | Listed status in that version: Available, Probable, Questionable, Doubtful or Out; null on a NOT YET SUBMITTED row. |
| `reason` | String | Reason as printed; "NOT YET SUBMITTED" for a team that had not filed by that version. |
| `category` | String | Kept for the same shape as load_nba_stats_injury_report; the WNBA's report has no such column, so it is null. |
| `previous_status` | String | Kept for the same shape as load_nba_stats_injury_report; the WNBA's report has no such column, so it is null. |
| `game_id` | String | WNBA Stats game id, joined on the game date and codes; null where no game matched. |
| `team_id` | Int64 | WNBA Stats team id of the listing's team (Int64). |
| `person_id` | Int64 | WNBA Stats player id matched from the printed name (Int64; see match_method); null when unmatched. |
| `match_method` | String | How person_id was matched: exact (full name on the team's box scores that season), roster (name on the team's roster), or null. |

```python
load_wnba_stats_injury_report(seasons=2026)
```
