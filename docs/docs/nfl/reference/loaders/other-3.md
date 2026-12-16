---
title: "NFL dataset loaders — Other: rolling_windows–rushing"
sidebar_label: "Other: rolling_windows–rushing"
sidebar_position: 12
description: "NFL dataset loaders — Other: rolling_windows–rushing — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Other: rolling_windows–rushing

## load_nfl_rolling_windows

Release: [nfl_rolling_windows](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_rolling_windows) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_rolling_windows/rolling_windows_{season}.parquet`

:::caution[Coverage]
One row per (entity, window_unit, metric, window_n): a player's last-N dropbacks / targets / carries or a team's last-N plays, EPA per play and success rate against the previous N, the season start and the career baseline, from sdv-py's rolling_windows over every espn_nfl_pbp season 2002..season (nfl-data espn stage 64), scrimmage plays on downs 1-4 with an EPA, regular season + postseason, Pro Bowl excluded. Published 2002-2026, each computed through the season's last game in the pbp (as_of_date); a season with no asset raises NoDataError. team_id (an ESPN team id, published as String) is cast to Int64; entity_id (ESPN athlete or team id) stays String, as rolling_windows emits it.
:::

### Returns {#load_nfl_rolling_windows-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) the rows run through; only entities with an event in this season appear. |
| `entity_type` | String | 'player' (dropback, target and carry windows) or 'team' (play windows). |
| `entity_id` | String | ESPN athlete id on player rows, ESPN team id on team rows; String, as published and as rolling_windows emits it. |
| `entity_name` | String | Name on the entity's latest event: the player's name as the ESPN pbp carries it (e.g. 'Josh Allen') or the team's display name (e.g. 'Atlanta Falcons'). |
| `team_id` | Int64 | ESPN team id of the offense on the entity's latest event, so a traded player carries his current team (published as String, cast to Int64); equals entity_id on team rows. |
| `metric` | String | Value the window averages: 'epa' (EPA per event) or 'success_rate' (share of events that are an EPA success, the pbp's EPA_success flag). |
| `window_unit` | String | Event the window counts: 'dropback' (the pbp's pass flag, sacks included), 'target', 'carry' (the pbp's rush flag) or 'play' (every counted offensive play of a team). |
| `window_n` | Int64 | Window size in window_unit events: dropback 50 / 100 / 300, target 30 / 60, carry 50 / 100, play 150 / 300 (sdv-py rolling_windows.WINDOWS). |
| `cur` | Float64 | Mean of the entity's last window_n events through the season (over fewer when the history is shorter; see n). |
| `prev` | Float64 | Mean of the window_n events immediately before cur's window; null unless a full window of earlier history (back to 2002) exists. |
| `season_start` | Float64 | Mean of the window_n events immediately before the season began, the entity's form entering it (no event of this season); null unless that full window exists. |
| `career_baseline` | Float64 | Mean of every event before cur's window back to 2002, this season's earlier events included; null unless at least window_n such events exist. |
| `delta_prev` | Float64 | cur minus prev, rounded to 12 decimals; null when prev is. |
| `delta_season` | Float64 | cur minus season_start, rounded to 12 decimals; null when season_start is. |
| `delta_career` | Float64 | cur minus career_baseline, rounded to 12 decimals; null when career_baseline is. |
| `delta_prev_rank` | Int64 | Rank of delta_prev among qualified rows with a prev that share entity_type, window_unit, window_n and metric (1 = biggest riser, ties share the lowest rank); null otherwise. |
| `n` | Int64 | Events in cur's window: window_n, or fewer when the entity's history is shorter. |
| `qualified` | Boolean | True when n equals window_n (the window is full); filter on it before building a hottest list. |
| `last_event_date` | Date | Date of the entity's latest event: its game's kickoff day in US/Eastern (from nfl-raw's ESPN crosswalk). |
| `as_of_date` | Date | Date of the season's latest event (US/Eastern kickoff day), the cutoff every row is computed through; one value per asset. |

```python
load_nfl_rolling_windows(seasons=2026)
```

## load_nfl_rushing

Release: [nfl_rushing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_rushing) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_rushing/rushing_{season}.parquet`

:::caution[Coverage]
One row per rusher per team per regular season (a player traded mid-season has a row for each team): carries, EPA, yards, yardage tiers, stuff rate, a one-score split and the spread of his per-game EPA, with a rank, percentile and position-group percentile for each leaderboard metric (nfl-data stage 06 over nfl_model_pbp). Carries are designed rushes on pass / run scrimmage plays that stood; a QB scramble is a dropback and is not here. Ranks and percentiles are among qualifiers, 6.25 carries per team game. Published 1999-2026; a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_rushing-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | ESPN team id (Int64) of the team the player's plays were for, via nfl-data's vendored crosswalk; a player traded mid-season has one row per team. |
| `pos_team` | String | nflverse abbreviation of that team from the vendored 32-team crosswalk (the current franchise: a relocated club's old seasons read LV, LAC, LA). |
| `team_name` | String | Team name from the vendored crosswalk (captured 2026-09-09), today's name rather than the season's (e.g. 'Houston Texans'). |
| `division` | String | Division of the team (e.g. 'AFC South') from the vendored crosswalk: today's alignment, not re-dated for 1999-2001. |
| `conference` | String | 'AFC' or 'NFC' from the vendored crosswalk (today's alignment). |
| `season` | Int64 | Season (START year, Int64), regular season only. |
| `player_id` | String | nflverse gsis id of the rusher (String, e.g. '00-0039373'). |
| `rusher_player_name` | String | nflfastR's short name of the rusher (e.g. 'A.Estime'), the first non-null on his carries for this team. |
| `plays` | UInt32 | Carries: designed rushes (nflfastR rush_attempt, QB scrambles excluded since they count as dropbacks) on scrimmage plays that stood, for this team. |
| `games` | UInt32 | Games in which the player had a carry for this team. |
| `team_games` | UInt32 | Games in which the team had a carry in this table, i.e. its regular-season games played; the qualifier gate's denominator. |
| `TEPA` | Float64 | Total EPA summed over the player's carries. |
| `EPAplay` | Float64 | EPA per carry (TEPA / carries). |
| `yards` | Float64 | Rushing yards on the player's carries (nflfastR rushing_yards, yards_gained where that is null). |
| `success` | Float64 | Share (0-1) of the player's carries with EPA > 0. |
| `rushing_td` | Float64 | Rushing touchdowns: carries that were rushing touchdowns (nflfastR rush_touchdown). |
| `fumbles` | Float64 | Carries on which nflfastR's fumble flag is set (a fumble occurred on the play; the flag does not say who fumbled). |
| `playsgame` | Float64 | Carries per game (plays / games). |
| `EPAgame` | Float64 | EPA per game (TEPA / games, the games he had a carry in). |
| `yardsplay` | Float64 | Rushing yards per carry (yards / plays). |
| `yardsgame` | Float64 | Rushing yards per game (yards / games). |
| `dispersion_games` | Int64 | Games with at least one carry by the player for this team: the sample behind the five dispersion columns (equal to games in this league). |
| `EPAplay_sd` | Float64 | Population sd (ddof = 0) of the player's per-game EPA per carry (a game's EPA sum over his carries that game, divided by them) across dispersion_games; null under 3 games. |
| `EPAplay_p10` | Float64 | Floor: 10th percentile of the player's per-game EPA per carry across dispersion_games, linear interpolation (R type 7); null under 3 games. |
| `EPAplay_p90` | Float64 | Ceiling: 90th percentile of the player's per-game EPA per carry across dispersion_games, linear interpolation (R type 7); null under 3 games. |
| `boom_rate` | Float64 | Share of dispersion_games in which his EPA per carry was more than one EPAplay_sd ABOVE his own unweighted per-game mean (not EPAplay); strict, so equal games are neither. Null under 3 games. |
| `bust_rate` | Float64 | Share of dispersion_games in which his EPA per carry was more than one EPAplay_sd BELOW his own unweighted per-game mean (not EPAplay); strict. Null under 3 games. |
| `line_yards_share` | Float64 | Share (0-1) of his carries that gained 4 or fewer yards, losses included (Football Outsiders' line cut-point); the three tier shares sum to 1. |
| `second_level_share` | Float64 | Share (0-1) of his carries that gained 5-10 yards (Football Outsiders' second level). |
| `open_field_share` | Float64 | Share (0-1) of his carries that gained 11 or more yards (Football Outsiders' open field). |
| `stuff_rate` | Float64 | Share (0-1) of his carries for 0 or fewer yards; low is good. |
| `EPAplay_one_score` | Float64 | EPA per carry with the score within 8 points at the snap (nflfastR score_differential, the offense's margin before the play); null with no such carry. |
| `EPAplay_one_score_n` | Int64 | Carries behind EPAplay_one_score (score within 8 at the snap). |
| `EPAplay_not_one_score` | Float64 | EPA per carry with the score margin over 8 points at the snap; null with no such carry. |
| `EPAplay_not_one_score_n` | Int64 | Carries behind EPAplay_not_one_score; the two _n columns sum to plays. |
| `TEPA_rank` | Float64 | Rank of total EPA among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `EPAgame_rank` | Float64 | Rank of EPA per game among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `EPAplay_rank` | Float64 | Rank of EPA per carry among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `success_rank` | Float64 | Rank of success rate among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `plays_rank` | Float64 | Rank of carries among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `yards_rank` | Float64 | Rank of rushing yards among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `rushing_td_rank` | Float64 | Rank of rushing touchdowns among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `fumbles_rank` | Float64 | Rank of fumbles (carries with a fumble) among this season's qualifiers (carries >= 6.25 x team_games), 1 = lowest (low is good), ties averaged; null for a non-qualifier or a null metric. |
| `yardsplay_rank` | Float64 | Rank of yards per carry among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `yardsgame_rank` | Float64 | Rank of yards per game among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `boom_rate_rank` | Float64 | Rank of boom rate among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `stuff_rate_rank` | Float64 | Rank of stuff rate among this season's qualifiers (carries >= 6.25 x team_games), 1 = lowest (low is good), ties averaged; null for a non-qualifier or a null metric. |
| `TEPA_pct` | Float64 | Percentile (0-100) of total EPA among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `EPAgame_pct` | Float64 | Percentile (0-100) of EPA per game among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `EPAplay_pct` | Float64 | Percentile (0-100) of EPA per carry among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `success_pct` | Float64 | Percentile (0-100) of success rate among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `plays_pct` | Float64 | Percentile (0-100) of carries among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `yards_pct` | Float64 | Percentile (0-100) of rushing yards among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `rushing_td_pct` | Float64 | Percentile (0-100) of rushing touchdowns among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `fumbles_pct` | Float64 | Percentile (0-100) of fumbles (carries with a fumble) among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = a lower value (low is good). Null for a non-qualifier. |
| `yardsplay_pct` | Float64 | Percentile (0-100) of yards per carry among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `yardsgame_pct` | Float64 | Percentile (0-100) of yards per game among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `boom_rate_pct` | Float64 | Percentile (0-100) of boom rate among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `stuff_rate_pct` | Float64 | Percentile (0-100) of stuff rate among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = a lower value (low is good). Null for a non-qualifier. |
| `EPAplay_n` | Int64 | Sample size behind EPAplay: the player's carries (0 where EPAplay is null). |
| `success_n` | Int64 | Sample size behind success: the player's carries (0 where success is null). |
| `yardsplay_n` | Int64 | Sample size behind yardsplay: the player's carries (0 where yardsplay is null). |
| `EPAgame_n` | Int64 | Sample size behind EPAgame: the games he had a carry in (0 where EPAgame is null). |
| `yardsgame_n` | Int64 | Sample size behind yardsgame: the games he had a carry in (0 where yardsgame is null). |
| `playsgame_n` | Int64 | Sample size behind playsgame: the games he had a carry in (0 where playsgame is null). |
| `fbs_class` | String | Always 'NFL': the college tables' Power / Group classification column, kept so a filter shared with the college tables works. |
| `position_group` | String | Position group from the season's nflverse roster (load_nfl_rosters position, joined on the gsis id): 'QB', 'RB' (RB and FB), 'WR', 'TE' or 'other'; null when the player has no roster row or is listed under two groups. |
| `TEPA_pos_pct` | Float64 | Percentile (0-100) of total EPA among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `EPAgame_pos_pct` | Float64 | Percentile (0-100) of EPA per game among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `EPAplay_pos_pct` | Float64 | Percentile (0-100) of EPA per carry among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `success_pos_pct` | Float64 | Percentile (0-100) of success rate among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `plays_pos_pct` | Float64 | Percentile (0-100) of carries among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `yards_pos_pct` | Float64 | Percentile (0-100) of rushing yards among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `rushing_td_pos_pct` | Float64 | Percentile (0-100) of rushing touchdowns among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `fumbles_pos_pct` | Float64 | Percentile (0-100) of fumbles (carries with a fumble) among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = a lower value (low is good). Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `yardsplay_pos_pct` | Float64 | Percentile (0-100) of yards per carry among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `yardsgame_pos_pct` | Float64 | Percentile (0-100) of yards per game among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `boom_rate_pos_pct` | Float64 | Percentile (0-100) of boom rate among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `stuff_rate_pos_pct` | Float64 | Percentile (0-100) of stuff rate among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = a lower value (low is good). Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |

```python
load_nfl_rushing(seasons=2026)
```
