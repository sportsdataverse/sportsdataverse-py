---
title: "NFL dataset loaders — Other: rushing–special_teams"
sidebar_label: "Other: rushing–special_teams"
sidebar_position: 17
description: "NFL dataset loaders — Other: rushing–special_teams — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Other: rushing–special_teams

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

## load_nfl_futures

Release: [espn_nfl_futures](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_futures) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_futures/futures_{season}.parquet`

:::caution[Coverage]
ESPN's NFL futures board as captured daily: one row per (snapshot day, market, sportsbook, player or team). Markets cover the Super Bowl, conferences, divisions, making the playoffs, awards and season leaders; every price so far is DraftKings'. A market still open repeats on every as_of_date, so filter to one snapshot before counting. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history, so 2026 is the first season.
:::

### Returns {#load_nfl_futures-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). A market still open repeats on every snapshot, so filter to one as_of_date before counting rows. |
| `league` | String | League code ("nfl" on every row). |
| `season` | Int64 | Season the market belongs to (Int64), keyed by its starting calendar year (2026 for the 2026-27 season). |
| `future_id` | Int64 | ESPN id of the futures market (Int64); with as_of_date, provider_id and the athlete or team id it keys the row. |
| `future_name` | String | Name of the futures market as ESPN writes it. |
| `provider_id` | Int64 | ESPN id of the sportsbook that set the price (Int64; 100 = DraftKings). |
| `provider_name` | String | Name of the sportsbook that set the price. |
| `athlete_id` | Int64 | ESPN athlete id of the player the price is for (Int64); null in a team market. |
| `team_id` | Int64 | ESPN team id the price is for (Int64); null in a player market. |
| `value` | String | American price as ESPN writes it, a signed string ("+50000", "-150"). |
| `odds_american` | Int64 | value as a number (Int64): the profit on a 100 stake when positive, the stake that wins 100 when negative. |

```python
load_nfl_futures(seasons=2026)
```

## load_nfl_coaches

Release: [espn_nfl_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_coaches) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_coaches/coaches_{season}.parquet`

:::caution[Coverage]
ESPN's NFL head coaches as captured daily: one row per (snapshot day, team), 32 a day. A change of coach shows as a new coach_id from one as_of_date to the next. Snapshots start on December 16, 2026 and are only added to; ESPN lists the current coach, so nothing before that day is dated here.
:::

### Returns {#load_nfl_coaches-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). Every team repeats on every snapshot, so filter to one as_of_date for the current list. |
| `league` | String | League code ("nfl" on every row). |
| `season` | Int64 | Season of the snapshot (Int64), keyed by its starting calendar year (2026 for the 2026-27 season). |
| `coach_id` | Int64 | ESPN coach id (Int64). |
| `first_name` | String | Coach's first name. |
| `last_name` | String | Coach's last name. |
| `team_id` | Int64 | ESPN team id of the team they coach (Int64); joins to the ESPN NFL teams and schedule datasets. |
| `experience` | Int64 | Years of head-coaching experience as ESPN lists it (Int64). |

```python
load_nfl_coaches(seasons=2026)
```

## load_nfl_odds

Release: [yahoo_nfl_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nfl_odds) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/yahoo_nfl_odds/odds_{season}.parquet`

:::caution[Coverage]
Yahoo's NFL betting lines as captured daily: one row per (snapshot day, game, bet, option), covering money lines, spreads and totals with the share of wagers on each side where Yahoo gives it. An open bet repeats on every as_of_date. Snapshots start on December 16, 2026 and are only added to, so 2026 is the first season. For one closing line per game across seasons use the spread columns of load_nfl_schedule.
:::

### Returns {#load_nfl_odds-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). An open bet repeats on every snapshot, so filter to one as_of_date before counting. |
| `league` | String | League code ("nfl" on every row). |
| `yahoo_game_id` | String | Yahoo game id, "nfl.g." and a number ("nfl.g.20261220020"). |
| `game_status` | String | Yahoo's status of the game at the snapshot: PREGAME or FINAL. |
| `start_time` | Datetime(time_unit='us', time_zone='UTC') | Scheduled start of the game, in UTC (Datetime). |
| `season` | Int64 | Season of the game (Int64), keyed by its starting calendar year (2026 for the 2026-27 season). |
| `yahoo_home_team_id` | String | Yahoo team id of the home team ("nfl.t.2"). |
| `yahoo_away_team_id` | String | Yahoo team id of the away team ("nfl.t.13"). |
| `espn_home_team_id` | Int64 | ESPN team id of the home team (Int64), from the number in Yahoo's id: the two sources number the teams alike. |
| `espn_away_team_id` | Int64 | ESPN team id of the away team (Int64), from the number in Yahoo's id: the two sources number the teams alike. |
| `bet_id` | Int64 | Yahoo id of the bet (Int64); a bet holds two options. |
| `bet_type` | String | MONEY_LINE, SPREAD or OVER_UNDER. |
| `bet_status` | String | AVAILABLE while the bet is offered, CLOSED after. |
| `bet_event_state` | String | Whether the bet is on the game before it starts (PREGAME) or while it is played (LIVE). |
| `provider` | String | Source of the price as Yahoo names it ("ACTION_NETWORK"). |
| `option_id` | Int64 | Yahoo id of the option within the bet (Int64); with as_of_date, yahoo_game_id and bet_id it keys the row. |
| `option_name` | String | The option as Yahoo writes it: the team, with its points in a spread, or the over or under and its total. |
| `yahoo_option_team_id` | String | Yahoo team id the option is on; null in an OVER_UNDER bet. |
| `espn_option_team_id` | Int64 | ESPN team id the option is on (Int64); null in an OVER_UNDER bet. |
| `option_key` | String | "over" or "under" in an OVER_UNDER bet, "points" in a SPREAD; null in a MONEY_LINE. |
| `option_value` | Float64 | Points of a SPREAD option (negative for the favorite) or the total of an OVER_UNDER; null in a MONEY_LINE. |
| `odds_american` | Int64 | American price of the option (Int64). |
| `odds_decimal` | Float64 | Decimal price of the option: what a stake of 1 returns, stake included. |
| `wager_percentage` | Float64 | Share of the wagers on this option, 0 to 100, the two options of a bet adding to 100; null on many bets. |

```python
load_nfl_odds(seasons=2026)
```

## load_nfl_yahoo_injuries

Release: [yahoo_nfl_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nfl_injuries) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/yahoo_nfl_injuries/injuries_{season}.parquet`

:::caution[Coverage]
Yahoo's NFL injury list as captured daily: one row per (snapshot day, player). An injury that stays listed repeats on every as_of_date, so filter to one snapshot for the current list. Snapshots start on December 16, 2026 and are only added to, so 2026 is the first season. load_nfl_injuries is nflverse's table of the official weekly reports, 2009 on, with practice status.
:::

### Returns {#load_nfl_yahoo_injuries-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). A listed injury repeats on every snapshot. |
| `league` | String | League code ("nfl" on every row). |
| `yahoo_team_id` | String | Yahoo team id ("nfl.t.2"). |
| `espn_team_id` | Int64 | ESPN team id (Int64), from the number in Yahoo's id: the two sources number the teams alike. |
| `team_abbreviation` | String | Abbreviation of the player's team. |
| `team_display_name` | String | Full name of the player's team. |
| `yahoo_player_id` | String | Yahoo player id ("nfl.p.30772"). |
| `player_display_name` | String | Player's full name as Yahoo writes it, such as D'Ernest Johnson. |
| `player_position` | String | Player's position. |
| `injury_type_id` | String | Yahoo's status code: "Q" questionable, "D" doubtful, "O" out, "IR" and "IR_R" injured reserve, "PUP_R" physically unable to perform, "NFI_R" non-football injury, "SUSP" suspended, "NA" inactive (a code, not a missing value). |
| `injury_type_name` | String | The status in words, as Yahoo writes it. |
| `injury_description` | String | Body part or reason, as Yahoo writes it. |
| `injury_start_date` | Date | Day Yahoo dates the injury or status from (Date). |

```python
load_nfl_yahoo_injuries(seasons=2026)
```

## load_nfl_transactions

Release: [yahoo_nfl_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nfl_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/yahoo_nfl_transactions/transactions_{season}.parquet`

:::caution[Coverage]
Yahoo's NFL transaction pages: one row per (transaction, club page that lists it), covering signings, releases, trades, waiver claims, practice squad and injured reserve moves. A move between two clubs is on both clubs' pages, so it has two rows with different yahoo_team_id; to count it once, keep one row per transaction_date, yahoo_player_id, type_id, yahoo_team_from_id and yahoo_team_to_id. Rows are kept after they leave Yahoo's page. The 2026 file starts on February 8, 2026, and 2026 is the first season.
:::

### Returns {#load_nfl_transactions-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day the transaction was last seen in Yahoo's feed (Date, UTC); not the day it happened, which is transaction_date. |
| `league` | String | League code ("nfl" on every row). |
| `transaction_date` | Date | Day of the transaction (Date). |
| `yahoo_team_id` | String | Yahoo id of the team whose page lists the transaction ("nfl.t.2"). |
| `espn_team_id` | Int64 | ESPN id of the team whose page lists the transaction (Int64), from the number in Yahoo's id: the two sources number the teams alike. |
| `yahoo_team_from_id` | String | Yahoo id of the team the player left; null when they came from no team, and equal to yahoo_team_to_id for a move within one club. |
| `yahoo_team_to_id` | String | Yahoo id of the team the player joined; null when they went to no team. |
| `type_id` | String | Yahoo id of the transaction type ("nfl.trans_type.42"). |
| `type_short_name` | String | Short name of the transaction type. |
| `type_name` | String | Full name of the transaction type. |
| `comment` | String | Yahoo's note on the transaction, when it has one. |
| `yahoo_player_id` | String | Yahoo player id ("nfl.p.30772"). |
| `player_display_name` | String | Player's full name as Yahoo writes it, such as D'Ernest Johnson. |
| `player_position` | String | Player's position. |
| `transaction_key` | String | Key of the row: a SHA-1 hash of transaction_date, yahoo_team_id, yahoo_player_id and type_id. It keeps a transaction seen on several days to one row. |

```python
load_nfl_transactions(seasons=2026)
```

## load_nfl_paper_index_games

Release: [nfl_paper_index_games](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_paper_index_games) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_paper_index_games/paper_index_games_{season}.parquet`

:::caution[Coverage]
One row per (game, team), two per game: the Paper Index (the win share each team's play deserved) and the eight margins it is fitted on, built from ESPN's plays. Games need at least 20 scrimmage snaps on both sides. Shares are fitted on who won, so read them as a description of a finished game, not as a forecast; paper_index_span says which seasons the fit saw. Published 2002-2026.
:::

### Returns {#load_nfl_paper_index_games-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id, typed as the released pbp's game_id (Int64 in espn_cfb_pbp and espn_nfl_pbp). |
| `team_id` | Int64 | ESPN id of the team the row describes, typed as the released pbp's pos_team_id (Int64 in espn_cfb_pbp and espn_nfl_pbp). |
| `season` | Int64 | Season of the game, as the pbp keys it (CFB and NFL starting year). |
| `season_type` | Int64 | ESPN season type of the game (seasonType): 1 preseason (2026 file only), 2 regular season, 3 postseason. |
| `week` | Int64 | ESPN week number of the game within its season type. |
| `won` | Boolean | Whether the team outscored its opponent (final score from the game's last play). |
| `paper_share` | Float64 | The team's Paper Index share in [0, 1]: its deserved-win probability from the eight margins through the league's fitted intercept-free logistic. |
| `opp_share` | Float64 | The opponent's Paper Index share; paper_share + opp_share = 1. |
| `success_margin` | Float64 | Team EPA success rate minus the opponent's, over scrimmage snaps. |
| `explosive_margin` | Float64 | Team explosive-play rate (EPA_explosive) minus the opponent's, over scrimmage snaps. |
| `explosive_epa_margin` | Float64 | Team explosiveness (mean EPA per successful snap) minus the opponent's. |
| `opp_conversion_margin` | Float64 | Team scoring-opportunity conversion (share of opportunity drives that scored; 0.5 with no opportunities) minus the opponent's. |
| `pts_per_opp_margin` | Float64 | Team points per scoring opportunity minus the opponent's (NFL counts made field goals; no opportunities takes the league's train-season average). |
| `field_position_margin` | Float64 | Expected points of the team's average drive start on the league's bundled EP-by-yardline curve minus the opponent's. |
| `havoc_margin` | Float64 | Havoc rate the team's defense created (havoc allowed on opponent snaps) minus the havoc rate its offense allowed. |
| `turnovers_margin` | Float64 | Turnovers the opponent's offense committed minus the team's. |
| `paper_index_span` | String | How the season relates to the fit: "train" (2016-2021), "holdout" (2022-2025) or "out_of_span". |

```python
load_nfl_paper_index_games(seasons=2025)
```

## load_nfl_event_odds

Release: [espn_nfl_event_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_event_odds) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_event_odds/event_odds_{season}.parquet`

:::caution[Coverage]
ESPN's NFL pregame betting lines as captured daily: one row per (snapshot day, game, sportsbook) with the moneyline, spread and total, each as opened and as it stood at the snapshot. Every line so far is DraftKings'. A game still to be played repeats on every as_of_date. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history. seasons is the starting calendar year; the file has no season column.
:::

### Returns {#load_nfl_event_odds-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). A game still to be played repeats on every snapshot, so filter to one as_of_date, or keep the last one per event_id, before counting games. |
| `league` | String | League code ("nfl" on every row). |
| `event_id` | Int64 | ESPN event (game) id (Int64). |
| `event_date` | Datetime(time_unit='us', time_zone='UTC') | Scheduled start of the game (UTC). |
| `status_state` | String | State of the game at the snapshot; "pre" (not started) on every row so far. |
| `provider_id` | Int64 | ESPN id of the sportsbook (Int64; 100 = DraftKings). |
| `provider_name` | String | Name of the sportsbook; ESPN writes the same book as both "DraftKings" and "Draft Kings", so group on provider_id. |
| `details` | String | ESPN's short text of the line, naming the favorite (e.g. "CIN -8.5"). |
| `spread` | Float64 | Current spread from the home team's side, in points: negative when the home team is favored. |
| `over_under` | Float64 | Current over/under line for the total points. |
| `home_team_id` | Int64 | ESPN team id of the home team (Int64). |
| `away_team_id` | Int64 | ESPN team id of the away team (Int64). |
| `home_favorite` | Boolean | ESPN's flag that the home team is the favorite. |
| `away_favorite` | Boolean | ESPN's flag that the away team is the favorite. |
| `home_moneyline_open` | Int64 | American moneyline price on the home team when the book opened the game (Int64). |
| `home_moneyline_close` | Int64 | American moneyline price on the home team at the snapshot (Int64). ESPN calls the latest price the close, also before the game starts. |
| `away_moneyline_open` | Int64 | American moneyline price on the away team when the book opened the game (Int64). |
| `away_moneyline_close` | Int64 | American moneyline price on the away team at the snapshot (Int64). ESPN calls the latest price the close, also before the game starts. |
| `home_spread_open` | Float64 | Opening spread from the home team's side, in points; negative when the home team was favored. |
| `home_spread_close` | Float64 | Spread at the snapshot from the home team's side, in points; negative when the home team is favored. |
| `home_spread_odds_open` | Int64 | American price on the home team's side of the opening spread (Int64). |
| `home_spread_odds_close` | Int64 | American price on the home team's side of the spread at the snapshot (Int64). |
| `away_spread_odds_open` | Int64 | American price on the away team's side of the opening spread (Int64). |
| `away_spread_odds_close` | Int64 | American price on the away team's side of the spread at the snapshot (Int64). |
| `total_open` | Float64 | Opening over/under line for the total points. |
| `total_close` | Float64 | Over/under line for the total points at the snapshot. |
| `over_odds_open` | Int64 | American price on the over of the opening total (Int64). |
| `over_odds_close` | Int64 | American price on the over of the total at the snapshot (Int64). |
| `under_odds_open` | Int64 | American price on the under of the opening total (Int64). |
| `under_odds_close` | Int64 | American price on the under of the total at the snapshot (Int64). |

```python
load_nfl_event_odds(seasons=2026)
```

## load_nfl_adjusted_breakdowns

Release: [nfl_adjusted_breakdowns](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_adjusted_breakdowns) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_adjusted_breakdowns/adjusted_breakdowns_{season}.parquet`

:::caution[Coverage]
One row per team and regular season: EPA per play and success rate by down group and play type on offense and defense, raw and shrunk toward the league mean. The opponent-adjusted columns are null: no NFL breakdown passed the reliability rule. Built by nfl-data from ESPN's play-by-play; 1999 to 2002 come largely from nflverse-data plays (CC BY 4.0). season is the starting calendar year.
:::

### Returns {#load_nfl_adjusted_breakdowns-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its starting calendar year; regular season only. |
| `team_id` | Int64 | Team the row rates: the nflverse abbreviation (posteam / defteam), the character join key. |
| `pos_team` | String | Team abbreviation, the same value as team_id. |
| `team_name` | String | Team name, today's rather than the season's (e.g. 'Atlanta Falcons'). |
| `conference` | String | 'AFC' or 'NFC' (today's alignment). |
| `division` | String | Division of the team (e.g. 'NFC South'): today's alignment, not re-dated for 1999-2001. |
| `epa_all_off_raw` | Float64 | Raw EPA per play the offense gained on all downs (pass and rush plays outside garbage time). |
| `epa_all_off_adj` | Float64 | Always null: EPA per play on all downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_all_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on all downs, shrunk toward the league mean by n / (n + 357.0). |
| `epa_all_off_n` | UInt32 | Plays behind the offense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_all_off_rank` | Float64 | Rank of epa_all_off_shrunk (highest = 1, ties averaged). |
| `epa_all_def_raw` | Float64 | Raw EPA per play the defense allowed on all downs (pass and rush plays outside garbage time). |
| `epa_all_def_adj` | Float64 | Always null: EPA per play on all downs for the defense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_all_def_shrunk` | Float64 | Display value: the raw EPA per play the defense allowed on all downs, shrunk toward the league mean by n / (n + 867.2). |
| `epa_all_def_n` | UInt32 | Plays behind the defense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_all_def_rank` | Float64 | Rank of epa_all_def_shrunk (lowest = 1, ties averaged). |
| `success_all_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on all downs (pass and rush plays outside garbage time). |
| `success_all_off_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on all downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_all_off_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the offense gained on all downs, shrunk toward the league mean by n / (n + 361.4). |
| `success_all_off_n` | UInt32 | Plays behind the offense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `success_all_off_rank` | Float64 | Rank of success_all_off_shrunk (highest = 1, ties averaged). |
| `success_all_def_raw` | Float64 | Raw success rate (share of plays with positive EPA) the defense allowed on all downs (pass and rush plays outside garbage time). |
| `success_all_def_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on all downs for the defense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_all_def_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the defense allowed on all downs, shrunk toward the league mean by n / (n + 976.7). |
| `success_all_def_n` | UInt32 | Plays behind the defense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `success_all_def_rank` | Float64 | Rank of success_all_def_shrunk (lowest = 1, ties averaged). |
| `epa_early_down_off_raw` | Float64 | Raw EPA per play the offense gained on first and second downs (pass and rush plays outside garbage time). |
| `epa_early_down_off_adj` | Float64 | Always null: EPA per play on first and second downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_early_down_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on first and second downs, shrunk toward the league mean by n / (n + 399.4). |
| `epa_early_down_off_n` | UInt32 | Plays behind the offense values: its plays on first and second downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_early_down_off_rank` | Float64 | Rank of epa_early_down_off_shrunk (highest = 1, ties averaged). |
| `epa_early_down_def_raw` | Float64 | Raw EPA per play the defense allowed on first and second downs (pass and rush plays outside garbage time). |
| `epa_early_down_def_adj` | Float64 | Always null: EPA per play on first and second downs for the defense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_early_down_def_shrunk` | Float64 | Display value: the raw EPA per play the defense allowed on first and second downs, shrunk toward the league mean by n / (n + 951.8). |
| `epa_early_down_def_n` | UInt32 | Plays behind the defense values: its plays on first and second downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_early_down_def_rank` | Float64 | Rank of epa_early_down_def_shrunk (lowest = 1, ties averaged). |
| `epa_standard_down_off_raw` | Float64 | Raw EPA per play the offense gained on standard downs (pass and rush plays outside garbage time). |
| `epa_standard_down_off_adj` | Float64 | Always null: EPA per play on standard downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_standard_down_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on standard downs, shrunk toward the league mean by n / (n + 488.3). |
| `epa_standard_down_off_n` | UInt32 | Plays behind the offense values: its plays on standard downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_standard_down_off_rank` | Float64 | Rank of epa_standard_down_off_shrunk (highest = 1, ties averaged). |
| `epa_first_half_off_raw` | Float64 | Raw EPA per play the offense gained on first-half plays (pass and rush plays outside garbage time). |
| `epa_first_half_off_adj` | Float64 | Always null: EPA per play on first-half plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_first_half_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on first-half plays, shrunk toward the league mean by n / (n + 382.5). |
| `epa_first_half_off_n` | UInt32 | Plays behind the offense values: its first-half plays outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_first_half_off_rank` | Float64 | Rank of epa_first_half_off_shrunk (highest = 1, ties averaged). |
| `epa_pass_off_raw` | Float64 | Raw EPA per play the offense gained on pass plays outside garbage time. |
| `epa_pass_off_adj` | Float64 | Always null: EPA per play on pass plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_pass_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on pass plays, shrunk toward the league mean by n / (n + 262.7). |
| `epa_pass_off_n` | UInt32 | Plays behind the offense values: its pass plays outside garbage time (the n in the shrinkage). |
| `epa_pass_off_rank` | Float64 | Rank of epa_pass_off_shrunk (highest = 1, ties averaged). |
| `success_pass_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on pass plays outside garbage time. |
| `success_pass_off_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on pass plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_pass_off_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the offense gained on pass plays, shrunk toward the league mean by n / (n + 214.5). |
| `success_pass_off_n` | UInt32 | Plays behind the offense values: its pass plays outside garbage time (the n in the shrinkage). |
| `success_pass_off_rank` | Float64 | Rank of success_pass_off_shrunk (highest = 1, ties averaged). |
| `epa_rush_off_raw` | Float64 | Raw EPA per play the offense gained on rush plays outside garbage time. |
| `epa_rush_off_adj` | Float64 | Always null: EPA per play on rush plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_rush_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on rush plays, shrunk toward the league mean by n / (n + 404.0). |
| `epa_rush_off_n` | UInt32 | Plays behind the offense values: its rush plays outside garbage time (the n in the shrinkage). |
| `epa_rush_off_rank` | Float64 | Rank of epa_rush_off_shrunk (highest = 1, ties averaged). |
| `success_rush_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on rush plays outside garbage time. |
| `success_rush_off_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on rush plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_rush_off_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the offense gained on rush plays, shrunk toward the league mean by n / (n + 381.2). |
| `success_rush_off_n` | UInt32 | Plays behind the offense values: its rush plays outside garbage time (the n in the shrinkage). |
| `success_rush_off_rank` | Float64 | Rank of success_rush_off_shrunk (highest = 1, ties averaged). |
| `success_rush_def_raw` | Float64 | Raw success rate (share of plays with positive EPA) the defense allowed on rush plays outside garbage time. |
| `success_rush_def_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on rush plays for the defense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_rush_def_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the defense allowed on rush plays, shrunk toward the league mean by n / (n + 446.5). |
| `success_rush_def_n` | UInt32 | Plays behind the defense values: its rush plays outside garbage time (the n in the shrinkage). |
| `success_rush_def_rank` | Float64 | Rank of success_rush_def_shrunk (lowest = 1, ties averaged). |
| `epa_passing_down_off_raw` | Float64 | Raw EPA per play the offense gained on passing downs (pass and rush plays outside garbage time). |
| `epa_passing_down_off_adj` | Float64 | Always null: EPA per play on passing downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_passing_down_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on passing downs, shrunk toward the league mean by n / (n + 258.6). |
| `epa_passing_down_off_n` | UInt32 | Plays behind the offense values: its plays on passing downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_passing_down_off_rank` | Float64 | Rank of epa_passing_down_off_shrunk (highest = 1, ties averaged). |
| `explosive_rate_off_raw` | Float64 | Raw explosive-play rate (pass EPA at least 2.4, rush EPA at least 1.8) the offense gained on all downs (pass and rush plays outside garbage time). |
| `explosive_rate_off_adj` | Float64 | Always null: explosive-play rate (pass EPA at least 2.4, rush EPA at least 1.8) on all downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `explosive_rate_off_shrunk` | Float64 | Display value: the raw explosive-play rate (pass EPA at least 2.4, rush EPA at least 1.8) the offense gained on all downs, shrunk toward the league mean by n / (n + 1108.3). |
| `explosive_rate_off_n` | UInt32 | Plays behind the offense values: its plays on all downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `explosive_rate_off_rank` | Float64 | Rank of explosive_rate_off_shrunk (highest = 1, ties averaged). |
| `success_late_down_off_raw` | Float64 | Raw success rate (share of plays with positive EPA) the offense gained on third and fourth downs (pass and rush plays outside garbage time). |
| `success_late_down_off_adj` | Float64 | Always null: success rate (share of plays with positive EPA) on third and fourth downs for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `success_late_down_off_shrunk` | Float64 | Display value: the raw success rate (share of plays with positive EPA) the offense gained on third and fourth downs, shrunk toward the league mean by n / (n + 187.7). |
| `success_late_down_off_n` | UInt32 | Plays behind the offense values: its plays on third and fourth downs outside garbage time, pass and rush only (the n in the shrinkage). |
| `success_late_down_off_rank` | Float64 | Rank of success_late_down_off_shrunk (highest = 1, ties averaged). |
| `epa_q4_off_raw` | Float64 | Raw EPA per play the offense gained on fourth-quarter plays (pass and rush plays outside garbage time). |
| `epa_q4_off_adj` | Float64 | Always null: EPA per play on fourth-quarter plays for the offense is published raw. No NFL breakdown passed the pre-registered reliability rule for the opponent adjustment. |
| `epa_q4_off_shrunk` | Float64 | Display value: the raw EPA per play the offense gained on fourth-quarter plays, shrunk toward the league mean by n / (n + 281.9). |
| `epa_q4_off_n` | UInt32 | Plays behind the offense values: its fourth-quarter plays outside garbage time, pass and rush only (the n in the shrinkage). |
| `epa_q4_off_rank` | Float64 | Rank of epa_q4_off_shrunk (highest = 1, ties averaged). |

```python
load_nfl_adjusted_breakdowns(seasons=2026)
```

## load_nfl_special_teams_phase

Release: [nfl_special_teams_phase](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_special_teams_phase) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_special_teams_phase/special_teams_phase_{season}.parquet`

:::caution[Coverage]
One row per team and regular season: EPA by special-teams phase (field goals, punts, kickoffs and their returns) with ranks. Built by nfl-data from ESPN's play-by-play; 1999 to 2002 come largely from nflverse-data plays (CC BY 4.0). season is the starting calendar year.
:::

### Returns {#load_nfl_special_teams_phase-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its starting calendar year; regular season only. |
| `team_id` | Int64 | Team the row rates: the nflverse abbreviation (posteam / defteam), the character join key. |
| `pos_team` | String | Team abbreviation, the same value as team_id. |
| `team_name` | String | Team name, today's rather than the season's (e.g. 'Atlanta Falcons'). |
| `conference` | String | 'AFC' or 'NFC' (today's alignment). |
| `division` | String | Division of the team (e.g. 'NFC South'): today's alignment, not re-dated for 1999-2001. |
| `games` | UInt32 | Games the team appears in within the input plays (the per-game denominator): 17 for a full regular season. |
| `punt_n` | UInt32 | Opportunities in the phase: punts outside garbage time (the n in the shrinkage); null when none. |
| `punt_epa_raw` | Float64 | Raw value: the punting team's EPA per punt, mean over its opportunities outside garbage time. |
| `punt_epa_shrunk` | Float64 | Display value: punt EPA per opportunity shrunk toward the league mean of the phase by n / (n + 154.1). |
| `punt_epa_per_game` | Float64 | The shrunk punt EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game. |
| `punt_rank` | Float64 | Rank of punt_epa_shrunk (highest = 1, ties averaged). |
| `kickoff_n` | UInt32 | Opportunities in the phase: kickoffs outside garbage time (the n in the shrinkage); null when none. |
| `kickoff_epa_raw` | Float64 | Raw value: the kicking team's EPA per kickoff (the negative of the receiving team's EPA on the play), mean over its opportunities outside garbage time. |
| `kickoff_epa_shrunk` | Float64 | Display value: kickoff EPA per opportunity shrunk toward the league mean of the phase by n / (n + 159.3). Its shrunk value was less reliable split-half than the raw value on 2014-2023, so it reads as the noisier phase. |
| `kickoff_epa_per_game` | Float64 | The shrunk kickoff EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game. |
| `kickoff_rank` | Float64 | Rank of kickoff_epa_shrunk (highest = 1, ties averaged). |
| `punt_return_n` | UInt32 | Opportunities in the phase: opponent punts received outside garbage time (the n in the shrinkage); null when none. |
| `punt_return_epa_raw` | Float64 | Raw value: the returning team's EPA per punt received (the negative of the punting team's EPA), mean over its opportunities outside garbage time. |
| `punt_return_epa_shrunk` | Float64 | Display value: punt return EPA per opportunity shrunk toward the league mean of the phase by n / (n + 211.5). |
| `punt_return_epa_per_game` | Float64 | The shrunk punt return EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game. |
| `punt_return_rank` | Float64 | Rank of punt_return_epa_shrunk (highest = 1, ties averaged). |
| `kick_return_n` | UInt32 | Opportunities in the phase: opponent kickoffs received outside garbage time (the n in the shrinkage); null when none. |
| `kick_return_epa_raw` | Float64 | Raw value: the receiving team's EPA per kickoff received, mean over its opportunities outside garbage time. |
| `kick_return_epa_shrunk` | Float64 | Display value: kick return EPA per opportunity shrunk toward the league mean of the phase by n / (n + 933.1). Its shrunk value was less reliable split-half than the raw value on 2014-2023, so it reads as the noisier phase. |
| `kick_return_epa_per_game` | Float64 | The shrunk kick return EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game. |
| `kick_return_rank` | Float64 | Rank of kick_return_epa_shrunk (highest = 1, ties averaged). |
| `st_epa_per_game` | Float64 | Special-teams EPA per game: the sum of the four phases' per-game values (a phase with no opportunities adds 0). Field goals are not included. |
| `st_rank` | Float64 | Rank of st_epa_per_game (highest = 1, ties averaged). |
| `fg_att` | UInt32 | Field-goal attempts rated: attempts outside garbage time with EPA, a kicker id and a make probability. An attempt tried before fourth down, where nfl_model_pbp has no fg_make_prob, is scored with the same bundled field-goal model when it has a spot and a season; if that model cannot load it stays unrated (with a warning). |
| `fg_moe_raw` | Float64 | Raw field-goal makes over expected per attempt: mean of fg_made minus fg_make_prob over the team's rated attempts. |
| `fg_moe_shrunk` | Float64 | Display value: each kicker's makes over expected per attempt shrunk toward the season's league mean with a beta-binomial prior of 116.0 attempts (n / (n + 116.0)), averaged over the team's kickers by attempts. |
| `fg_rank` | Float64 | Rank of fg_moe_shrunk (highest = 1, ties averaged). |

```python
load_nfl_special_teams_phase(seasons=2026)
```
