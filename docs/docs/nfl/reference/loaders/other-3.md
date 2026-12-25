---
title: "NFL dataset loaders — Other: futures–paper_index"
sidebar_label: "Other: futures–paper_index"
sidebar_position: 15
description: "NFL dataset loaders — Other: futures–paper_index — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Other: futures–paper_index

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
