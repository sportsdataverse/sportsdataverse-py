---
title: "NBA dataset loaders — Other: playtype–timeout_habits"
sidebar_label: "Other: playtype–timeout_habits"
sidebar_position: 12
description: "NBA dataset loaders — Other: playtype–timeout_habits — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Other: playtype–timeout_habits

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

## load_nba_odds

Release: [yahoo_nba_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nba_odds) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/yahoo_nba_odds/odds_{season + 1}.parquet`

:::caution[Coverage]
Yahoo's NBA betting lines as captured daily: one row per (snapshot day, game, bet, option), covering money lines, spreads and totals with the share of wagers on each side where Yahoo gives it. An open bet repeats on every as_of_date. Files are named by the season's END year while the season column keeps Yahoo's START year, so seasons=2026 reads odds_2027.parquet and returns season 2026 (the 2026-27 season). Snapshots start on December 16, 2026 and are only added to, so 2026 is the first season.
:::

### Returns {#load_nba_odds-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). An open bet repeats on every snapshot, so filter to one as_of_date before counting. |
| `league` | String | League code ("nba" on every row). |
| `yahoo_game_id` | String | Yahoo game id, "nba.g." and a number ("nba.g.2026121602"). |
| `game_status` | String | Yahoo's status of the game at the snapshot: PREGAME or FINAL. |
| `start_time` | Datetime(time_unit='us', time_zone='UTC') | Scheduled start of the game, in UTC (Datetime). |
| `season` | Int64 | Season of the game as Yahoo keys it (Int64): its START year, 2026 for the 2026-27 season, equal to the loader's seasons argument. The file name and most other NBA tables use the END year. |
| `yahoo_home_team_id` | String | Yahoo team id of the home team ("nba.t.2"). |
| `yahoo_away_team_id` | String | Yahoo team id of the away team ("nba.t.13"). |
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
load_nba_odds(seasons=2026)
```

## load_nba_official_seasons

Release: [espn_nba_official_seasons](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_official_seasons) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_official_seasons/official_seasons_{season}.parquet`

:::caution[Coverage]
One row per official and NBA season: how the regular-season games they worked were played (fouls, free throws, pace, home results), built by sportsdataverse.nba.nba_official_seasons. It describes the games, not the official's calls, and the officials of a game share its numbers. ESPN names the officials without an id, so official_id is null: match seasons on official_name. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_official_seasons-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `official_id` | Int64 | ESPN official id where the officials release carries one (WNBA, WBB); null where it has names only (NBA, MBB). |
| `official_name` | String | Official's name, whitespace-normalized; the key when official_id is null. |
| `games` | Int64 | Completed games of the season type the officials table lists the official on. |
| `fouls_per_game` | Float64 | Both teams' fouls per game (ESPN team box fouls), over fouls_per_game_n games. |
| `fouls_per_game_n` | Int64 | Games with a two-team box behind fouls_per_game. |
| `fta_per_game` | Float64 | Both teams' free-throw attempts per game, over fta_per_game_n games. |
| `fta_per_game_n` | Int64 | Games with a two-team box behind fta_per_game. |
| `pace` | Float64 | Possessions (FGA - ORB + TOV + 0.44 FTA, averaged over the two teams) per regulation length (48 minutes NBA, 40 otherwise), over the games' minutes including overtime. |
| `pace_n` | Int64 | Games with a box possession estimate and a known last period behind pace. |
| `home_win_pct` | Float64 | Share of the official's non-neutral-site games with a recorded winner that the home team won. |
| `home_win_pct_n` | Int64 | Non-neutral-site games with a recorded home winner behind home_win_pct. |
| `home_minus_away_fouls` | Float64 | Home team's fouls minus the away team's, per non-neutral-site game. |
| `home_minus_away_fouls_n` | Int64 | Non-neutral-site games with a two-team box behind home_minus_away_fouls. |

```python
load_nba_official_seasons(seasons=2026)
```

## load_nba_coaches

Release: [espn_nba_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_coaches) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_coaches/coaches_{season}.parquet`

:::caution[Coverage]
ESPN's NBA head coaches as captured daily: one row per (snapshot day, team), 30 a day. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history. season is the END year like the other NBA loaders, so 2027 is the 2026-27 season and the first one published.
:::

### Returns {#load_nba_coaches-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). Every coach repeats on every snapshot, so filter to one as_of_date for the current list. |
| `league` | String | League code ("nba" on every row). |
| `season` | Int64 | Season of the snapshot (Int64), keyed by its END year (2027 for the 2026-27 season). |
| `coach_id` | Int64 | ESPN coach id (Int64). |
| `first_name` | String | Coach's first name. |
| `last_name` | String | Coach's last name. |
| `team_id` | Int64 | ESPN team id of the team they coach (Int64); joins to the ESPN NBA teams and schedule datasets. |
| `experience` | Int64 | Years of head-coaching experience as ESPN lists it (Int64). |

```python
load_nba_coaches(seasons=2027)
```

## load_nba_futures

Release: [espn_nba_futures](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_futures) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_futures/futures_{season}.parquet`

:::caution[Coverage]
ESPN's NBA futures board as captured daily: one row per (snapshot day, market, sportsbook, player or team). Team markets, awards and season leaders. A market still open repeats on every as_of_date, so filter to one snapshot before counting. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history. season is the END year like the other NBA loaders, so 2027 is the 2026-27 season and the first one published.
:::

### Returns {#load_nba_futures-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). A market still open repeats on every snapshot, so filter to one as_of_date before counting rows. |
| `league` | String | League code ("nba" on every row). |
| `season` | Int64 | Season the market belongs to (Int64), keyed by its END year (2027 for the 2026-27 season). |
| `future_id` | Int64 | ESPN id of the futures market (Int64); with as_of_date, provider_id and the athlete or team id it keys the row. |
| `future_name` | String | Name of the futures market as ESPN writes it. |
| `provider_id` | Int64 | ESPN id of the sportsbook that set the price (Int64; 100 = DraftKings). |
| `provider_name` | String | Name of the sportsbook that set the price. |
| `athlete_id` | Int64 | ESPN athlete id of the player the price is for (Int64); null in a team market. |
| `team_id` | Int64 | ESPN team id the price is for (Int64); null in a player market. |
| `value` | String | American price as ESPN writes it, a signed string ("+50000", "-150"). |
| `odds_american` | Int64 | value as a number (Int64): the profit on a 100 stake when positive, the stake that wins 100 when negative. |

```python
load_nba_futures(seasons=2027)
```

## load_nba_event_odds

Release: [espn_nba_event_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_event_odds) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_event_odds/event_odds_{season}.parquet`

:::caution[Coverage]
ESPN's NBA pregame betting lines as captured daily: one row per (snapshot day, game, sportsbook) with the moneyline, spread and total, each as opened and as it stood at the snapshot. Every line so far is DraftKings'. A game still to be played repeats on every as_of_date. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history. seasons is the END year, so 2027 is the 2026-27 season and the first one published; the file has no season column.
:::

### Returns {#load_nba_event_odds-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). A game still to be played repeats on every snapshot, so filter to one as_of_date, or keep the last one per event_id, before counting games. |
| `league` | String | League code ("nba" on every row). |
| `event_id` | Int64 | ESPN event (game) id (Int64). |
| `event_date` | Datetime(time_unit='us', time_zone='UTC') | Scheduled start of the game (UTC). |
| `status_state` | String | State of the game at the snapshot; "pre" (not started) on every row so far. |
| `provider_id` | Int64 | ESPN id of the sportsbook (Int64; 100 = DraftKings). |
| `provider_name` | String | Name of the sportsbook; ESPN writes the same book as both "DraftKings" and "Draft Kings", so group on provider_id. |
| `details` | String | ESPN's short text of the line, naming the favorite (e.g. "POR -5.5"). |
| `spread` | Float64 | Current spread from the home team's side, in points: negative when the home team is favored. |
| `over_under` | Float64 | Current over/under line for the total points. Null when the book had taken the price down. |
| `home_team_id` | Int64 | ESPN team id of the home team (Int64). |
| `away_team_id` | Int64 | ESPN team id of the away team (Int64). |
| `home_favorite` | Boolean | ESPN's flag that the home team is the favorite. |
| `away_favorite` | Boolean | ESPN's flag that the away team is the favorite. |
| `home_moneyline_open` | Int64 | American moneyline price on the home team when the book opened the game (Int64). |
| `home_moneyline_close` | Int64 | American moneyline price on the home team at the snapshot (Int64). ESPN calls the latest price the close, also before the game starts. Null when the book had taken the price down. |
| `away_moneyline_open` | Int64 | American moneyline price on the away team when the book opened the game (Int64). |
| `away_moneyline_close` | Int64 | American moneyline price on the away team at the snapshot (Int64). ESPN calls the latest price the close, also before the game starts. Null when the book had taken the price down. |
| `home_spread_open` | Float64 | Opening spread from the home team's side, in points; negative when the home team was favored. |
| `home_spread_close` | Float64 | Spread at the snapshot from the home team's side, in points; negative when the home team is favored. |
| `home_spread_odds_open` | Int64 | American price on the home team's side of the opening spread (Int64). |
| `home_spread_odds_close` | Int64 | American price on the home team's side of the spread at the snapshot (Int64). Null when the book had taken the price down. |
| `away_spread_odds_open` | Int64 | American price on the away team's side of the opening spread (Int64). |
| `away_spread_odds_close` | Int64 | American price on the away team's side of the spread at the snapshot (Int64). Null when the book had taken the price down. |
| `total_open` | Float64 | Opening over/under line for the total points. |
| `total_close` | Float64 | Over/under line for the total points at the snapshot. Null when the book had taken the price down. |
| `over_odds_open` | Int64 | American price on the over of the opening total (Int64). |
| `over_odds_close` | Int64 | American price on the over of the total at the snapshot (Int64). Null when the book had taken the price down. |
| `under_odds_open` | Int64 | American price on the under of the opening total (Int64). |
| `under_odds_close` | Int64 | American price on the under of the total at the snapshot (Int64). Null when the book had taken the price down. |

```python
load_nba_event_odds(seasons=2027)
```

## load_nba_injuries

Release: [espn_nba_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_injuries) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_injuries/injuries_{season}.parquet`

:::caution[Coverage]
ESPN's NBA injury list as captured daily: one row per (snapshot day, athlete). A player still listed repeats on every as_of_date, so filter to one snapshot for the current list. Snapshots start on September 8, 2026 and are only added to: ESPN lists the present, not the past. season is the END year like the other NBA loaders, so 2027 is the 2026-27 season and the first one published.
:::

### Returns {#load_nba_injuries-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | UTC date the snapshot was taken. ESPN reports current state only, so the file stacks one snapshot per day (a rerun replaces that day's rows). |
| `league` | String | League code ("nba" on every row). |
| `season` | Int64 | Season ESPN's injuries payload reports (Int64), keyed by its END year (2027 for the 2026-27 season). |
| `team_id` | Int64 | ESPN team id (Int64; joins to the ESPN roster and schedule assets). |
| `team_display_name` | String | Team's full display name on ESPN (e.g. Memphis Grizzlies). |
| `injury_id` | Int64 | ESPN identifier of the injury record. |
| `athlete_id` | Int64 | ESPN athlete id (Int64), recovered from the player-card link (or the headshot URL) because ESPN omits athlete.id on this endpoint. |
| `athlete_display_name` | String | Athlete's full name on ESPN. |
| `athlete_short_name` | String | Athlete's short name on ESPN (e.g. J. Williams). |
| `athlete_position` | String | Position abbreviation (e.g. G, F). |
| `athlete_position_name` | String | Position name (e.g. Guard). |
| `status` | String | Injury status as displayed (e.g. Out, Day-To-Day). |
| `injury_date` | String | Date and time ESPN gives the injury record, ISO 8601 in UTC (e.g. 2026-09-08T20:42Z); can be long before as_of_date. |
| `type_id` | Int64 | ESPN identifier of the injury status type. |
| `type_name` | String | ESPN constant naming the injury status (e.g. INJURY_STATUS_OUT). |
| `type_abbreviation` | String | Injury status abbreviation (e.g. O, DD). |
| `type_description` | String | Injury status in words, mostly lower case (e.g. out, day-to-day). |
| `detail_type` | String | Body part or kind of injury from ESPN's details object (e.g. Knee, Ankle). |
| `detail_location` | String | Body region of the injury (e.g. Leg, Arm). |
| `detail_detail` | String | Finer detail of the injury (e.g. Surgery, Sprain); null on about a third of rows. |
| `detail_side` | String | Side of the body injured (Left, Right or Not Specified); null when not given. |
| `detail_return_date` | String | Expected return date as ESPN lists it, a YYYY-MM-DD string. |
| `detail_fantasy_status` | String | Fantasy-game status label (e.g. GTD, OUT, OFS). |
| `short_comment` | String | Short news note on the injury. |
| `long_comment` | String | Longer news note on the injury. |
| `source_id` | Int64 | ESPN identifier of the injury record's source. |
| `source_description` | String | Where ESPN's injury record came from (e.g. basic/manual). |

```python
load_nba_injuries(seasons=2027)
```

## load_nba_transactions

Release: [espn_nba_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_transactions/transactions_{season}.parquet`

:::caution[Coverage]
ESPN's NBA transactions feed as captured daily since December 26, 2026: one row per team and day of moves, each kept once (unique transaction_key). ESPN's feed reached back to the start of January 2026 at the first capture, so moves of the season before are in the file too: go by transaction_date. The file is named by the season's END year (2027 is 2026-27).
:::

### Returns {#load_nba_transactions-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day the transaction was first captured (Date, UTC), not the day it happened; see transaction_date. |
| `league` | String | League code ("nba" on every row). |
| `season` | Int64 | Season ESPN's transactions feed reported at capture (Int64), keyed by its END year (2027 for the 2026-27 season). It is the same on every row of the file, so moves made before that season began carry it too. |
| `transaction_date` | Datetime(time_unit='us', time_zone='UTC') | Day ESPN dates the transaction, stored as midnight Pacific time in UTC (07:00 or 08:00 UTC). |
| `team_id` | Int64 | ESPN team id of the team that made the move (Int64); joins to the ESPN NBA teams and schedule datasets. |
| `team_abbreviation` | String | ESPN abbreviation of the team that made the move. |
| `team_display_name` | String | Team's full display name on ESPN (e.g. Memphis Grizzlies). |
| `description` | String | ESPN's text of the team's moves that day; one row can describe several moves and several players. |
| `transaction_key` | String | SHA-1 key of the row, unique in the file: it is how a move already captured is not added twice. |

```python
load_nba_transactions(seasons=2027)
```

## load_nba_timeout_habits_team

Release: [nba_timeout_habits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_timeout_habits) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_timeout_habits/nba_timeout_habits_team.parquet`

:::caution[Coverage]
One season-less file: one row per NBA team and regular season with how it used its timeouts: how many, how early, after how large a run and how many were left late. How a team spends its timeouts depends on its games too, so these are habits, not grades. season is the END year, 1997 on. Built by hoopR-nba-stats-data from the league's play-by-play.
:::

### Returns {#load_nba_timeout_habits_team-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `team_id` | Int64 | NBA Stats team id (Int64). |
| `team_abbreviation` | String | Team abbreviation that season. |
| `games` | Int64 | Regular-season games of the team with at least one timeout on record. |
| `timeouts` | Int64 | Charged timeouts, full and 20-second, in the first four quarters. |
| `timeouts_per_game` | Float64 | timeouts per game. |
| `challenge_timeouts` | Int64 | Timeouts called for a coach's challenge: they count as used, and are left out of the habit columns. |
| `first_timeout_minutes` | Float64 | Average game minutes since the tip at the team's first timeout, challenges left out. |
| `early_timeout_games` | Int64 | Games with a timeout in the first quarter before the 7:00 mark, challenges left out. No mandatory timeout comes that early, so each one is the coach's choice. |
| `early_timeout_share` | Float64 | early_timeout_games per game, as a fraction. |
| `possessions_down_5` | Int64 | Possessions the team began with the ball after being outscored by five or more over the previous six possessions of the quarter, both teams' counted. The fourth quarter's last two minutes are left out. |
| `timeouts_down_5` | Int64 | Of possessions_down_5, those on which the team called a timeout before the possession ended. |
| `timeout_share_down_5` | Float64 | timeouts_down_5 / possessions_down_5, as a fraction; null with no such possessions. |
| `run_against_at_timeout` | Float64 | Average net points against the team over the previous six possessions, at each of its timeouts. |
| `left_at_3_min` | Float64 | Average timeouts left with 3:00 to play in the fourth quarter, out of seven a game; null before 2017-18, when the rules were different. |
| `under_2_left_at_3_min_share` | Float64 | Share of games with fewer than two timeouts left at that point; null before 2017-18. |

```python
load_nba_timeout_habits_team()
```

## load_nba_timeout_habits_coach

Release: [nba_timeout_habits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_timeout_habits) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_timeout_habits/nba_timeout_habits_coach.parquet`

:::caution[Coverage]
One season-less file: one row per NBA head coach, team and regular season with how they used timeouts: how many, how early, after how large a run and how many were left late. How a team spends its timeouts depends on its games too, so these are habits, not grades. season is the END year, 1997 on. Built by hoopR-nba-stats-data from the league's play-by-play. The coach of each game comes from Wikipedia's lists of coaching changes, so this table is under CC BY-SA 4.0 (https://creativecommons.org/licenses/by-sa/4.0/): credit Wikipedia, and share anything you adapt from it under the same license.
:::

### Returns {#load_nba_timeout_habits_coach-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (Int64), keyed by its END year (2026 for 2025-26). |
| `team_id` | Int64 | NBA Stats team id (Int64). |
| `team_abbreviation` | String | Team abbreviation that season. |
| `coach_id` | String | NBA Stats coach id as text, or the coach's name where the source gives no id (75 of 1,013 coach seasons). |
| `coach_name` | String | Head coach's name; the coach of each game comes from Wikipedia's lists of coaching changes. |
| `is_interim` | Boolean | Whether the coach was an interim that season; null where the source does not say. |
| `games` | Int64 | Regular-season games of the coach's team with at least one timeout on record. A game run by a stand-in stays with the head coach. |
| `timeouts` | Int64 | Charged timeouts, full and 20-second, in the first four quarters. |
| `timeouts_per_game` | Float64 | timeouts per game. |
| `challenge_timeouts` | Int64 | Timeouts called for a coach's challenge: they count as used, and are left out of the habit columns. |
| `first_timeout_minutes` | Float64 | Average game minutes since the tip at the team's first timeout, challenges left out. |
| `early_timeout_games` | Int64 | Games with a timeout in the first quarter before the 7:00 mark, challenges left out. No mandatory timeout comes that early, so each one is the coach's choice. |
| `early_timeout_share` | Float64 | early_timeout_games per game, as a fraction. |
| `possessions_down_5` | Int64 | Possessions the team began with the ball after being outscored by five or more over the previous six possessions of the quarter, both teams' counted. The fourth quarter's last two minutes are left out. |
| `timeouts_down_5` | Int64 | Of possessions_down_5, those on which the team called a timeout before the possession ended. |
| `timeout_share_down_5` | Float64 | timeouts_down_5 / possessions_down_5, as a fraction; null with no such possessions. |
| `run_against_at_timeout` | Float64 | Average net points against the team over the previous six possessions, at each of its timeouts. |
| `left_at_3_min` | Float64 | Average timeouts left with 3:00 to play in the fourth quarter, out of seven a game; null before 2017-18, when the rules were different. |
| `under_2_left_at_3_min_share` | Float64 | Share of games with fewer than two timeouts left at that point; null before 2017-18. |

```python
load_nba_timeout_habits_coach()
```
