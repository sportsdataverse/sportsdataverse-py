---
title: "MBB dataset loaders — Other: official_seasons–event_odds"
sidebar_label: "Other: official_seasons–event_odds"
sidebar_position: 8
description: "MBB dataset loaders — Other: official_seasons–event_odds — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MBB dataset loaders — Other: official_seasons–event_odds

## load_mbb_official_seasons

Release: [espn_mens_college_basketball_official_seasons](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_official_seasons) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_official_seasons/official_seasons_{season}.parquet`

:::caution[Coverage]
One row per official and men's college season: how the regular-season games they worked were played (fouls, free throws, pace, home results), built by sportsdataverse.mbb.mbb_official_seasons. It describes the games, not the official's calls, and the officials of a game share its numbers. ESPN names the officials without an id, so official_id is null: match seasons on official_name. 2009, 2010 and the seasons before 2005 are not published: ESPN has the officials or the fouls of too few games. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_mbb_official_seasons-returns}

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
load_mbb_official_seasons(seasons=2026)
```

## load_mbb_coaches

Release: [espn_mbb_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mbb_coaches) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mbb_coaches/coaches_{season}.parquet`

:::caution[Coverage]
ESPN's men's college basketball head coaches as captured daily: one row per (snapshot day, coach), about 380 a day. A school can have more than one row on a day, and ESPN repeats a coach now and then, so count teams on team_id. Published from the December 21, 2026 snapshot on. Snapshots are only added to; ESPN serves no history. season is the END year like the other MBB loaders, so 2027 is the 2026-27 season and the first one published.
:::

### Returns {#load_mbb_coaches-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). Every coach repeats on every snapshot, so filter to one as_of_date for the current list. |
| `league` | String | League code ("mbb" on every row). |
| `season` | Int64 | Season of the snapshot (Int64), keyed by its END year (2027 for the 2026-27 season). |
| `coach_id` | Int64 | ESPN coach id (Int64). |
| `first_name` | String | Coach's first name. |
| `last_name` | String | Coach's last name. |
| `team_id` | Int64 | ESPN team id of the team they coach (Int64); joins to the ESPN men's college basketball teams and schedule datasets. |
| `experience` | Int64 | Years of head-coaching experience as ESPN lists it (Int64); null on most rows. |

```python
load_mbb_coaches(seasons=2027)
```

## load_mbb_futures

Release: [espn_mbb_futures](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mbb_futures) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mbb_futures/futures_{season}.parquet`

:::caution[Coverage]
ESPN's men's college basketball futures board as captured daily: one row per (snapshot day, market, sportsbook, player or team). Team markets and player awards, priced by DraftKings. A market still open repeats on every as_of_date, so filter to one snapshot before counting. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history. season is the END year like the other MBB loaders, so 2027 is the 2026-27 season and the first one published.
:::

### Returns {#load_mbb_futures-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). A market still open repeats on every snapshot, so filter to one as_of_date before counting rows. |
| `league` | String | League code ("mbb" on every row). |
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
load_mbb_futures(seasons=2027)
```

## load_mbb_event_odds

Release: [espn_mbb_event_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mbb_event_odds) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mbb_event_odds/event_odds_{season}.parquet`

:::caution[Coverage]
ESPN's men's college basketball pregame betting lines as captured daily: one row per (snapshot day, game, sportsbook) with the moneyline, spread and total, each as opened and as it stood at the snapshot. Every line so far is DraftKings'. A game still to be played repeats on every as_of_date. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history. seasons is the END year, so 2027 is the 2026-27 season and the first one published; the file has no season column.
:::

### Returns {#load_mbb_event_odds-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). A game still to be played repeats on every snapshot, so filter to one as_of_date, or keep the last one per event_id, before counting games. |
| `league` | String | League code ("mbb" on every row). |
| `event_id` | Int64 | ESPN event (game) id (Int64). |
| `event_date` | Datetime(time_unit='us', time_zone='UTC') | Scheduled start of the game (UTC). |
| `status_state` | String | State of the game at the snapshot; "pre" (not started) on every row so far. |
| `provider_id` | Int64 | ESPN id of the sportsbook (Int64; 100 = DraftKings). |
| `provider_name` | String | Name of the sportsbook; ESPN writes the same book as both "DraftKings" and "Draft Kings", so group on provider_id. |
| `details` | String | ESPN's short text of the line, naming the favorite (e.g. "UVA -10.5"). |
| `spread` | Float64 | Current spread from the home team's side, in points: negative when the home team is favored. |
| `over_under` | Float64 | Current over/under line for the total points. |
| `home_team_id` | Int64 | ESPN team id of the home team (Int64). |
| `away_team_id` | Int64 | ESPN team id of the away team (Int64). |
| `home_favorite` | Boolean | ESPN's flag that the home team is the favorite. |
| `away_favorite` | Boolean | ESPN's flag that the away team is the favorite. |
| `home_moneyline_open` | Int64 | American moneyline price on the home team when the book opened the game (Int64). Null when the book posted no moneyline. |
| `home_moneyline_close` | Int64 | American moneyline price on the home team at the snapshot (Int64). ESPN calls the latest price the close, also before the game starts. Null when the book posted no moneyline. |
| `away_moneyline_open` | Int64 | American moneyline price on the away team when the book opened the game (Int64). Null when the book posted no moneyline. |
| `away_moneyline_close` | Int64 | American moneyline price on the away team at the snapshot (Int64). ESPN calls the latest price the close, also before the game starts. Null when the book posted no moneyline. |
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
load_mbb_event_odds(seasons=2027)
```
