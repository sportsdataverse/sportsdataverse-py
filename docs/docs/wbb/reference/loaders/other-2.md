---
title: "WBB dataset loaders — Other: coaches–event_odds"
sidebar_label: "Other: coaches–event_odds"
sidebar_position: 8
description: "WBB dataset loaders — Other: coaches–event_odds — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WBB dataset loaders — Other: coaches–event_odds

## load_wbb_coaches

Release: [espn_wbb_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wbb_coaches) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wbb_coaches/coaches_{season}.parquet`

:::caution[Coverage]
ESPN's women's college basketball head coaches as captured daily: one row per (snapshot day, coach), about 380 a day. A school can have more than one row on a day, and ESPN repeats a coach now and then, so count teams on team_id. Published from the December 21, 2026 snapshot on. Snapshots are only added to; ESPN serves no history. season is the END year like the other WBB loaders, so 2027 is the 2026-27 season and the first one published.
:::

### Returns {#load_wbb_coaches-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). Every coach repeats on every snapshot, so filter to one as_of_date for the current list. |
| `league` | String | League code ("wbb" on every row). |
| `season` | Int64 | Season of the snapshot (Int64), keyed by its END year (2027 for the 2026-27 season). |
| `coach_id` | Int64 | ESPN coach id (Int64). |
| `first_name` | String | Coach's first name. |
| `last_name` | String | Coach's last name. |
| `team_id` | Int64 | ESPN team id of the team they coach (Int64); joins to the ESPN women's college basketball teams and schedule datasets. |
| `experience` | Int64 | Years of head-coaching experience as ESPN lists it (Int64); null on most rows. |

```python
load_wbb_coaches(seasons=2027)
```

## load_wbb_event_odds

Release: [espn_wbb_event_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wbb_event_odds) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wbb_event_odds/event_odds_{season}.parquet`

:::caution[Coverage]
ESPN's women's college basketball pregame betting lines as captured daily: one row per (snapshot day, game, sportsbook) with the moneyline, spread and total, each as opened and as it stood at the snapshot. Every line so far is DraftKings'. A game still to be played repeats on every as_of_date. Only 11 games are published so far, all on December 16. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history. seasons is the END year, so 2027 is the 2026-27 season and the first one published; the file has no season column.
:::

### Returns {#load_wbb_event_odds-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). A game still to be played repeats on every snapshot, so filter to one as_of_date, or keep the last one per event_id, before counting games. |
| `league` | String | League code ("wbb" on every row). |
| `event_id` | Int64 | ESPN event (game) id (Int64). |
| `event_date` | Datetime(time_unit='us', time_zone='UTC') | Scheduled start of the game (UTC). |
| `status_state` | String | State of the game at the snapshot; "pre" (not started) on every row so far. |
| `provider_id` | Int64 | ESPN id of the sportsbook (Int64; 100 = DraftKings). |
| `provider_name` | String | Name of the sportsbook; ESPN writes the same book as both "DraftKings" and "Draft Kings", so group on provider_id. |
| `details` | String | ESPN's short text of the line, naming the favorite (e.g. "TTU -21.5"). |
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
load_wbb_event_odds(seasons=2027)
```
