---
title: "MLB dataset loaders — Other: injuries–statsapi_transactions"
sidebar_label: "Other: injuries–statsapi_transactions"
sidebar_position: 4
description: "MLB dataset loaders — Other: injuries–statsapi_transactions — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MLB dataset loaders — Other: injuries–statsapi_transactions

## load_mlb_injuries

Release: [espn_mlb_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mlb_injuries) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mlb_injuries/injuries_{season}.parquet`

:::caution[Coverage]
ESPN's MLB injury list as captured daily: one row per (snapshot day, athlete). A player still listed repeats on every as_of_date, so filter to one snapshot for the current list. Snapshots start on September 8, 2026 and are only added to: ESPN lists the present, not the past. season is the calendar year.
:::

### Returns {#load_mlb_injuries-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | UTC date the snapshot was taken. ESPN reports current state only, so the file stacks one snapshot per day (a rerun replaces that day's rows). |
| `league` | String | League code ("mlb" on every row). |
| `season` | Int64 | Season ESPN's injuries payload reports (Int64), the calendar year. |
| `team_id` | Int64 | ESPN team id (Int64; joins to the ESPN roster and schedule assets). |
| `team_display_name` | String | Team's full display name on ESPN (e.g. Minnesota Twins). |
| `injury_id` | Int64 | ESPN identifier of the injury record. |
| `athlete_id` | Int64 | ESPN athlete id (Int64), recovered from the player-card link (or the headshot URL) because ESPN omits athlete.id on this endpoint. |
| `athlete_display_name` | String | Athlete's full name on ESPN. |
| `athlete_short_name` | String | Athlete's short name on ESPN (e.g. R. Helsley). |
| `athlete_position` | String | Position abbreviation (e.g. RP, CF). |
| `athlete_position_name` | String | Position name (e.g. Relief Pitcher). |
| `status` | String | Injury status as displayed (e.g. 15-Day-IL, Out). |
| `injury_date` | String | Date and time ESPN gives the injury record, ISO 8601 in UTC (e.g. 2026-09-08T20:42Z); can be long before as_of_date. |
| `type_id` | Int64 | ESPN identifier of the injury status type. |
| `type_name` | String | ESPN constant naming the injury status (e.g. INJURY_STATUS_OUT). |
| `type_abbreviation` | String | Injury status abbreviation (e.g. IL15, O). |
| `type_description` | String | Injury status in words (e.g. out, 15-day IL). |
| `detail_type` | String | Body part or kind of injury from ESPN's details object (e.g. Knee, Ankle). |
| `detail_location` | String | Body region of the injury; null in every MLB row published so far. |
| `detail_detail` | String | Finer detail of the injury (e.g. Surgery, Strain); null when not given. |
| `detail_side` | String | Side of the body injured (Left, Right or Not Specified); null when not given. |
| `detail_return_date` | String | Expected return date as ESPN lists it, a YYYY-MM-DD string. |
| `detail_fantasy_status` | String | Fantasy-game status label (e.g. 15-Day IL, OUT). |
| `short_comment` | String | Short news note on the injury. |
| `long_comment` | String | Longer news note on the injury. |
| `source_id` | Int64 | ESPN identifier of the injury record's source. |
| `source_description` | String | Where ESPN's injury record came from (e.g. basic/manual). |

```python
load_mlb_injuries(seasons=2026)
```

## load_mlb_transactions

Release: [espn_mlb_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mlb_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mlb_transactions/transactions_{season}.parquet`

:::caution[Coverage]
ESPN's MLB transactions feed as captured daily since December 16, 2026: one row per team and day of moves, each kept once (unique transaction_key). ESPN's feed reached back to the start of January 2026 at the first capture, so moves of the season before are in the file too: go by transaction_date.
:::

### Returns {#load_mlb_transactions-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day the transaction was first captured (Date, UTC), not the day it happened; see transaction_date. |
| `league` | String | League code ("mlb" on every row). |
| `season` | Int64 | Season ESPN's transactions feed reported at capture (Int64), the calendar year. It is the same on every row of the file, so moves made before that season began carry it too. |
| `transaction_date` | Datetime(time_unit='us', time_zone='UTC') | Day ESPN dates the transaction, stored as midnight Pacific time in UTC (07:00 or 08:00 UTC). |
| `team_id` | Int64 | ESPN team id of the team that made the move (Int64); joins to the ESPN MLB teams and schedule datasets. |
| `team_abbreviation` | String | ESPN abbreviation of the team that made the move. |
| `team_display_name` | String | Team's full display name on ESPN (e.g. Minnesota Twins). |
| `description` | String | ESPN's text of the team's moves that day; one row can describe several moves and several players. |
| `transaction_key` | String | SHA-1 key of the row, unique in the file: it is how a move already captured is not added twice. |

```python
load_mlb_transactions(seasons=2026)
```

## load_mlb_statsapi_transactions

Release: [mlb_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_transactions/mlb_transactions_{season}.parquet`

:::caution[Coverage]
MLB's own transaction log from the Stats API, majors and minors: options, recalls, assignments, injured-list moves, signings, releases, trades and more, one row per player or asset moved. The source repeats moves in two ways, so clean up before counting. First, drop the rows with a null player_id whose type_code is not TR: 19,249 of those 19,912 rows, mostly from 2021 to 2023, repeat a row that names the player (the other 663 have no such row, and most have no text). Then keep one row of those alike in every column but transaction_id, which removes 26,913 more. Years before 2009 are thin at the source. load_mlb_transactions reads ESPN's feed, a different source. Rebuilt daily by baseballr-data.
:::

### Returns {#load_mlb_statsapi_transactions-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Calendar year of transaction_date (Int64). |
| `transaction_id` | Int64 | MLB's id of the move (Int64). Not unique: a trade has a row per player or asset and side, and many other moves are repeated, in a second row without the player or under another id. |
| `transaction_date` | Date | Day the move is dated (Date). |
| `effective_date` | Date | Day the move took effect (Date); null where the source gives none. |
| `resolution_date` | Date | Day the move was resolved (Date); null where the source gives none. |
| `type_code` | String | MLB's code for the kind of move (ASG, SC, OPT, CU, TR, ...). |
| `type_desc` | String | The kind of move in words: Assigned, Status Change, Optioned, Recalled, Trade, .... Injured-list and other reserve-list moves are Status Change. |
| `description` | String | MLB's sentence on the move; it names the injury where there is one. |
| `player_id` | Int64 | MLB player id (Int64). Null for cash and players to be named in a trade; on other moves a null mostly marks a repeat of the row that names the player. |
| `player_name` | String | Player's full name. |
| `from_team_id` | Int64 | MLB team id of the team the player left, minor-league clubs included (Int64); null where the log names one team only. |
| `from_team_name` | String | Name of that team. |
| `to_team_id` | Int64 | MLB team id of the team that made the move or received the player (Int64). |
| `to_team_name` | String | Name of that team. |

```python
load_mlb_statsapi_transactions(seasons=2026)
```
