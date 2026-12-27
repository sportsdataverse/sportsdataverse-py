---
title: "NFL dataset loaders — Espn: injuries–transactions"
sidebar_label: "Espn: injuries–transactions"
sidebar_position: 7
description: "NFL dataset loaders — Espn: injuries–transactions — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Espn: injuries–transactions

## load_nfl_espn_injuries

Release: [espn_nfl_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_injuries) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_injuries/injuries_{season}.parquet`

:::caution[Coverage]
ESPN's NFL injury list as captured daily: one row per (snapshot day, athlete). A player still listed repeats on every as_of_date, so filter to one snapshot for the current list. Snapshots start on September 8, 2026 and are only added to: ESPN lists the present, not the past. season is the starting calendar year. load_nfl_injuries is the official game-status report from nflverse, a different source.
:::

### Returns {#load_nfl_espn_injuries-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | UTC date the snapshot was taken. ESPN reports current state only, so the file stacks one snapshot per day (a rerun replaces that day's rows). |
| `league` | String | League code ("nfl" on every row). |
| `season` | Int64 | Season ESPN's injuries payload reports (Int64), keyed by its starting calendar year (2026 for the 2026-27 season). |
| `team_id` | Int64 | ESPN team id (Int64; joins to the ESPN roster and schedule assets). |
| `team_display_name` | String | Team's full display name on ESPN (e.g. Atlanta Falcons). |
| `injury_id` | Int64 | ESPN identifier of the injury record. |
| `athlete_id` | Int64 | ESPN athlete id (Int64), recovered from the player-card link (or the headshot URL) because ESPN omits athlete.id on this endpoint. |
| `athlete_display_name` | String | Athlete's full name on ESPN. |
| `athlete_short_name` | String | Athlete's short name on ESPN (e.g. J. Williams). |
| `athlete_position` | String | Position abbreviation (e.g. WR, LB). |
| `athlete_position_name` | String | Position name (e.g. Wide Receiver). |
| `status` | String | Injury status as displayed (e.g. Questionable, Injured Reserve). |
| `injury_date` | String | Date and time ESPN gives the injury record, ISO 8601 in UTC (e.g. 2026-09-08T20:42Z); can be long before as_of_date. |
| `type_id` | Int64 | ESPN identifier of the injury status type. |
| `type_name` | String | ESPN constant naming the injury status (e.g. INJURY_STATUS_OUT). |
| `type_abbreviation` | String | Injury status abbreviation (e.g. Q, IR). |
| `type_description` | String | Injury status in words, mostly lower case (e.g. out, questionable). |
| `detail_type` | String | Body part or kind of injury from ESPN's details object (e.g. Knee, Ankle); null when ESPN sends no details, as on most NFL rows. |
| `detail_location` | String | Body region of the injury (e.g. Leg, Arm); null when ESPN sends no details, as on most NFL rows. |
| `detail_detail` | String | Finer detail of the injury (e.g. Surgery, Sprain); null when ESPN sends no details, as on most NFL rows. |
| `detail_side` | String | Side of the body injured (Left, Right or Not Specified); null when not given. |
| `detail_return_date` | String | Expected return date as ESPN lists it, a YYYY-MM-DD string; null when ESPN sends no details, as on most NFL rows. |
| `detail_fantasy_status` | String | Fantasy-game status label (e.g. QUESTIONABLE, IR); null when ESPN sends no details, as on most NFL rows. |
| `short_comment` | String | Short news note on the injury; often only the status word. |
| `long_comment` | String | Longer news note on the injury; often only the status word. |
| `source_id` | Int64 | ESPN identifier of the injury record's source. |
| `source_description` | String | Where ESPN's injury record came from (e.g. basic/manual). |

```python
load_nfl_espn_injuries(seasons=2026)
```

## load_nfl_espn_transactions

Release: [espn_nfl_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_transactions/transactions_{season}.parquet`

:::caution[Coverage]
ESPN's NFL transactions feed as captured daily since December 16, 2026: one row per team and day of moves, each kept once (unique transaction_key). ESPN's feed reached back to the start of January 2026 at the first capture, so moves of the season before are in the file too: go by transaction_date. load_nfl_transactions reads Yahoo's feed, a different source.
:::

### Returns {#load_nfl_espn_transactions-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day the transaction was first captured (Date, UTC), not the day it happened; see transaction_date. |
| `league` | String | League code ("nfl" on every row). |
| `season` | Int64 | Season ESPN's transactions feed reported at capture (Int64), keyed by its starting calendar year (2026 for the 2026-27 season). It is the same on every row of the file, so moves made before that season began carry it too. |
| `transaction_date` | Datetime(time_unit='us', time_zone='UTC') | Day ESPN dates the transaction, stored as midnight Pacific time in UTC (07:00 or 08:00 UTC). |
| `team_id` | Int64 | ESPN team id of the team that made the move (Int64); joins to the ESPN NFL teams and schedule datasets. |
| `team_abbreviation` | String | ESPN abbreviation of the team that made the move. |
| `team_display_name` | String | Team's full display name on ESPN (e.g. Atlanta Falcons). |
| `description` | String | ESPN's text of the team's moves that day; one row can describe several moves and several players. |
| `transaction_key` | String | SHA-1 key of the row, unique in the file: it is how a move already captured is not added twice. |

```python
load_nfl_espn_transactions(seasons=2026)
```
