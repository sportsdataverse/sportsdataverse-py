---
title: "WNBA dataset loaders — Other: shot_lineups–transactions"
sidebar_label: "Other: shot_lineups–transactions"
sidebar_position: 8
description: "WNBA dataset loaders — Other: shot_lineups–transactions — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WNBA dataset loaders — Other: shot_lineups–transactions

## load_wnba_shot_lineups

Release: [wnba_shot_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_shot_lineups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_shot_lineups/shot_lineups_{season}.parquet`

:::caution[Coverage]
One row per WNBA field-goal attempt with the five players of each side on the court, built from the league's shot chart and possessions. matched is False where no possession of the shooting team holds the shot's clock, and the players are null there. game_id and the player and team ids are the league's own, not ESPN's. Season is the calendar year.
:::

### Returns {#load_wnba_shot_lineups-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | The league's own game id (ten digits, as text), the join key to the stats shots and possessions. |
| `period` | Int64 | Period of the game; 5 and up are overtimes. |
| `clock_seconds` | Float64 | Seconds left in the period when the shot was taken. |
| `team_id` | Int64 | League id of the shooting team. |
| `opp_team_id` | Int64 | League id of the defending team. |
| `shooter_id` | Int64 | League person id of the shooter. |
| `shot_value` | Int64 | 2 or 3, the points the shot is worth. |
| `made` | Boolean | True when the shot went in. |
| `x_legacy` | Int64 | Shot location, tenths of a foot left or right of the hoop. |
| `y_legacy` | Int64 | Shot location, tenths of a foot from the hoop toward midcourt. |
| `off_player_1` | Int64 | League person id of the shooting team's player 1 of 5 on the court, in no order of position. |
| `off_player_2` | Int64 | League person id of the shooting team's player 2 of 5 on the court, in no order of position. |
| `off_player_3` | Int64 | League person id of the shooting team's player 3 of 5 on the court, in no order of position. |
| `off_player_4` | Int64 | League person id of the shooting team's player 4 of 5 on the court, in no order of position. |
| `off_player_5` | Int64 | League person id of the shooting team's player 5 of 5 on the court, in no order of position. |
| `def_player_1` | Int64 | League person id of the defending team's player 1 of 5 on the court, in no order of position. |
| `def_player_2` | Int64 | League person id of the defending team's player 2 of 5 on the court, in no order of position. |
| `def_player_3` | Int64 | League person id of the defending team's player 3 of 5 on the court, in no order of position. |
| `def_player_4` | Int64 | League person id of the defending team's player 4 of 5 on the court, in no order of position. |
| `def_player_5` | Int64 | League person id of the defending team's player 5 of 5 on the court, in no order of position. |
| `matched` | Boolean | True when a possession of the shooting team holds the shot's clock. |
| `full_lineup` | Boolean | True when all ten players are known. |

```python
load_wnba_shot_lineups(seasons=2026)
```

## load_wnba_coaches

Release: [espn_wnba_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_coaches) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_coaches/coaches_{season}.parquet`

:::caution[Coverage]
ESPN's WNBA head coaches as captured daily: one row per (snapshot day, coach), 13 a day. team_id is null on every row so far, because ESPN's coach record for this league names no team. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history. season is the calendar year.
:::

### Returns {#load_wnba_coaches-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). Every coach repeats on every snapshot, so filter to one as_of_date for the current list. |
| `league` | String | League code ("wnba" on every row). |
| `season` | Int64 | Season of the snapshot (Int64), the calendar year. |
| `coach_id` | Int64 | ESPN coach id (Int64). |
| `first_name` | String | Coach's first name. |
| `last_name` | String | Coach's last name. |
| `team_id` | Int64 | ESPN team id of the team they coach (Int64); null on every row so far, because ESPN's coach record for this league names no team. Use coach_id. |
| `experience` | Int64 | Years of head-coaching experience as ESPN lists it (Int64); null on most rows. |

```python
load_wnba_coaches(seasons=2026)
```

## load_wnba_futures

Release: [espn_wnba_futures](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_futures) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_futures/futures_{season}.parquet`

:::caution[Coverage]
ESPN's WNBA futures board as captured daily: one row per (snapshot day, market, sportsbook, player or team). The only market so far is the league title, priced by ESPN BET. A market still open repeats on every as_of_date, so filter to one snapshot before counting. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history. season is the calendar year.
:::

### Returns {#load_wnba_futures-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). A market still open repeats on every snapshot, so filter to one as_of_date before counting rows. |
| `league` | String | League code ("wnba" on every row). |
| `season` | Int64 | Season the market belongs to (Int64), the calendar year. |
| `future_id` | Int64 | ESPN id of the futures market (Int64); with as_of_date, provider_id and the athlete or team id it keys the row. |
| `future_name` | String | Name of the futures market as ESPN writes it. |
| `provider_id` | Int64 | ESPN id of the sportsbook that set the price (Int64; 58 = ESPN BET on every row so far). |
| `provider_name` | String | Name of the sportsbook that set the price. |
| `athlete_id` | Int64 | ESPN athlete id of the player the price is for (Int64); null on every row so far, as all markets are team markets. |
| `team_id` | Int64 | ESPN team id the price is for (Int64). |
| `value` | String | American price as ESPN writes it, a signed string ("+50000", "-150"). |
| `odds_american` | Int64 | value as a number (Int64): the profit on a 100 stake when positive, the stake that wins 100 when negative. |

```python
load_wnba_futures(seasons=2026)
```

## load_wnba_injuries

Release: [espn_wnba_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_injuries) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_injuries/injuries_{season}.parquet`

:::caution[Coverage]
ESPN's WNBA injury list as captured daily: one row per (snapshot day, athlete). A player still listed repeats on every as_of_date, so filter to one snapshot for the current list. Snapshots start on September 8, 2026 and are only added to: ESPN lists the present, not the past. season is the calendar year.
:::

### Returns {#load_wnba_injuries-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | UTC date the snapshot was taken. ESPN reports current state only, so the file stacks one snapshot per day (a rerun replaces that day's rows). |
| `league` | String | League code ("wnba" on every row). |
| `season` | Int64 | Season ESPN's injuries payload reports (Int64), the calendar year. |
| `team_id` | Int64 | ESPN team id (Int64; joins to the ESPN roster and schedule assets). |
| `team_display_name` | String | Team's full display name on ESPN (e.g. Dallas Wings). |
| `injury_id` | Int64 | ESPN identifier of the injury record. |
| `athlete_id` | Int64 | ESPN athlete id (Int64), recovered from the player-card link (or the headshot URL) because ESPN omits athlete.id on this endpoint. |
| `athlete_display_name` | String | Athlete's full name on ESPN. |
| `athlete_short_name` | String | Athlete's short name on ESPN (e.g. K. Plum). |
| `athlete_position` | String | Position abbreviation (e.g. G, F). |
| `athlete_position_name` | String | Position name (e.g. Guard). |
| `status` | String | Injury status as displayed (e.g. Out, Day-To-Day). |
| `injury_date` | String | Date and time ESPN gives the injury record, ISO 8601 in UTC (e.g. 2026-09-08T20:42Z); can be long before as_of_date. |
| `type_id` | Int64 | ESPN identifier of the injury status type. |
| `type_name` | String | ESPN constant naming the injury status (e.g. INJURY_STATUS_OUT). |
| `type_abbreviation` | String | Injury status abbreviation (e.g. O, DD). |
| `type_description` | String | Injury status in words, mostly lower case (e.g. out, day-to-day). |
| `detail_type` | String | Body part or reason from ESPN's details object (e.g. Knee, Coach's Decision). |
| `detail_location` | String | Body region of the injury; null in every WNBA row published so far. |
| `detail_detail` | String | Finer detail of the injury (e.g. Surgery, Sprain); null on most rows. |
| `detail_side` | String | Side of the body injured (Left, Right or Not Specified); null when not given. |
| `detail_return_date` | String | Expected return date as ESPN lists it, a YYYY-MM-DD string. |
| `detail_fantasy_status` | String | Fantasy-game status label (e.g. GTD, OUT, OFS). |
| `short_comment` | String | Short news note on the injury. |
| `long_comment` | String | Longer news note on the injury. |
| `source_id` | Int64 | ESPN identifier of the injury record's source. |
| `source_description` | String | Where ESPN's injury record came from (e.g. basic/manual). |

```python
load_wnba_injuries(seasons=2026)
```

## load_wnba_transactions

Release: [espn_wnba_transactions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_transactions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_transactions/transactions_{season}.parquet`

:::caution[Coverage]
ESPN's WNBA transactions feed as captured daily since December 26, 2026: one row per team and day of moves, each kept once (unique transaction_key). ESPN's feed reached back to early April 2026 at the first capture, so moves of the season before are in the file too: go by transaction_date.
:::

### Returns {#load_wnba_transactions-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day the transaction was first captured (Date, UTC), not the day it happened; see transaction_date. |
| `league` | String | League code ("wnba" on every row). |
| `season` | Int64 | Season ESPN's transactions feed reported at capture (Int64), the calendar year. It is the same on every row of the file, so moves made before that season began carry it too. |
| `transaction_date` | Datetime(time_unit='us', time_zone='UTC') | Day ESPN dates the transaction, stored as midnight Pacific time in UTC (07:00 or 08:00 UTC). |
| `team_id` | Int64 | ESPN team id of the team that made the move (Int64); joins to the ESPN WNBA teams and schedule datasets. |
| `team_abbreviation` | String | ESPN abbreviation of the team that made the move. |
| `team_display_name` | String | Team's full display name on ESPN (e.g. Dallas Wings). |
| `description` | String | ESPN's text of the team's moves that day; one row can describe several moves and several players. |
| `transaction_key` | String | SHA-1 key of the row, unique in the file: it is how a move already captured is not added twice. |

```python
load_wnba_transactions(seasons=2026)
```
