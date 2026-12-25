---
title: "NFL dataset loaders — Espn: depth"
sidebar_label: "Espn: depth"
sidebar_position: 5
description: "NFL dataset loaders — Espn: depth — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Espn: depth

## load_nfl_espn_depth_charts

Release: [espn_nfl_depthcharts](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_depthcharts) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_depthcharts/depthcharts_{season}.parquet`

:::caution[Coverage]
ESPN NFL team depth charts, snapshotted daily by cfbfastR-cfb-data's espn_depthcharts_daily_snapshot (parser: sportsdataverse.espn_snapshots.parse_depthchart_snapshot): one row per (as_of_date, team, position slot, depth rank), so filter to one as_of_date (the latest is the current chart) before counting players. Each team lists three groups (offense, a defensive front, special teams), so one player can hold several slots. Only season 2026 is published: first snapshot 2026-09-08, 94 snapshot dates through 2026-12-15 (2026-10-05, 11-23, 11-30, 12-07 and 12-09 have no snapshot). Named load_nfl_espn_depth_charts because load_nfl_depth_charts reads nflverse's depth charts.
:::

### Returns {#load_nfl_espn_depth_charts-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Date of the daily snapshot the row belongs to; one ESPN depth chart per team per as_of_date, so filter to one date (the latest is the current chart). |
| `league` | String | League slug of the source ESPN depth chart, always 'nfl'. |
| `season` | Int64 | ESPN season, the STARTING year (2026 = the 2026-27 season). |
| `season_type` | Int64 | ESPN season type in the team's payload at capture (1 preseason, 2 regular season, 3 postseason); every 2026 row so far reads 2. |
| `team_id` | Int64 | ESPN NFL team id of the depth chart (Int64, e.g. 1 for the Atlanta Falcons), the same id space as the ESPN NFL box and drives releases. |
| `team_display_name` | String | Full team name as ESPN displays it (e.g. 'Atlanta Falcons'). |
| `team_abbreviation` | String | ESPN team abbreviation (e.g. 'ATL'). |
| `group_id` | Int64 | ESPN depth-chart group id: 21 offense ('3WR 1TE'), 15 or 16 defense ('Base 3-4 D' / 'Base 4-3 D'), 18 special teams. |
| `group_name` | String | Name of the ESPN depth-chart group: '3WR 1TE', 'Base 3-4 D', 'Base 4-3 D' or 'Special Teams'. Each team lists one offense, one defensive front and special teams per day. |
| `position_slot` | String | Lower-case ESPN key of the slot on the chart (33 in 2026, e.g. qb, lt, wr1, lde, mlb, pk, kr); it tells apart slots that share a position, such as wr1, wr2 and wr3. |
| `position_id` | Int64 | ESPN position id of the slot (e.g. 8 QB, 2 LT, 22 PK); all three receiver slots carry 1 (WR). |
| `position_abbreviation` | String | Upper-case position abbreviation of the slot (e.g. QB, WR, LDE, PK). |
| `position_name` | String | Full position name of the slot (e.g. 'Quarterback', 'Left Defensive End'). |
| `depth_rank` | Int64 | Order of the athlete within the slot, 1 = starter (up to 7 in 2026). |
| `athlete_id` | Int64 | ESPN athlete id of the listed player (Int64). |
| `athlete_display_name` | String | Player's full name as ESPN displays it. |
| `athlete_short_name` | String | Player's abbreviated name as ESPN displays it (e.g. 'A. Al-Shaair'). |
| `espn_timestamp` | String | ESPN's payload timestamp at capture, ISO 8601 UTC text. In 2026 it always falls inside that day's capture run (e.g. '2026-09-08T17:07:49Z'), so it marks when ESPN served the chart rather than when the team last edited it. |

```python
load_nfl_espn_depth_charts(seasons=2026)
```
