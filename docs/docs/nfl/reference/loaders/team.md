---
title: "NFL dataset loaders — Team: power"
sidebar_label: "Team: power"
sidebar_position: 10
description: "NFL dataset loaders — Team: power — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Team: power

## load_nfl_team_power_index

Release: [espn_nfl_team_power_index](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_team_power_index) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_team_power_index/team_power_index_{season}.parquet`

:::caution[Coverage]
ESPN's Football Power Index table, one row per team and read date (as_of_date): the rating, its offense, defense and special teams parts, efficiencies, schedule ranks and season odds. Seasons to 2025 were read once and hold the last table ESPN computed; from 2026 a row per team is added every day, so keep the last as_of_date for the newest table. last_updated says when ESPN computed it, and that is not always the end of a season: 2015 to 2019 were all computed in October 2020 and 2022 says December 2022. For college football use load_cfb_fpi_weekly.
:::

### Returns {#load_nfl_team_power_index-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | UTC date the table was read from ESPN. The current season has one read a day; a season finished before daily reads began has one. Use `last_updated` for the age of the ratings. |
| `league` | String | League of the table, always `nfl` here. |
| `season` | Int64 | Season, named by the year it starts. |
| `last_updated` | Datetime(time_unit='us', time_zone='UTC') | UTC time ESPN stamps on the table. It can predate the rest of the row: NFL 2022 and NBA 2022 say December 2022 beside a full-season record. |
| `team_id` | Int64 | ESPN team identifier, the same id as the league's ESPN schedule and roster loaders. |
| `team_uid` | String | ESPN composite unique identifier for the team, combining the sport, league and team ids. |
| `team_abbreviation` | String | ESPN's team abbreviation. |
| `team_display_name` | String | Full team name including location. |
| `team_short_display_name` | String | Shortened team name ESPN uses where space is tight. |
| `team_nickname` | String | Nickname label ESPN carries for the team. |
| `fpi` | Float64 | Football Power Index: expected point margin against an average opponent on a neutral field. |
| `epaoffense` | Float64 | Offensive part of `fpi`, in points. |
| `epadefense` | Float64 | Defensive part of `fpi`, in points, where a higher value is a better defense. |
| `epaspecialteams` | Float64 | Special teams part of `fpi`, in points. |
| `fpirank` | Float64 | Rank by `fpi` among the 32 teams, 1 the strongest. |
| `accomplishmentrank` | Float64 | Strength of record rank: how hard the team's record would be for a strong team to match against the same schedule. |
| `avgsosrank` | Float64 | Rank of the schedule played so far by difficulty, 1 the hardest. |
| `sosremainingrank` | Float64 | Rank of the schedule still to play by difficulty, 1 the hardest. Null in every finished season but 2022. |
| `gamecontrolrank` | Float64 | Game control rank: how hard it would be for a strong team to control games from start to end the way this one did. |
| `avgingamewprank` | Float64 | Rank by average in-game win probability. |
| `rankchange7days` | Float64 | Change in FPI rank from the previous week. |
| `numwins` | Float64 | Wins in the team's record, playoffs included. |
| `numlosses` | Float64 | Losses in the team's record, playoffs included. |
| `numties` | Float64 | Ties in the team's record. |
| `projectedw` | Float64 | Projected overall wins: results to date plus FPI projections of the games left. |
| `projectedl` | Float64 | Projected overall losses: results to date plus FPI projections of the games left. |
| `probwinout` | Float64 | Chance to win every remaining game, as a percentage. |
| `probwinconf` | Float64 | Chance to win the conference, as a percentage. Null from 2021 on and 0 before; use `probmaketitlegame`. |
| `probwindiv` | Float64 | Chance to win the division, as a percentage. |
| `probmakeplayoffs` | Float64 | Chance to make the playoffs, as a percentage. |
| `probmakedivplayoffs` | Float64 | Chance to reach the divisional round, as a percentage. |
| `probmaketitlegame` | Float64 | Chance to reach the Super Bowl, as a percentage. |
| `probwintitle` | Float64 | Chance to win the Super Bowl, as a percentage. |
| `probmakeconfchamp` | Float64 | Chance to reach the conference championship game, as a percentage. |
| `totefficiency` | Float64 | Overall efficiency, 0 to 100: offense, defense and special teams per play, adjusted for opponents. |
| `totefficiencyrank` | Float64 | Rank by `totefficiency` among the 32 teams. |
| `offefficiency` | Float64 | Offensive efficiency per play, 0 to 100, adjusted for the defenses faced. |
| `offefficiencyrank` | Float64 | Rank by `offefficiency` among the 32 teams. |
| `defefficiency` | Float64 | Defensive efficiency per play, 0 to 100, adjusted for the offenses faced; higher is better. |
| `defefficiencyrank` | Float64 | Rank by `defefficiency` among the 32 teams. |
| `stefficiency` | Float64 | Special teams efficiency per play, 0 to 100, adjusted for the units faced. |
| `stefficiencyrank` | Float64 | Rank by `stefficiency` among the 32 teams. |

```python
load_nfl_team_power_index(seasons=2024)
```
