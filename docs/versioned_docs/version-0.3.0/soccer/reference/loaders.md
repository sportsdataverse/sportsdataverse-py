---
title: SOCCER dataset loaders
sidebar_label: Loaders
description: "SOCCER dataset loaders in sdv-py: the load_* functions that read the SportsDataverse release assets."
sidebar_position: 1
toc_max_heading_level: 2
---
# SOCCER dataset loaders

Pipeline: scrape / raw → enrich → release asset → `load_*()`

## Automation status

| Dataset | Release tag | Pipeline |
|---|---|---|
| `load_soccer_world_cup_matches` | [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) | — |
| `load_soccer_world_cup_goals` | [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) | — |
| `load_soccer_world_cup_lineups` | [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) | — |
| `load_soccer_world_cup_bookings` | [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) | — |
| `load_soccer_world_cup_shootouts` | [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) | — |
| `load_soccer_world_cup_referees` | [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) | — |
| `load_soccer_world_cup_squads` | [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) | — |
| `load_soccer_world_cup_stadiums` | [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) | — |

## load_soccer_world_cup_matches

Release: [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/soccer_world_cup/matches.parquet`

:::caution[Coverage]
One season-less file: every men's World Cup match, 1930 to 2026 (1,068), one row per match with ESPN's game_id and team ids, half-time, 90-minute and final scores, shootouts, stage and stadium. From openfootball (CC0); nothing but the ids comes from ESPN.
:::

### Returns {#load_soccer_world_cup_matches-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN event id of the match (integer), the id espn_soccer_* functions take; joins the other World Cup tables. |
| `season` | Int64 | Year of the tournament, 1930 to 2026. |
| `date` | Date | Date the match was played, local to the stadium. |
| `kickoff_utc` | Datetime(time_unit='us', time_zone='UTC') | Kickoff time in UTC. |
| `kickoff_local` | String | Kickoff time on the local clock, HH:MM. |
| `utc_offset` | String | The local clock's offset from UTC, such as UTC-3 or UTC+5. |
| `round` | String | Round name as the source gives it; the wording changes between tournaments, so filter on stage instead. |
| `stage` | String | One name per kind of round in every tournament: group, second_group, final_group (1950), round_of_32, round_of_16, quarterfinal, semifinal, third_place or final. |
| `group` | String | Group name for group matches, null in the knockout rounds. |
| `team1_id` | Int64 | ESPN team id of the first-named team (integer). |
| `team1` | String | First-named team in the match report. It is not a home team, except for the hosts. |
| `team2_id` | Int64 | ESPN team id of the second-named team (integer). |
| `team2` | String | Second-named team in the match report. |
| `team1_score` | Int64 | Goals by team1 after extra time if any, shootout kicks excluded. |
| `team2_score` | Int64 | Goals by team2 after extra time if any, shootout kicks excluded. |
| `team1_score_halftime` | Int64 | Goals by team1 at half-time, counted from the goals table. |
| `team2_score_halftime` | Int64 | Goals by team2 at half-time, counted from the goals table. |
| `team1_score_90` | Int64 | Goals by team1 at the end of normal time, counted from the goals table. |
| `team2_score_90` | Int64 | Goals by team2 at the end of normal time, counted from the goals table. |
| `is_extra_time` | Boolean | True when the match went to extra time. |
| `is_shootout` | Boolean | True when a penalty shootout decided the match. |
| `team1_shootout_score` | Int64 | Penalties scored by team1 in the shootout, null without one. |
| `team2_shootout_score` | Int64 | Penalties scored by team2 in the shootout, null without one. |
| `winner_id` | Int64 | ESPN team id of the winner, shootouts included; null for a draw. |
| `winner` | String | Name of the winning team, shootouts included; null for a draw. |
| `stadium` | String | Stadium name as the match report spells it; joins the matches and stadiums tables with season and city. |
| `city` | String | Host city as the match report spells it. |
| `attendance` | Int64 | Attendance in the source, which has it for 2018, 2022 and 2026 only. |

```python
load_soccer_world_cup_matches()
```

## load_soccer_world_cup_goals

Release: [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/soccer_world_cup/goals.parquet`

:::caution[Coverage]
One season-less file: every goal in play at the men's World Cup, 1930 to 2026 (3,028), with the official minute, scorer, penalty and own-goal flags. Shootout kicks are in load_soccer_world_cup_shootouts. From openfootball (CC0).
:::

### Returns {#load_soccer_world_cup_goals-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN event id of the match (integer), the id espn_soccer_* functions take; joins the other World Cup tables. |
| `season` | Int64 | Year of the tournament, 1930 to 2026. |
| `date` | Date | Date the match was played, local to the stadium. |
| `goal_number` | Int64 | Order of the goal in the match, from 1. |
| `team_id` | Int64 | ESPN id of the team the goal counts for (integer). |
| `team` | String | Team the goal counts for. An own goal counts for the scorer's opponents. |
| `player` | String | Scorer as the match report spells it, surname in capitals. For an own goal, the player who put it in. |
| `player_team_id` | Int64 | ESPN id of the scorer's own team (integer); differs from team_id for an own goal. |
| `player_team` | String | The scorer's own team; differs from team for an own goal. |
| `minute` | Int64 | Official match minute, where the first minute of play is 1. Stoppage time holds at 45, 90, 105 or 120. |
| `stoppage_minute` | Int64 | Minute of stoppage time past the end of the half (2 for 45+2), null in regular time. |
| `period` | Int64 | 1 and 2 are the halves, 3 and 4 the halves of extra time. Stoppage time belongs to the half it follows. |
| `is_penalty` | Boolean | True for a penalty kick in play. Shootout kicks are in the shootouts table. |
| `is_own_goal` | Boolean | True for an own goal. |
| `squad_name` | String | The same player's name in the squads table, or null when two squad members share it. |
| `shirt_number` | Int64 | Squad shirt number, null where the tournament had none or the player could not be linked. |
| `position` | String | Squad position: GK, DF, MF or FW. |
| `birth_date` | Date | Player's date of birth from the squad list, null where the source has none. |

```python
load_soccer_world_cup_goals()
```

## load_soccer_world_cup_lineups

Release: [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/soccer_world_cup/lineups.parquet`

:::caution[Coverage]
One season-less file: every player who took the field at the men's World Cup, 1930 to 2026, with the minutes they came on and went off. Known gaps in the source: 10 South Korea starters against Turkey in 1954, and no row for Pierre Littbarski against Colombia in 1990; about a third of 1994 substitution minutes run a minute or two low. From openfootball (CC0).
:::

### Returns {#load_soccer_world_cup_lineups-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN event id of the match (integer), the id espn_soccer_* functions take; joins the other World Cup tables. |
| `season` | Int64 | Year of the tournament, 1930 to 2026. |
| `date` | Date | Date the match was played, local to the stadium. |
| `team_id` | Int64 | ESPN team id (integer). A country keeps its id when its name changes, and West Germany and Germany differ. |
| `team` | String | Team name in the source, as the country was called at that tournament. |
| `player` | String | Player name as the match report spells it, surname in capitals. Join to the squads table on squad_name. |
| `is_starter` | Boolean | True for the starting eleven, False for a substitute who came on. Unused substitutes have no row. |
| `is_captain` | Boolean | True for the captain at kickoff; the source has none for 2 of the 2,136 sides. |
| `on_minute` | Int64 | Official minute the substitute came on (46 for half-time), null for a starter. |
| `on_stoppage_minute` | Int64 | Minute of stoppage time the substitute came on in, null in regular time. |
| `off_minute` | Int64 | Official minute the player was substituted off, null if they were not. A sending-off is in the bookings table. |
| `off_stoppage_minute` | Int64 | Minute of stoppage time the player went off in, null in regular time. |
| `replaced_player` | String | Player the substitute came on for, null for a starter. |
| `squad_name` | String | The same player's name in the squads table, or null when two squad members share it. |
| `shirt_number` | Int64 | Squad shirt number, null where the tournament had none or the player could not be linked. |
| `position` | String | Squad position: GK, DF, MF or FW. |
| `birth_date` | Date | Player's date of birth from the squad list, null where the source has none. |

```python
load_soccer_world_cup_lineups()
```

## load_soccer_world_cup_bookings

Release: [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/soccer_world_cup/bookings.parquet`

:::caution[Coverage]
One season-less file: every card at the men's World Cup, 1930 to 2026, one row per card. Known gap in the source: Josip Šimunić (Croatia v Australia, 2006) has one yellow, not his three and the dismissal. From openfootball (CC0).
:::

### Returns {#load_soccer_world_cup_bookings-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN event id of the match (integer), the id espn_soccer_* functions take; joins the other World Cup tables. |
| `season` | Int64 | Year of the tournament, 1930 to 2026. |
| `date` | Date | Date the match was played, local to the stadium. |
| `team_id` | Int64 | ESPN team id (integer). A country keeps its id when its name changes, and West Germany and Germany differ. |
| `team` | String | Team name in the source, as the country was called at that tournament. |
| `player` | String | Player name as the match report spells it, surname in capitals. Join to the squads table on squad_name. |
| `minute` | Int64 | Official match minute, where the first minute of play is 1. Stoppage time holds at 45, 90, 105 or 120. |
| `stoppage_minute` | Int64 | Minute of stoppage time past the end of the half (2 for 45+2), null in regular time. |
| `card` | String | yellow, second_yellow (a dismissal; the first yellow has its own row) or red. Up to 1990 the source records some dismissals for a second yellow as red. |
| `squad_name` | String | The same player's name in the squads table, or null when two squad members share it. |
| `shirt_number` | Int64 | Squad shirt number, null where the tournament had none or the player could not be linked. |
| `position` | String | Squad position: GK, DF, MF or FW. |
| `birth_date` | Date | Player's date of birth from the squad list, null where the source has none. |

```python
load_soccer_world_cup_bookings()
```

## load_soccer_world_cup_shootouts

Release: [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/soccer_world_cup/shootouts.parquet`

:::caution[Coverage]
One season-less file: every penalty shootout kick at the men's World Cup, 1982 to 2026, in order, with the running score. From openfootball (CC0).
:::

### Returns {#load_soccer_world_cup_shootouts-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN event id of the match (integer), the id espn_soccer_* functions take; joins the other World Cup tables. |
| `season` | Int64 | Year of the tournament, 1930 to 2026. |
| `date` | Date | Date the match was played, local to the stadium. |
| `kick_number` | Int64 | Order of the kick in the shootout, from 1, both teams counted together. |
| `team_id` | Int64 | ESPN id of the kicking team (integer). |
| `team` | String | Team of the kicking player. |
| `player` | String | Player name as the match report spells it, surname in capitals. Join to the squads table on squad_name. |
| `is_scored` | Boolean | True when the kick was scored. |
| `team1_shootout_score` | Int64 | Penalties scored by team1 after this kick. |
| `team2_shootout_score` | Int64 | Penalties scored by team2 after this kick. |
| `squad_name` | String | The same player's name in the squads table, or null when two squad members share it. |
| `shirt_number` | Int64 | Squad shirt number, null where the tournament had none or the player could not be linked. |
| `position` | String | Squad position: GK, DF, MF or FW. |
| `birth_date` | Date | Player's date of birth from the squad list, null where the source has none. |

```python
load_soccer_world_cup_shootouts()
```

## load_soccer_world_cup_referees

Release: [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/soccer_world_cup/referees.parquet`

:::caution[Coverage]
One season-less file: the officials of every men's World Cup match, 1930 to 2026 (one per match in 2026). From openfootball (CC0).
:::

### Returns {#load_soccer_world_cup_referees-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN event id of the match (integer), the id espn_soccer_* functions take; joins the other World Cup tables. |
| `season` | Int64 | Year of the tournament, 1930 to 2026. |
| `date` | Date | Date the match was played, local to the stadium. |
| `official_number` | Int64 | Order in the source: 1 is the referee, 2 and 3 the assistants (linesmen). |
| `official` | String | Name of the match official. |
| `country_code` | String | Three-letter FIFA code of the official's country. |

```python
load_soccer_world_cup_referees()
```

## load_soccer_world_cup_squads

Release: [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/soccer_world_cup/squads.parquet`

:::caution[Coverage]
One season-less file: every men's World Cup squad and head coach, 1930 to 2026, with shirt number, position, birth date, club and caps where the source has them. Two North Korea players of 2010 share the name PAK Nam Chol: tell them apart by shirt_number. From openfootball (CC0).
:::

### Returns {#load_soccer_world_cup_squads-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Year of the tournament, 1930 to 2026. |
| `team_id` | Int64 | ESPN team id (integer). A country keeps its id when its name changes, and West Germany and Germany differ. |
| `team` | String | Team name in the source, as the country was called at that tournament. |
| `player` | String | Player or coach name in the squad list; the other tables carry it as squad_name. |
| `role` | String | player, or manager for the head coach. |
| `shirt_number` | Int64 | Squad shirt number, null where the tournament had none or the player could not be linked. |
| `position` | String | Squad position: GK, DF, MF or FW. |
| `birth_date` | Date | Player's date of birth from the squad list, null where the source has none. |
| `display_name` | String | Name with its accents from the club list, null where the player could not be matched to it. |
| `club` | String | Club at the time of the tournament; the source has none for 2018 and 2022. |
| `club_country_code` | String | Country code of the club, null where the source gives none. |
| `caps` | Int64 | International appearances before the tournament; the source has none for 2018, 2022 and 2026. |

```python
load_soccer_world_cup_squads()
```

## load_soccer_world_cup_stadiums

Release: [soccer_world_cup](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/soccer_world_cup) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/soccer_world_cup/stadiums.parquet`

:::caution[Coverage]
One season-less file: the stadiums of every men's World Cup, 1930 to 2026, one row per stadium and tournament, with capacity and coordinates from 2014 on. From openfootball (CC0).
:::

### Returns {#load_soccer_world_cup_stadiums-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Year of the tournament, 1930 to 2026. |
| `stadium` | String | Stadium name as the match report spells it; joins the matches and stadiums tables with season and city. |
| `city` | String | Host city as the match report spells it; joins the matches table with season and stadium. |
| `country_code` | String | Country code in the source's stadium list, such as BR; FRG for West Germany and ENG for England. |
| `matches` | Int64 | Matches of the tournament played at the stadium. |
| `official_name` | String | Stadium's name in the source's stadium list, with accents. |
| `capacity` | Int64 | Stadium capacity in the source's stadium list, which has it from 2014 on. |
| `latitude` | Float64 | Stadium latitude in decimal degrees, from 2014 on (null for Arena Pantanal). |
| `longitude` | Float64 | Stadium longitude in decimal degrees, from 2014 on (null for Arena Pantanal). |

```python
load_soccer_world_cup_stadiums()
```
