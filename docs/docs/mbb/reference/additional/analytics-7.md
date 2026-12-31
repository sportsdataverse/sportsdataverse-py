---
title: "Men's college basketball — additional Python functions — Analytics: mbb_transfer–ncaa_score"
sidebar_label: "Analytics: mbb_transfer–ncaa_score"
sidebar_position: 24
description: "Men's college basketball — additional Python functions — Analytics: mbb_transfer–ncaa_score — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — Analytics: mbb_transfer–ncaa_score

### mbb_transfer_moves {#mbb_transfer_moves}

`mbb_transfer_moves(seasons: 'int | list[int]', *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Division I transfer moves, read from who played for whom in the box score.

A move into season S is a player with minutes for a Division I team in S whose previous Division I
season was on another team. That season is the latest one with minutes among the four before S, so
a transfer who missed a year (or three), wherever he spent it, counts once, in the season he plays
Division I again. A player with no Division I season in that window is not a move: he may be a
freshman, a junior-college, Division II or overseas signing, or a gap in the data, and the box
score cannot tell which.

A player with minutes for two teams in one season belongs to the one he played more for, so a
mid-season transfer moves once. LIU's women carry their current team id, 112358, in every season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | Destination season(s), named by the year they end (`2026` is 2025-26). Men's sit-outs are complete from 2010 and women's from 2021, when the whole window is covered. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

One row per move side: `season` (Int64, the season he first plays most for the new team), `team_id` (Utf8 ESPN team id), `player_id` (Utf8 ESPN athlete id), `player`, `direction` (`"in"` for the new team, `"out"` for the old one), `prior_team_id`, `prior_season` (Int64, his last Division I season), `prior_min`, `prior_box_bpm` and `talent_points` (Float64: that season's box BPM above replacement times his share of the team's minutes, in points per 100 possessions of team margin; negative below replacement). An `"out"` row carries the season he plays elsewhere, which is later than the season his old team lost him when `prior_season` is not `season - 1`. In a program's first Division I season, a player it already had counts as in from his last Division I team.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the player first plays most for the new team, named by the year it ends (2026 is 2025-26). |
| `team_id` | String | ESPN team id (as text) of the side this row describes, the new team for "in" and the old one for "out". |
| `player_id` | String | The player's ESPN athlete id, as text. |
| `player` | String | Player name in the previous season's box scores. |
| `direction` | String | Move side, "in" (arriving at team_id) or "out" (having left team_id). |
| `prior_team_id` | String | ESPN team id (as text) of the Division I team the player last played for, the one with the most minutes if two. |
| `prior_season` | Int64 | The player's last Division I season before this one; earlier than season - 1 after missing up to three seasons. |
| `prior_min` | Float64 | Minutes the player had for prior_team_id in prior_season. |
| `prior_box_bpm` | Float64 | The player's box plus-minus for prior_team_id in prior_season (mbb_player_value box_bpm), points per 100 possessions. |
| `talent_points` | Float64 | The player's worth to prior_team_id in prior_season: prior_box_bpm above the replacement level times a share of the team's minutes (five shares a team), in points per 100 possessions of team margin. Negative below replacement. The box BPM weights were fitted on 2025-2026, so they are later information for an earlier season. |

**Raises**

| Exception | Description |
|---|---|
| `SeasonNotFoundError` | If a season has no covered season before it (men 2006, women 2017 and earlier). |
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
import polars as pl

from sportsdataverse.mbb import mbb_transfer_moves

moves = mbb_transfer_moves(2026)
moves.filter(pl.col("direction") == "in").sort("talent_points", descending=True).head(10)
```

### ncaa_box_events {#ncaa_box_events}

`ncaa_box_events(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Each player's box counts per stats.ncaa.org event, the input of the stint and split box.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows, in release order (`season`, `contest_id`, `event_team_espn_team_id`, `player_1_id`, `player_2_id`, `event_type`, `event_result`, `shot_value`). |

**Returns**

Rows in `sportsdataverse._common.game_stints.box_event_schema` (String player ids), `order` the event's row in the release (the stint rows' `order`): one per event with a count for its `player_1_id`, and one per assisted field goal for its `player_2_id`. An event with no player id or no ESPN team id (a non-D1 side) has no row.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `game_id` | String | stats.ncaa.org contest id. |
| `team_id` | Int64 | ESPN team id; a non-D1 team has none and gets no rows. |
| `player_id` | String | stats.ncaa.org player id. |
| `order` | Int64 | The action's place in the game: the stint rows' order (stats.nba.com order_index; for college the event's row in the pbp release). |
| `points` | Int64 | Points the player scored: 2 or 3 per made field goal and 1 per made free throw. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goals attempted. |
| `fg3m` | Int64 | Three-pointers made. |
| `fg3a` | Int64 | Three-pointers attempted. |
| `ftm` | Int64 | Free throws made. |
| `fta` | Int64 | Free throws attempted. |
| `oreb` | Int64 | Offensive rebounds (a team rebound is no player's). |
| `dreb` | Int64 | Defensive rebounds (a team rebound is no player's). |
| `ast` | Int64 | Assists: made field goals the play-by-play credits them as the passer on. |
| `stl` | Int64 | Steals they are credited with. |
| `blk` | Int64 | Shots they blocked. |
| `tov` | Int64 | Turnovers (a team turnover is no player's). |
| `pf` | Int64 | Personal fouls (technicals are not counted). |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp
from sportsdataverse.mbb.mbb_game_stints import ncaa_box_events
ncaa_box_events(load_ncaa_mbb_pbp(2025)).head()
```

### ncaa_coach_stints {#ncaa_coach_stints}

`ncaa_coach_stints(coaches: 'pl.DataFrame', records: 'pl.DataFrame') -> 'pl.DataFrame'`

The card coach of each team-season as a whole-season stint, unless the card says the season changed hands.

A card whose season record (`coach_season_records`) is short of the team's by more than
a game and more than a loss marks a mid-season change, and its figures are not the card
coach's own games: on Sports-Reference they are the other coach's (Ole Miss 2017-18's card
names Andy Kennedy with 1-4, Tony Madlock's five games; Kennedy went 11-16). Such a team-season
gets no stint, so it stays uncredited (and is counted in a log line). Otherwise -- the record
matches, is a loss off, drops vacated wins (never losses), or cannot be computed -- the card
coach has the whole season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `coaches` | `DataFrame` |  | `ncaa_team_coaches` rows, with the season before each wanted one for the record difference. |
| `records` | `DataFrame` |  | The teams' season records: `season`, `team_id`, `games`, `losses` (as `sportsdataverse._common.team_luck.season_records` gives them). |

**Returns**

Stints in `~sportsdataverse._common.coach_seasons.STINTS_SCHEMA` with no counts and `position="any"`, one per team-season with a card, an ESPN team id (cards with none are counted in a log line) and no mid-season change.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `team_id` | Int64 | ESPN team id of the school (from the card's NCAA team-season crosswalk). |
| `coach_id` | Int64 | NCAA person id of the card's head coach (stats.ncaa.org /people/{id}). |
| `coach` | String | Head coach's name on the card. |
| `games` | Int64 | Always null here; the card coach has the whole season (a season the card shows changing hands has no stint). |
| `wins` | Int64 | Always null here, as games. |
| `position` | String | Always any; one whole-season stint per team-season. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If two cards name a coach for the same (season, team_id). |

### ncaa_impact_rows {#ncaa_impact_rows}

`ncaa_impact_rows(pbp: 'pl.DataFrame', possessions: 'pl.DataFrame', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Map the stats.ncaa.org pbp and possessions onto the game-impact row frame.

One row per event (the clock since the previous event in the period and the points scored on
it, on that event's lineup; a free throw on the lineup at its own foul (the latest, or the one logged after it at the same clock reading; not an earlier period's once clock has run)) and one per
possession (its lineup and which side had it, `poss_team == home`). The clock left in a
period after its last event goes to that event's lineup, so each period's clock is whole. The
possessions of a contest with no pbp events, and those whose `poss_team` is neither side,
are dropped.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows, in release (game) order, with the cumulative `game_seconds` and the `period`. |
| `possessions` | `DataFrame` |  | `load_ncaa_mbb_possessions` / `load_ncaa_wbb_possessions` rows. |
| `league` | `str` | `'mens'` | `"mens"` (20-minute halves) or `"womens"` (10-minute quarters from 2016, halves before); overtimes are 5 minutes. |

**Returns**

Rows in `sportsdataverse._common.game_impact.impact_row_schema` with String player ids.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the action or possession. |
| `game_id` | String | stats.ncaa.org contest id. |
| `home_team_id` | Int64 | Home ESPN team id (null for a non-D1 team). |
| `away_team_id` | Int64 | Away ESPN team id (null for a non-D1 team). |
| `home_1` | String | Home player 1 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_2` | String | Home player 2 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_3` | String | Home player 3 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_4` | String | Home player 4 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_5` | String | Home player 5 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_1` | String | Away player 1 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_2` | String | Away player 2 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_3` | String | Away player 3 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_4` | String | Away player 4 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_5` | String | Away player 5 on the floor (on a free throw, the player on the floor at the last foul). |
| `seconds` | Float64 | Game clock that ran into this action (0 on a possession row). |
| `home_pts` | Int64 | Points the home team scored on this action (0 on a possession row). |
| `away_pts` | Int64 | Points the away team scored on this action (0 on a possession row). |
| `home_poss` | Int64 | 1 on a possession row where the home team has the ball, else 0. |
| `away_poss` | Int64 | 1 on a possession row where the away team has the ball, else 0. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp, load_ncaa_mbb_possessions
from sportsdataverse.mbb.mbb_game_impact import ncaa_impact_rows
rows = ncaa_impact_rows(load_ncaa_mbb_pbp(2025), load_ncaa_mbb_possessions(2025))
```

### ncaa_lineup_count_rows {#ncaa_lineup_count_rows}

`ncaa_lineup_count_rows(pbp: 'pl.DataFrame', *, league: 'str' = 'mens', shots: 'pl.DataFrame | None' = None) -> 'pl.DataFrame'`

Map the stats.ncaa.org pbp onto the lineup-seasons count frame.

Each shot, free throw, rebound and turnover counts for the side whose `event_team` it is,
on the lineup at the event; a free throw on the lineup at the most recent foul
(`sportsdataverse._common.game_impact.credit_free_throws_to_foul_lineup`), unless that
foul is from an earlier period and clock has run in the free throw's. Events with no count are
dropped.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows, in release (game) order. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`: halves, or the women's quarters from 2016, set where each period's clock starts. |
| `shots` | `DataFrame \| None` | `None` | `load_ncaa_mbb_shots` / `load_ncaa_wbb_shots` rows of the same contests (from 2019): a two the chart places under 4 ft is a rim attempt whatever its type. Without them (or for a shot they do not pair) the rim is a dunk, layup or tip-in, or a hook in the paint. Without `shots` (or with none), a `shot_distance` column already on `pbp` (`~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_pbp_shot_locations`) is read as is; with them, the pairing replaces it. |

**Returns**

One row per counted event in `sportsdataverse._common.lineup_seasons.lineup_count_schema` (with the shot zones) and String player ids.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends. |
| `game_id` | String | stats.ncaa.org contest id. |
| `home_team_id` | Int64 | ESPN team id of the home side. |
| `away_team_id` | Int64 | ESPN team id of the away side. |
| `home_1` | String | stats.ncaa.org id of home player 1 on the floor at the event (a free throw: at the last foul). |
| `home_2` | String | stats.ncaa.org id of home player 2 on the floor at the event (a free throw: at the last foul). |
| `home_3` | String | stats.ncaa.org id of home player 3 on the floor at the event (a free throw: at the last foul). |
| `home_4` | String | stats.ncaa.org id of home player 4 on the floor at the event (a free throw: at the last foul). |
| `home_5` | String | stats.ncaa.org id of home player 5 on the floor at the event (a free throw: at the last foul). |
| `away_1` | String | stats.ncaa.org id of away player 1 on the floor at the event (a free throw: at the last foul). |
| `away_2` | String | stats.ncaa.org id of away player 2 on the floor at the event (a free throw: at the last foul). |
| `away_3` | String | stats.ncaa.org id of away player 3 on the floor at the event (a free throw: at the last foul). |
| `away_4` | String | stats.ncaa.org id of away player 4 on the floor at the event (a free throw: at the last foul). |
| `away_5` | String | stats.ncaa.org id of away player 5 on the floor at the event (a free throw: at the last foul). |
| `home_fga` | Int64 | The home side's field-goal attempts on the event (0 or 1). |
| `home_fgm` | Int64 | The home side's field goals made on the event (0 or 1). |
| `home_fg3a` | Int64 | The home side's three-point attempts on the event (0 or 1). |
| `home_fg3m` | Int64 | The home side's threes made on the event (0 or 1). |
| `home_fta` | Int64 | The home side's free-throw attempts on the event (0 or 1). |
| `home_oreb` | Int64 | The home side's offensive rebounds on the event (0 or 1). |
| `home_dreb` | Int64 | The home side's defensive rebounds on the event (0 or 1). |
| `home_tov` | Int64 | The home side's turnovers on the event (0 or 1). |
| `home_rima` | Int64 | The home side's rim attempts on the event (0 or 1). |
| `home_rimm` | Int64 | The home side's rim makes on the event (0 or 1). |
| `home_mida` | Int64 | The home side's mid-range attempts on the event (0 or 1). |
| `home_midm` | Int64 | The home side's mid-range makes on the event (0 or 1). |
| `away_fga` | Int64 | The away side's field-goal attempts on the event (0 or 1). |
| `away_fgm` | Int64 | The away side's field goals made on the event (0 or 1). |
| `away_fg3a` | Int64 | The away side's three-point attempts on the event (0 or 1). |
| `away_fg3m` | Int64 | The away side's threes made on the event (0 or 1). |
| `away_fta` | Int64 | The away side's free-throw attempts on the event (0 or 1). |
| `away_oreb` | Int64 | The away side's offensive rebounds on the event (0 or 1). |
| `away_dreb` | Int64 | The away side's defensive rebounds on the event (0 or 1). |
| `away_tov` | Int64 | The away side's turnovers on the event (0 or 1). |
| `away_rima` | Int64 | The away side's rim attempts on the event (0 or 1). |
| `away_rimm` | Int64 | The away side's rim makes on the event (0 or 1). |
| `away_mida` | Int64 | The away side's mid-range attempts on the event (0 or 1). |
| `away_midm` | Int64 | The away side's mid-range makes on the event (0 or 1). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`, or `shots` lacks a column the chart pairing reads (`~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_pbp_shot_locations`). |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp
from sportsdataverse.mbb.mbb_lineup_seasons import ncaa_lineup_count_rows
rows = ncaa_lineup_count_rows(load_ncaa_mbb_pbp(2025))
```

### ncaa_mbb_lineups {#ncaa_mbb_lineups}

`ncaa_mbb_lineups(pbp: 'pl.DataFrame', *, include_transition: 'bool' = False, fix_tip_in: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Aggregate bigballR-contract play-by-play into per-lineup stats.

Port of bigballR `get_lineups` (`all_functions.R:1945-2521`). Rows
with any missing on-court player and substitution rows are dropped, each
row's home/away five are byte-sorted so a lineup always occupies the same
columns, and the home + away passes are combined per `(p1..p5, team)`.
Ratios are derived from the summed counters, rounded to 3 decimals, and
NA/Inf are zeroed exactly where R does it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract (`parse_ncaa_bb_game_pbp` output). May span multiple games. |
| `include_transition` | `bool` | `False` | When True, append the `_trans`/`_half` split surface plus `o_trans_pct`/`d_trans_pct` (213 columns total). |
| `fix_tip_in` | `bool` | `True` | When True (default), rim stats count the scrape engine's real `"Tip In"` vocabulary. When False, reproduce R's literal `"Tip-In"` test (`all_functions.R:2012`) — tip-ins silently excluded — for oracle parity. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with one row per lineup+team — 75 columns (`LINEUPS_COLUMNS`) or 213 with `include_transition=True` (`LINEUPS_TRANSITION_COLUMNS`), rows sorted by `p1..p5, team`. Empty input yields an empty frame with the documented schema.

| col_name | type | description |
|---|---|---|
| `p1` | String | First on-court player of the five-man lineup after the five are sorted in byte (C-locale) order, so the same lineup always fills the same p1-p5 slots. |
| `p2` | String | Second on-court player of the five-man lineup after the five are sorted in byte (C-locale) order. |
| `p3` | String | Third on-court player of the five-man lineup after the five are sorted in byte (C-locale) order. |
| `p4` | String | Fourth on-court player of the five-man lineup after the five are sorted in byte (C-locale) order. |
| `p5` | String | Fifth on-court player of the five-man lineup after the five are sorted in byte (C-locale) order. |
| `team` | String | Team-side label or team identifier. |
| `mins` | Float64 | Total minutes the lineup was on the court, summed from play-by-play event lengths (seconds divided by 60) and rounded to 3 decimals. |
| `o_mins` | Float64 | Minutes the lineup was on the court while its team had possession, summed from play-by-play event lengths. |
| `d_mins` | Float64 | Minutes the lineup was on the court while the opponent had possession, summed from play-by-play event lengths. |
| `o_poss` | Float64 | Number of distinct offensive possessions (unique game id + possession number) the lineup played. |
| `d_poss` | Float64 | Number of distinct defensive possessions (unique game id + possession number) the lineup played. |
| `ortg` | Float64 | Offensive rating: the lineup team's points per 100 offensive possessions, rounded to 3 decimals (0 when there were no possessions). |
| `drtg` | Float64 | Defensive rating: opponent points allowed per 100 defensive possessions while the lineup was on the court, rounded to 3 decimals (0 when there were no possessions). |
| `netrtg` | Float64 | Net rating: offensive rating minus defensive rating, computed from the unrounded ratings and then rounded to 3 decimals. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points scored by the opponent while the lineup was on the court. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Field goal attempts (2s and 3s) by the opponent while the lineup was on the court. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Field goals made by the opponent while the lineup was on the court. |
| `tpa` | Float64 | Three-point attempts by the lineup's team while the lineup was on the court. |
| `d_tpa` | Float64 | Three-point attempts by the opponent while the lineup was on the court. |
| `tpm` | Float64 | Three-pointers made by the lineup's team while the lineup was on the court. |
| `d_tpm` | Float64 | Three-pointers made by the opponent while the lineup was on the court. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Free throw attempts by the opponent while the lineup was on the court. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Free throws made by the opponent while the lineup was on the court. |
| `rima` | Float64 | Rim shot attempts by the lineup's team: events whose type is in the rim-shot vocabulary. Tip-ins are counted unless fix_tip_in is False. |
| `d_rima` | Float64 | Rim shot attempts by the opponent while the lineup was on the court. |
| `rimm` | Float64 | Made rim shots by the lineup's team while the lineup was on the court. |
| `d_rimm` | Float64 | Made rim shots by the opponent while the lineup was on the court. |
| `orb` | Float64 | Offensive rebounds by the lineup's team while the lineup was on the court. |
| `d_orb` | Float64 | Offensive rebounds by the opponent while the lineup was on the court. |
| `drb` | Float64 | Defensive rebounds by the lineup's team while the lineup was on the court. |
| `d_drb` | Float64 | Defensive rebounds by the opponent while the lineup was on the court. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocked shots credited to the opponent (blocks of the lineup team's shots) while the lineup was on the court. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent while the lineup was on the court. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Opponent events carrying a secondary (assisting) player, i.e. opponent assists, while the lineup was on the court. |
| `e_poss` | Float64 | Estimated possessions: the average of the team and opponent estimates, each computed as FGA + weight × FTA − ORB + TO (college free-throw weight) and rounded to whole numbers. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field goal percentage (d_fgm / d_fga) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `tpp` | Float64 | Three-point percentage (tpm / tpa) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `d_tpp` | Float64 | Opponent three-point percentage (d_tpm / d_tpa) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `ftp` | Float64 | Free throw percentage (ftm / fta) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `d_ftp` | Float64 | Opponent free throw percentage (d_ftm / d_fta) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `efg_pct` | Float64 | Effective field goal percentage, (fgm + 0.5 × tpm) / fga, as a fraction rounded to 3 decimals; 0 when undefined. |
| `d_efg_pct` | Float64 | Opponent effective field goal percentage, (d_fgm + 0.5 × d_tpm) / d_fga, rounded to 3 decimals; 0 when undefined. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true shooting percentage, (d_pts / 2) / (d_fga + 0.475 × d_fta), rounded to 3 decimals; 0 when undefined. |
| `rim_pct` | Float64 | Rim shot make rate (rimm / rima) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `d_rim_pct` | Float64 | Opponent rim shot make rate (d_rimm / d_rima) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `mid_pct` | Float64 | Mid-range make rate: (fgm − rimm − tpm) / (fga − rima − tpa), rounded to 3 decimals; 0 when undefined. |
| `d_mid_pct` | Float64 | Opponent mid-range make rate: (d_fgm − d_rimm − d_tpm) / (d_fga − d_rima − d_tpa), rounded to 3 decimals; 0 when undefined. |
| `tp_rate` | Float64 | Share of field goal attempts that were threes (tpa / fga), rounded to 3 decimals; 0 when undefined. |
| `d_tp_rate` | Float64 | Share of opponent field goal attempts that were threes (d_tpa / d_fga), rounded to 3 decimals; 0 when undefined. |
| `rim_rate` | Float64 | Share of field goal attempts that were rim shots (rima / fga), rounded to 3 decimals; 0 when undefined. |
| `d_rim_rate` | Float64 | Share of opponent field goal attempts that were rim shots (d_rima / d_fga), rounded to 3 decimals; 0 when undefined. |
| `mid_rate` | Float64 | Share of field goal attempts that were mid-range shots, (fga − rima − tpa) / fga, rounded to 3 decimals; 0 when undefined. |
| `d_mid_rate` | Float64 | Share of opponent field goal attempts that were mid-range shots, (d_fga − d_rima − d_tpa) / d_fga, rounded to 3 decimals; 0 when undefined. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free throw rate (d_fta / d_fga), rounded to 3 decimals; 0 when undefined. |
| `ast_rate` | Float64 | Share of made field goals that were assisted (ast / fgm), rounded to 3 decimals; 0 when undefined. |
| `d_ast_rate` | Float64 | Share of opponent made field goals that were assisted (d_ast / d_fgm), rounded to 3 decimals; 0 when undefined. |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per defensive possession (d_to / d_poss), rounded to 3 decimals; 0 when undefined. |
| `blk_rate` | Float64 | Blocks by the lineup's team per opponent field goal attempt (blk / d_fga), rounded to 3 decimals; 0 when undefined. |
| `o_blk_rate` | Float64 | Share of the lineup team's field goal attempts that the opponent blocked (d_blk / fga), rounded to 3 decimals; 0 when undefined. |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average seconds per offensive possession (o_mins / o_poss × 60), rounded to 3 decimals; 0 when undefined. |
| `d_time_per_poss` | Float64 | Average seconds per defensive possession (d_mins / d_poss × 60), rounded to 3 decimals; 0 when undefined. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineups import ncaa_mbb_lineups
lineups = ncaa_mbb_lineups(pbp)
print(lineups.shape)

# Transition/half-court splits, pandas out

df_pd = ncaa_mbb_lineups(pbp, include_transition=True, return_as_pandas=True)

# Pipeline next step (one line)

lineups.filter(pl.col("mins") > 10).sort("netrtg", descending=True).head()
```

### ncaa_mbb_on_off {#ncaa_mbb_on_off}

`ncaa_mbb_on_off(players: 'str | Sequence[str]', lineups: 'pl.DataFrame', *, included: 'str | Sequence[str] | None' = None, excluded: 'str | Sequence[str] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Team stats for every on/off combination of the given players.

Port of bigballR `on_off_generator` (`all_functions.R:2555-2749`,
`include_transition=F` path). For k players, all `2^k` on/off
assignments are enumerated in R's `expand.grid` order (first player
varies fastest; first row all-On, last all-Off); each combination sums
the lineups whose membership matches exactly, re-derives the full ratio
block (including `e_poss`), rounds to 3 decimals, and zeroes NA/Inf.
Combinations matching zero lineups produce an all-zero row.

Faithful R quirk (kept, flagged): when `included`/`excluded` is
passed, the base lineup set comes from the membership filter ONLY — the
inferred-team filter is skipped (`all_functions.R:2584-2589`), so an
included player on another team would leak that team's lineups in.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `players` | `str \| Sequence[str]` |  | Player name(s) to split on (the `Status` axis). |
| `lineups` | `DataFrame` |  | Lineups frame from `ncaa_mbb_lineups`. |
| `included` | `str \| Sequence[str] \| None` | `None` | Optional membership filter forwarded to `ncaa_mbb_player_lineups` (replaces the team filter). |
| `excluded` | `str \| Sequence[str] \| None` | `None` | Optional membership filter forwarded to `ncaa_mbb_player_lineups` (replaces the team filter). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with `2^k` rows — `status` (e.g. `"A.PLAYER On | B.PLAYER Off"`) + the 69 stat columns (`ON_OFF_COLUMNS`).

| col_name | type | description |
|---|---|---|
| `status` | String | Status label. |
| `mins` | Float64 | Total minutes played by the lineups matching this on/off combination, summed across those lineups; 0 when no lineup matches. |
| `o_mins` | Float64 | Minutes the matching lineups spent on offense, summed across lineups. |
| `d_mins` | Float64 | Minutes the matching lineups spent on defense, summed across lineups. |
| `o_poss` | Float64 | Offensive possessions played by the matching lineups, summed across lineups. |
| `d_poss` | Float64 | Defensive possessions (opponent possessions) faced by the matching lineups, summed across lineups. |
| `ortg` | Float64 | Offensive rating: points scored per 100 offensive possessions (pts / o_poss × 100), rounded to 3 decimals; 0 when there are no possessions. |
| `drtg` | Float64 | Defensive rating: opponent points allowed per 100 defensive possessions (d_pts / d_poss × 100), rounded to 3 decimals; 0 when there are no possessions. |
| `netrtg` | Float64 | Net rating: offensive rating minus defensive rating, computed from the unrounded ratings and then rounded to 3 decimals. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points scored by the opponent against the matching lineups, summed across lineups. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Opponent field-goal attempts against the matching lineups, summed across lineups. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Opponent field goals made against the matching lineups, summed across lineups. |
| `tpa` | Float64 | Three-point attempts by the matching lineups, summed across lineups. |
| `d_tpa` | Float64 | Opponent three-point attempts against the matching lineups, summed across lineups. |
| `tpm` | Float64 | Three-pointers made by the matching lineups, summed across lineups. |
| `d_tpm` | Float64 | Opponent three-pointers made against the matching lineups, summed across lineups. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Opponent free-throw attempts against the matching lineups, summed across lineups. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Opponent free throws made against the matching lineups, summed across lineups. |
| `rima` | Float64 | Field-goal attempts at the rim by the matching lineups, summed across lineups. |
| `d_rima` | Float64 | Opponent field-goal attempts at the rim against the matching lineups, summed across lineups. |
| `rimm` | Float64 | Field goals made at the rim by the matching lineups, summed across lineups. |
| `d_rimm` | Float64 | Opponent field goals made at the rim against the matching lineups, summed across lineups. |
| `orb` | Float64 | Offensive rebounds grabbed by the matching lineups, summed across lineups. |
| `d_orb` | Float64 | Offensive rebounds grabbed by the opponent against the matching lineups, summed across lineups. |
| `drb` | Float64 | Defensive rebounds grabbed by the matching lineups, summed across lineups. |
| `d_drb` | Float64 | Defensive rebounds grabbed by the opponent while the matching lineups were on offense, summed across lineups. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocks recorded by the opponent against the matching lineups' shots, summed across lineups. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent against the matching lineups, summed across lineups. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Assists recorded by the opponent against the matching lineups, summed across lineups. |
| `e_poss` | Float64 | Estimated possessions: the average of the team and opponent estimates. Each estimate is FGA + a college free-throw weight × FTA − ORB + TO, rounded to a whole number before averaging. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field-goal percentage as a fraction (d_fgm / d_fga), rounded to 3 decimals; 0 when there are no attempts. |
| `tpp` | Float64 | Three-point percentage as a fraction (tpm / tpa), rounded to 3 decimals; 0 when there are no attempts. |
| `d_tpp` | Float64 | Opponent three-point percentage as a fraction (d_tpm / d_tpa), rounded to 3 decimals; 0 when there are no attempts. |
| `ftp` | Float64 | Free-throw percentage as a fraction (ftm / fta), rounded to 3 decimals; 0 when there are no attempts. |
| `d_ftp` | Float64 | Opponent free-throw percentage as a fraction (d_ftm / d_fta), rounded to 3 decimals; 0 when there are no attempts. |
| `efg_pct` | Float64 | Effective field-goal percentage as a fraction ((fgm + 0.5 × tpm) / fga), rounded to 3 decimals. |
| `d_efg_pct` | Float64 | Opponent effective field-goal percentage as a fraction ((d_fgm + 0.5 × d_tpm) / d_fga), rounded to 3 decimals. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true-shooting percentage as a fraction ((d_pts / 2) / (d_fga + 0.475 × d_fta)), rounded to 3 decimals. |
| `rim_pct` | Float64 | Field-goal percentage on shots at the rim as a fraction (rimm / rima), rounded to 3 decimals. |
| `d_rim_pct` | Float64 | Opponent field-goal percentage on shots at the rim as a fraction (d_rimm / d_rima), rounded to 3 decimals. |
| `mid_pct` | Float64 | Mid-range field-goal percentage as a fraction, where mid-range means non-rim two-pointers: (fgm − rimm − tpm) / (fga − rima − tpa). |
| `d_mid_pct` | Float64 | Opponent mid-range field-goal percentage as a fraction: (d_fgm − d_rimm − d_tpm) / (d_fga − d_rima − d_tpa). |
| `tp_rate` | Float64 | Share of field-goal attempts that were three-pointers (tpa / fga), rounded to 3 decimals. |
| `d_tp_rate` | Float64 | Share of opponent field-goal attempts that were three-pointers (d_tpa / d_fga), rounded to 3 decimals. |
| `rim_rate` | Float64 | Share of field-goal attempts taken at the rim (rima / fga), rounded to 3 decimals. |
| `d_rim_rate` | Float64 | Share of opponent field-goal attempts taken at the rim (d_rima / d_fga), rounded to 3 decimals. |
| `mid_rate` | Float64 | Share of field-goal attempts that were mid-range, non-rim two-pointers ((fga − rima − tpa) / fga), rounded to 3 decimals. |
| `d_mid_rate` | Float64 | Share of opponent field-goal attempts that were mid-range, non-rim two-pointers ((d_fga − d_rima − d_tpa) / d_fga), rounded to 3 decimals. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free-throw rate: free-throw attempts per field-goal attempt (d_fta / d_fga), rounded to 3 decimals. |
| `ast_rate` | Float64 | Share of made field goals that were assisted (ast / fgm), rounded to 3 decimals. |
| `d_ast_rate` | Float64 | Share of opponent made field goals that were assisted (d_ast / d_fgm), rounded to 3 decimals. |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per defensive possession (d_to / d_poss), rounded to 3 decimals. |
| `blk_rate` | Float64 | Share of opponent field-goal attempts blocked by the matching lineups (blk / d_fga), rounded to 3 decimals. |
| `o_blk_rate` | Float64 | Share of the matching lineups' own field-goal attempts blocked by the opponent (d_blk / fga), rounded to 3 decimals. |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average length of an offensive possession in seconds (o_mins / o_poss × 60), rounded to 3 decimals. |
| `d_time_per_poss` | Float64 | Average length of a defensive possession in seconds (d_mins / d_poss × 60), rounded to 3 decimals. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the players' team cannot be uniquely inferred from the lineups (R's `"ERROR- Player team not found"`). |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineups import ncaa_mbb_on_off
split = ncaa_mbb_on_off("KEATON.WAGLER", lineups)
print(split.shape)

# Two-player interaction

duo = ncaa_mbb_on_off(["A.PLAYER", "B.PLAYER"], lineups)

# Pipeline next step (one line)

split.select("status", "netrtg")
```

### ncaa_mbb_player_combos {#ncaa_mbb_player_combos}

`ncaa_mbb_player_combos(lineups: 'pl.DataFrame', *, n: 'int' = 2, min_mins: 'float' = 0, included: 'str | Sequence[str] | None' = None, excluded: 'str | Sequence[str] | None' = None, include_transition: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Team stats for every n-player combination on the court together.

Port of bigballR `get_player_combos` + `team_comb`
(`get_player_combos.R:19-38` + `:42-191`). Combos are enumerated per
team over the byte-sorted unique player pool (lexicographic
`gtools::combinations` order), filtered to combos whose lineups total
strictly more than `min_mins` minutes, then each combo's lineup rows
are summed and the ratio block re-derived. **Rounding is 2 decimals**
here (R rounds 3 in `get_lineups` / `on_off_generator`) and `e_poss`
is the SUM of the per-lineup estimates, not a recompute — both faithful.

R's `include_transition` switch is dead code (an exact-match guard at
`get_player_combos.R:28-30` always forces it back to `FALSE`); the
port implements the suffix-match intent but keeps the `False` default,
which is the only R-reachable behavior.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineups` | `DataFrame` |  | Lineups frame from `ncaa_mbb_lineups`. |
| `n` | `int` | `2` | Combination size, 1-5. |
| `min_mins` | `float` | `0` | Keep combos with total on-court minutes strictly greater than this (summed over the rounded per-lineup `mins`). |
| `included` | `str \| Sequence[str] \| None` | `None` | Player name(s) that must be on the court in every lineup considered. |
| `excluded` | `str \| Sequence[str] \| None` | `None` | Player name(s) that must be off the court in every lineup considered. |
| `include_transition` | `bool` | `False` | Re-derive the `_trans`/`_half` ratio surface (requires a transition lineups frame; forced `False` otherwise). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with one row per combo: `team, p1..pn` + the stat surface of the input frame. Teams appear in byte-sorted order.

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `p1` | String | First player of the on-court combination, as named in the lineups frame (e.g., "KEATON.WAGLER"). Players within a combo are in byte-sorted (lexicographic) order. |
| `p2` | String | Second player of the on-court combination, in byte-sorted order after p1. Present when the combination size is 2 or more. |
| `mins` | Float64 | Total minutes the combination was on the court together, summed over every lineup that contains all its players and rounded to 2 decimals. |
| `o_mins` | Float64 | Minutes the combination spent on offense, summed over the lineups that contain it. |
| `d_mins` | Float64 | Minutes the combination spent on defense, summed over the lineups that contain it. |
| `o_poss` | Float64 | Offensive possessions played with the combination on the court, summed across its lineups. |
| `d_poss` | Float64 | Defensive possessions played with the combination on the court, summed across its lineups. |
| `ortg` | Float64 | Offensive rating: team points per 100 offensive possessions (pts / o_poss * 100) with the combination on the court. Rounded to 2 decimals; 0 when undefined. |
| `drtg` | Float64 | Defensive rating: opponent points per 100 defensive possessions (d_pts / d_poss * 100) with the combination on the court. Rounded to 2 decimals; 0 when undefined. |
| `netrtg` | Float64 | Net rating: offensive rating minus defensive rating, computed from the unrounded ratings and then rounded to 2 decimals. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points scored by the opponent while the combination was on the court. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Field goals attempted by the opponent while the combination was on the court. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Field goals made by the opponent while the combination was on the court. |
| `tpa` | Float64 | Three-point field goals attempted by the team while the combination was on the court. |
| `d_tpa` | Float64 | Three-point field goals attempted by the opponent while the combination was on the court. |
| `tpm` | Float64 | Three-point field goals made by the team while the combination was on the court. |
| `d_tpm` | Float64 | Three-point field goals made by the opponent while the combination was on the court. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Free throws attempted by the opponent while the combination was on the court. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Free throws made by the opponent while the combination was on the court. |
| `rima` | Float64 | Shots at the rim attempted by the team while the combination was on the court. |
| `d_rima` | Float64 | Shots at the rim attempted by the opponent while the combination was on the court. |
| `rimm` | Float64 | Shots at the rim made by the team while the combination was on the court. |
| `d_rimm` | Float64 | Shots at the rim made by the opponent while the combination was on the court. |
| `orb` | Float64 | Offensive rebounds grabbed by the team while the combination was on the court. |
| `d_orb` | Float64 | Offensive rebounds grabbed by the opponent while the combination was on the court. |
| `drb` | Float64 | Defensive rebounds grabbed by the team while the combination was on the court. |
| `d_drb` | Float64 | Defensive rebounds grabbed by the opponent while the combination was on the court. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocks recorded by the opponent (shots by the combination's team that were blocked) while the combination was on the court. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent while the combination was on the court. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Assists recorded by the opponent while the combination was on the court. |
| `e_poss` | Float64 | Estimated possessions for the combination, taken as the sum of the per-lineup estimates rather than recomputed from the summed box stats. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field-goal percentage as a fraction (d_fgm / d_fga) with the combination on the court. Rounded to 2 decimals; 0 when there are no attempts. |
| `tpp` | Float64 | Team three-point percentage as a fraction (tpm / tpa) with the combination on the court. Rounded to 2 decimals; 0 when there are no attempts. |
| `d_tpp` | Float64 | Opponent three-point percentage as a fraction (d_tpm / d_tpa) with the combination on the court. Rounded to 2 decimals; 0 when there are no attempts. |
| `ftp` | Float64 | Team free-throw percentage as a fraction (ftm / fta) with the combination on the court. Rounded to 2 decimals; 0 when there are no attempts. |
| `d_ftp` | Float64 | Opponent free-throw percentage as a fraction (d_ftm / d_fta) with the combination on the court. Rounded to 2 decimals; 0 when there are no attempts. |
| `efg_pct` | Float64 | Team effective field-goal percentage as a fraction, (fgm + 0.5 * tpm) / fga, with the combination on the court. Rounded to 2 decimals. |
| `d_efg_pct` | Float64 | Opponent effective field-goal percentage as a fraction, (d_fgm + 0.5 * d_tpm) / d_fga, with the combination on the court. Rounded to 2 decimals. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true-shooting percentage as a fraction, (d_pts / 2) / (d_fga + 0.475 * d_fta), with the combination on the court. Rounded to 2 decimals. |
| `rim_pct` | Float64 | Team field-goal percentage on shots at the rim as a fraction (rimm / rima). Rounded to 2 decimals; 0 when there are no attempts. |
| `d_rim_pct` | Float64 | Opponent field-goal percentage on shots at the rim as a fraction (d_rimm / d_rima). Rounded to 2 decimals; 0 when there are no attempts. |
| `mid_pct` | Float64 | Team mid-range field-goal percentage as a fraction. Mid-range makes and attempts are the field goals left after removing rim and three-point shots. Rounded to 2 decimals. |
| `d_mid_pct` | Float64 | Opponent mid-range field-goal percentage as a fraction. Mid-range makes and attempts are the field goals left after removing rim and three-point shots. Rounded to 2 decimals. |
| `tp_rate` | Float64 | Share of team field-goal attempts that were three-pointers (tpa / fga). Rounded to 2 decimals. |
| `d_tp_rate` | Float64 | Share of opponent field-goal attempts that were three-pointers (d_tpa / d_fga). Rounded to 2 decimals. |
| `rim_rate` | Float64 | Share of team field-goal attempts taken at the rim (rima / fga). Rounded to 2 decimals. |
| `d_rim_rate` | Float64 | Share of opponent field-goal attempts taken at the rim (d_rima / d_fga). Rounded to 2 decimals. |
| `mid_rate` | Float64 | Share of team field-goal attempts that were mid-range shots, i.e. (fga - rima - tpa) / fga. Rounded to 2 decimals. |
| `d_mid_rate` | Float64 | Share of opponent field-goal attempts that were mid-range shots, i.e. (d_fga - d_rima - d_tpa) / d_fga. Rounded to 2 decimals. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free-throw rate: free throws attempted per field-goal attempt (d_fta / d_fga). Rounded to 2 decimals. |
| `ast_rate` | Float64 | Share of team made field goals that were assisted (ast / fgm). Rounded to 2 decimals. |
| `d_ast_rate` | Float64 | Share of opponent made field goals that were assisted (d_ast / d_fgm). Rounded to 2 decimals. |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per defensive possession (d_to / d_poss) with the combination on the court. Rounded to 2 decimals. |
| `blk_rate` | Float64 | Team blocks per opponent field-goal attempt (blk / d_fga) with the combination on the court. Rounded to 2 decimals. |
| `o_blk_rate` | Float64 | Share of team field-goal attempts blocked by the opponent (d_blk / fga) with the combination on the court. Rounded to 2 decimals. |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average seconds per offensive possession (o_mins / o_poss * 60) with the combination on the court. Rounded to 2 decimals. |
| `d_time_per_poss` | Float64 | Average seconds per defensive possession (d_mins / d_poss * 60) with the combination on the court. Rounded to 2 decimals. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `n` is not an integer from 1 to 5. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineups import ncaa_mbb_player_combos
duos = ncaa_mbb_player_combos(lineups, n=2, min_mins=5)
print(duos.shape)

# Anchored on one player

trios = ncaa_mbb_player_combos(lineups, n=3, included="KEATON.WAGLER")

# Pipeline next step (one line)

duos.sort("netrtg", descending=True).head()
```

### ncaa_mbb_player_lineups {#ncaa_mbb_player_lineups}

`ncaa_mbb_player_lineups(lineups: 'pl.DataFrame', *, included: 'str | Sequence[str] | None' = None, excluded: 'str | Sequence[str] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Filter a lineups frame by on-court player membership.

Port of bigballR `get_player_lineups` (`all_functions.R:2761-2792`):
keep rows where every `included` player is on the court (in `p1..p5`)
and no `excluded` player is. With both filters empty or `None` the input is
returned unchanged (R's `Included = NA, Excluded = NA` passthrough).
Membership is tested by name against `p1..p5` (R tests the positional
first five columns); row order is preserved.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineups` | `DataFrame` |  | Lineups frame from `ncaa_mbb_lineups` (any frame with `p1..p5` works). |
| `included` | `str \| Sequence[str] \| None` | `None` | Player name(s) that must ALL be on the court. |
| `excluded` | `str \| Sequence[str] \| None` | `None` | Player name(s) that must NONE be on the court. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

Row-subset of `lineups`; schema unchanged.

| col_name | type | description |
|---|---|---|
| `p1` | String | Name of the first of the five players on the court for this lineup, in the play-by-play's uppercase FIRST.LAST form (e.g., "KEATON.WAGLER"); the player filter matches names across all of p1 through p5. |
| `p2` | String | Name of the second of the five players on the court for this lineup, in the play-by-play's uppercase FIRST.LAST form. |
| `p3` | String | Name of the third of the five players on the court for this lineup, in the play-by-play's uppercase FIRST.LAST form. |
| `p4` | String | Name of the fourth of the five players on the court for this lineup, in the play-by-play's uppercase FIRST.LAST form. |
| `p5` | String | Name of the fifth of the five players on the court for this lineup, in the play-by-play's uppercase FIRST.LAST form. |
| `team` | String | Team-side label or team identifier. |
| `mins` | Float64 | Total minutes this five-man lineup was on the court together. |
| `o_mins` | Float64 | Minutes this lineup spent on offense, used with `o_poss` to compute `time_per_poss`. |
| `d_mins` | Float64 | Minutes this lineup spent on defense, used with `d_poss` to compute `d_time_per_poss`. |
| `o_poss` | Float64 | Offensive possessions played by this lineup. |
| `d_poss` | Float64 | Defensive possessions played by this lineup. |
| `ortg` | Float64 | Offensive rating: points scored per 100 offensive possessions with this lineup on the court. |
| `drtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions with this lineup on the court; lower is better. |
| `netrtg` | Float64 | Net rating: `ortg` minus `drtg`, in points per 100 possessions, computed before rounding; higher is better. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points allowed to the opponent while this lineup was on the court. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Opponent field goal attempts while this lineup was on the court. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Opponent field goals made while this lineup was on the court. |
| `tpa` | Float64 | Three-point field goal attempts. |
| `d_tpa` | Float64 | Opponent three-point field goal attempts while this lineup was on the court. |
| `tpm` | Float64 | Three-point field goals made. |
| `d_tpm` | Float64 | Opponent three-point field goals made while this lineup was on the court. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Opponent free throw attempts while this lineup was on the court. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Opponent free throws made while this lineup was on the court. |
| `rima` | Float64 | Field goal attempts at the rim by the lineup's team while the lineup was on the court. |
| `d_rima` | Float64 | Field goal attempts at the rim by the opponent while the lineup was on the court. |
| `rimm` | Float64 | Field goals made at the rim by the lineup's team while the lineup was on the court. |
| `d_rimm` | Float64 | Field goals made at the rim by the opponent while the lineup was on the court. |
| `orb` | Float64 | Offensive rebounds by the lineup's team while the lineup was on the court. |
| `d_orb` | Float64 | Offensive rebounds by the opponent while the lineup was on the court. |
| `drb` | Float64 | Defensive rebounds by the lineup's team while the lineup was on the court. |
| `d_drb` | Float64 | Defensive rebounds by the opponent while the lineup was on the court. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocks by the opponent on the lineup's team's shots while the lineup was on the court. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent while the lineup was on the court. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Assists by the opponent while the lineup was on the court. |
| `e_poss` | Float64 | Estimated possessions per side, averaging the team's and opponent's estimates from field goal attempts, free throw attempts, offensive rebounds and turnovers. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field goal percentage while the lineup was on the court (0-1). |
| `tpp` | Float64 | Three-point field goal percentage of the lineup's team while the lineup was on the court (0-1). |
| `d_tpp` | Float64 | Opponent three-point field goal percentage while the lineup was on the court (0-1). |
| `ftp` | Float64 | Free throw percentage of the lineup's team while the lineup was on the court (0-1). |
| `d_ftp` | Float64 | Opponent free throw percentage while the lineup was on the court (0-1). |
| `efg_pct` | Float64 | Effective field goal percentage of the lineup's team, which gives extra weight to made three-pointers, as a decimal where 0.5 is 50 percent. |
| `d_efg_pct` | Float64 | Opponent effective field goal percentage while the lineup was on the court, which gives extra weight to made three-pointers, as a decimal where 0.5 is 50 percent. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true shooting percentage while the lineup was on the court, combining field goals and free throws, as a decimal where 0.5 is 50 percent. |
| `rim_pct` | Float64 | Field goal percentage on the lineup's shots at the rim. |
| `d_rim_pct` | Float64 | Field goal percentage allowed to opponents on shots at the rim while this lineup was on the court. |
| `mid_pct` | Float64 | Field goal percentage on the lineup's mid-range shots. |
| `d_mid_pct` | Float64 | Field goal percentage allowed to opponents on mid-range shots while this lineup was on the court. |
| `tp_rate` | Float64 | Share of the lineup's field goal attempts that were three-pointers. |
| `d_tp_rate` | Float64 | Share of opponents' field goal attempts that were three-pointers while this lineup was on the court. |
| `rim_rate` | Float64 | Share of the lineup's field goal attempts that were taken at the rim. |
| `d_rim_rate` | Float64 | Share of opponents' field goal attempts that were taken at the rim while this lineup was on the court. |
| `mid_rate` | Float64 | Share of the lineup's field goal attempts that were mid-range shots. |
| `d_mid_rate` | Float64 | Share of opponents' field goal attempts that were mid-range shots while this lineup was on the court. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponents' free throw rate, their free throws relative to field goal attempts, while this lineup was on the court. |
| `ast_rate` | Float64 | Share of made field goals that were assisted (ast / fgm), rounded to 3 decimals; 0 when undefined. |
| `d_ast_rate` | Float64 | Share of opponent made field goals that were assisted (d_ast / d_fgm), rounded to 3 decimals; 0 when undefined. |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per opponent possession while the lineup was on the court. |
| `blk_rate` | Float64 | Blocks by the lineup's team per opponent field goal attempt (blk / d_fga), rounded to 3 decimals; 0 when undefined. |
| `o_blk_rate` | Float64 | Share of the lineup team's field goal attempts that the opponent blocked (d_blk / fga), rounded to 3 decimals; 0 when undefined. |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average length of the lineup's offensive possessions, in seconds. |
| `d_time_per_poss` | Float64 | Average length of opponents' possessions while the lineup was on defense, in seconds. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineups import ncaa_mbb_player_lineups
on = ncaa_mbb_player_lineups(lineups, included="KEATON.WAGLER")
print(on.shape)

# Included + excluded combination

df = ncaa_mbb_player_lineups(lineups, included=["A.PLAYER"], excluded=["B.PLAYER"])

# Pipeline next step (one line)

on.select(pl.col("mins").sum())
```

### ncaa_possession_rate_rows {#ncaa_possession_rate_rows}

`ncaa_possession_rate_rows(possessions: 'pl.DataFrame', schedule: 'pl.DataFrame', *, league: 'str' = 'mens', pbp: 'pl.DataFrame | None' = None) -> 'pl.DataFrame'`

Map `ncaa_{mbb,wbb}_possessions` rows onto the team-season-rates possession frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | `load_ncaa_mbb_possessions` / `load_ncaa_wbb_possessions` rows. |
| `schedule` | `DataFrame` |  | `load_mbb_schedule` / `load_wbb_schedule` rows (`game_id`, `neutral_site`), joined on `espn_game_id`. |
| `league` | `str` | `'mens'` | `"mens"` (two 20-minute halves) or `"womens"` (10-minute quarters from 2016, halves before). |
| `pbp` | `DataFrame \| None` | `None` | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows of the same contests and build. Given, each possession carries its own box (`~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_possessions_canonical`: the offense's field goals, free throws, offensive rebounds and turnovers, the defense's defensive rebounds), as the NBA possessions do, and `ff_poss` is 1. |

**Returns**

One row per possession in `~sportsdataverse._common.team_season_rates.RATE_ROWS_SCHEMA`, with the four-factor counts from `pbp`, null without it.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends. |
| `game_id` | String | The stats.ncaa.org contest id. |
| `period` | Int64 | Period of the possession; overtimes follow the last regulation period. |
| `possession_number` | Int64 | Order of the possession in the game. |
| `late` | Boolean | True in the 2nd half (men; women before 2016), the 4th quarter (women from 2016) or an overtime: the periods the clutch window can fall in. |
| `start_clock` | Float64 | Seconds left in the period when the possession starts: its length plus the lengths of the later possessions in the period. |
| `end_clock` | Float64 | Seconds left in the period when the possession ends. |
| `offense_team_id` | Int64 | ESPN id of the team with the ball; null for a non-D1 team. |
| `defense_team_id` | Int64 | ESPN id of the team on defense; null for a non-D1 team. |
| `offense_is_home` | Boolean | True when the offense is the (nominal) home team; it signs the running score for the clutch margin. |
| `neutral_site` | Boolean | True for an ESPN neutral-site game (False when ESPN does not carry the game); such a game is in neither the home nor the away split. |
| `points` | Int64 | Points the offense scored on the possession. |
| `fga` | Float64 | Always null: the NCAA possessions carry no fga counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fgm` | Float64 | Always null: the NCAA possessions carry no fgm counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fg3m` | Float64 | Always null: the NCAA possessions carry no fg3m counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fta` | Float64 | Always null: the NCAA possessions carry no fta counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `ftm` | Float64 | Always null: the NCAA possessions carry no ftm counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `oreb` | Float64 | Always null: the NCAA possessions carry no oreb counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `dreb` | Float64 | Always null: the NCAA possessions carry no dreb counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `tov` | Float64 | Always null: the NCAA possessions carry no tov counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `ff_poss` | Float64 | Always null: the turnover rate's denominator comes from the team box. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`, `pbp` matches none of the possessions, or it lacks a column `~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_possessions_canonical` reads or its `contest_id` type differs from the possessions'. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule, load_ncaa_mbb_possessions
from sportsdataverse.mbb.mbb_team_season_rates import ncaa_possession_rate_rows
rows = ncaa_possession_rate_rows(load_ncaa_mbb_possessions(2025), load_mbb_schedule(2025))
```

### ncaa_score_rows {#ncaa_score_rows}

`ncaa_score_rows(pbp: 'pl.DataFrame', schedule: 'pl.DataFrame', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Map the stats.ncaa.org play-by-play onto the game-flow score rows.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows, in release (game) order (`contest_id`, `season`, `period`, `game_seconds`, `home_score`, `away_score`, `event_team_espn_team_id`, `home_espn_team_id`, `away_espn_team_id`, `espn_game_id`, `event_type`, `event_result`). |
| `schedule` | `DataFrame` |  | `load_mbb_schedule` / `load_wbb_schedule` rows (`game_id`, `neutral_site`), joined on `espn_game_id`; a contest it lacks is not neutral. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |

**Returns**

Rows in `~sportsdataverse._common.game_flow.SCORE_ROWS_SCHEMA`, without `home_wp`, plus `type_text`, `scoring_play` and `shooting_play`: the event in the ESPN pbp vocabulary the college win-probability model's possession input reads (`~sportsdataverse.mbb.mbb_game_predict.in_game_features`; see `_NCAA_EVENT_TYPES`). `~sportsdataverse._common.game_flow.game_flow` ignores the extra columns.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.ncaa.org contest id. |
| `order` | Int64 | The play's position in its game (the pbp order_index, or the release row order for college). |
| `home_team_id` | Int64 | The home team's id (stats.nba.com, or the ESPN team id for college; null for a non-D1 host). |
| `away_team_id` | Int64 | The away team's id (stats.nba.com, or the ESPN team id for college; null for a non-D1 visitor). |
| `neutral_site` | Boolean | True for a neutral-site game (no home-court prior); always False in the NBA / WNBA stats schedule, which carries no venue. |
| `elapsed` | Float64 | Game-clock seconds run when the play happens, counted from the tip. |
| `sec_left` | Float64 | The win-probability clock: seconds left in regulation, or in the overtime period. |
| `game_seconds` | Float64 | Game length in seconds: regulation plus the overtimes played. |
| `event_team_id` | Int64 | The play's team (the model's ball side); 0 or null for a team-less play. |
| `home_score` | Int64 | Home running score after the play. |
| `away_score` | Int64 | Away running score after the play. |
| `type_text` | String | The stats.ncaa.org event in the ESPN play-by-play vocabulary the college in-game win probability's possession input reads: rebounds, Steal, Turnover, FreeThrow, Dead Ball Rebound, Jumpball, Substitution and the timeouts, or the event type as given. |
| `scoring_play` | Boolean | Whether the play scored (a made field goal or free throw), from the stats.ncaa.org event and result. |
| `shooting_play` | Boolean | Whether the play is a field-goal attempt (jumper, layup, dunk or hook). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule, load_ncaa_mbb_pbp
from sportsdataverse.mbb.mbb_game_flow import ncaa_score_rows
rows = ncaa_score_rows(load_ncaa_mbb_pbp(2026), load_mbb_schedule(2026))
```
