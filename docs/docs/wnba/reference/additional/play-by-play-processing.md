---
title: "WNBA — additional Python functions — Play-by-play processing"
sidebar_label: "Play-by-play processing"
sidebar_position: 9
description: "WNBA — additional Python functions — Play-by-play processing — function reference in sdv-py, the SportsDataverse Python package."
---
# WNBA — additional Python functions — Play-by-play processing

### build_athlete_identity_lookup {#build_athlete_identity_lookup}

`build_athlete_identity_lookup(rosters: 'dict[int | str, dict]') -> 'dict[str, dict[str, Any]]'`

R `build_athlete_identity_lookup`: athlete_id -> identity from team rosters.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `rosters` | `dict[int \| str, dict]` |  | Mapping of team_id -> that team's raw roster payload (`wbb/team_rosters/json/{season}/{team_id}.json`). NOTE: R walks `raw$athletes` directly here (no position-bucket unwrap, unlike the rosters dataset itself). |

**Returns**

athlete_id (str) -> identity fields for `helper_wbb_player_season_stats`.

### place_espn_by_v3 {#place_espn_by_v3}

`place_espn_by_v3(espn_pbp: 'pl.DataFrame', v3_pbp: 'pl.DataFrame | None', crosswalk: 'pl.DataFrame | None', *, games: 'Iterable[int | str] | None' = None) -> 'pl.DataFrame'`

Place ESPN NBA / WNBA play-by-play rows inside each clock tick by the stats.nba.com v3 event order.

Each ESPN game maps to its v3 game through `crosswalk`, and each ESPN row aligns one-to-one to a v3
action of the same event class in the same period, at most 1.5 s apart on the clock, whose
`action_number` is within 3 of the row's `sequence_number` (smallest offset first, then the
earlier ESPN row). A free throw's class carries its n of m (flagrant trips and technicals apart), so free
throw 1 of 2 aligns only to v3's 1 of 2. A second pass then drops the candidates on shots, free throws, rebounds, fouls and
violations whose v3 `person_id` is not the person the row's `athlete_id_1` matched most often in
the first pass (a strict plurality within the game, so an athlete tied between two persons is left
unmapped, and each person mapped to one athlete only: of the athletes whose own best match he is, the one
matched to him most often, and none on a tie), and the
substitution candidates whose v3 `person_id` (the player going out) is not the person the row's
`athlete_id_2` (ESPN's player going out) maps to (each check only when both sides are known: an
unmapped athlete or a null `person_id` keeps the candidate), and aligns again, so two same-class actions a
second apart cannot trade v3 actions, and a run of substitutions the two sides number with a constant
shift cannot trade players. Inside each tick (a run of equal
`(period_number, clock_display_value)` in ESPN's array order) the rows sort by the aligned
action's position in the v3 event order, which is recomputed from `v3_pbp` with the package's rule
(`action_id`, plus the named v3 repairs `sub_before_last_ft`, `putback_reb_before_make`,
`reb_after_its_miss`, `replay_at_typed_position`, `period_row_at_typed_position`,
`ft_in_typed_order`, `ft_in_trip_order` (only where the live ball backs attempt order) and
`own_sub_after_own_events`; `replay_at_typed_position` through `ft_in_trip_order` need `score_home`
and `score_away`, and `reb_after_its_miss` and `own_sub_after_own_events` need `team_id`, the
latter also `player_name`, each read when `v3_pbp` carries it). A coach's challenge request that v3
files after its ruling, or after free throws ESPN lists after it, goes before them when ESPN lists it before
them. An
unaligned row keeps the key of the aligned row before it in the tick, and a tick with no aligned row
gets the named repairs R1 / R2. A game is placed only when at
least 95% of its rows align in the first pass (so the second pass changes the order inside a placed
game, never which games are placed) and its season is 2013 or later: the frame's `season`, else the
season its v3 game id encodes. Every other game gets the named repairs R1 / R2 of
`~sportsdataverse.basketball.espn_order_repairs.repair_espn_pbp_order` instead.

Rows are never added or dropped, `game_play_number` keeps the ESPN array position, no row leaves
its tick, and every operation is grouped by `game_id`. Each game is first put back in array order
(`game_play_number`), so a second call returns the same frame. A placed or repaired game whose
`score_source` is `"rebuilt"`, or one whose rows come back in another order than the frame's (a
placed frame returned to array order), gets its `home_score` / `away_score` summed again inside
each tick from the score entering it (the tick's lowest score before a row's points, whatever order the
rows came in); `end_*_seconds_remaining` and the `lag_` / `lead_` period
columns keep their array-order sequence by position inside the tick. A game whose
ESPN scores are kept or patched keeps its score columns (they can dip where a basket moves): the builders
(`helper_<lg>_play_by_play(..., v3_placement=True)`) leave such a game in array order.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `espn_pbp` | `DataFrame` |  | ESPN NBA or WNBA play-by-play for one or more games (`helper_<lg>_play_by_play` or `load_<lg>_pbp` output). Reads `game_id`, `game_play_number` (else the rows are taken as array order), `period_number`, `clock_display_value`, `sequence_number`, `type_text`, `scoring_play`, `shooting_play`, `athlete_id_1`, `athlete_id_2` and `season` (all three optional), the columns the R1 / R2 fallback reads, and for the re-score `score_source`, `team_id`, `home_team_id` and `away_team_id`. |
| `v3_pbp` | `DataFrame \| None` |  | The games' v3 play-by-play (`load_nba_stats_pbp` / `load_wnba_stats_pbp` rows): `game_id`, `action_number`, `action_id`, `period`, `clock`, `seconds_remaining`, `action_type`, `event_type`, `sub_type`, `person_id` and `description`, plus `score_home` / `score_away` and `team_id` when present (the score-confirmed v3 repairs read the scores, `reb_after_its_miss` the team). None places nothing. |
| `crosswalk` | `DataFrame \| None` |  | Schedule crosswalk rows (`load_nba_schedule_crosswalk` / `load_wnba_schedule_crosswalk`) with `espn_game_id` and `nba_game_id` or `wnba_game_id`. An ESPN game with no row, or with rows naming two v3 games, is not placed. Two ESPN games naming one v3 game each align to it on their own. None places nothing. |
| `games` | `Iterable[int \| str] \| None` | `None` | Only place or repair these `game_id` values; the other games keep the array order (`order_source` `"espn_array"`). None (default) takes every game. |

**Returns**

The same rows in the new order (games in first-appearance order), `game_play_number` and every other input column with its input dtype (the returns table lists the dtypes of `helper_<lg>_play_by_play` output; this function casts none of them), and five columns appended: `order_index` (Int64, 0-based position in the new order within the game), `order_repair` (String: the R1 / R2 repair that moved the row in a game that fell back, or in a placed game's tick with no aligned row, else null), `order_source` (String, per game: `"v3_placement"` for a placed game, else `"espn_array+R1/R2"` where a repair moved a row, else `"espn_array"`), `v3_game_id` (String, the zero-padded v3 game id of a placed game, else null) and `v3_action_number` (Int64, the aligned v3 `actionNumber` of a row in a placed game, else null). Existing columns of those names are replaced in place when the frame has all five; a frame with the three order columns (`order_repairs=True` output) keeps them where they sit and gets the two v3 columns right after `order_source`. A zero-row `espn_pbp` comes back with the five columns added.

| col_name | type | description |
|---|---|---|
| `game_play_number` | Int32 | ESPN's array position of the play within its game (1-based). place_espn_by_v3 never renumbers or casts it, so it keeps the input's dtype (Int32 from helper_<lg>_play_by_play and load_<lg>_pbp). |
| `id` | Int64 | Unique play identification number |
| `sequence_number` | Int32 | Sequence number representing a shot-possession (V3 PBP). |
| `type_id` | Int32 | Type identifier (numeric). |
| `type_text` | String | Display text for the type field. |
| `text` | String | Text description of the play / record. |
| `away_score` | Int32 | Away team score at the time of the play. |
| `home_score` | Int32 | Home team score at the time of the play. |
| `period_number` | Int32 | Numeric period (1-4 for quarters; 5+ for OT). |
| `period_display_value` | String | Period display label (e.g. '1st Quarter', 'OT'). |
| `clock_display_value` | String | Game clock display string (e.g. '8:32'). |
| `scoring_play` | Boolean | TRUE if the play resulted in points scored. |
| `score_value` | Int32 | Point value of the play (2 / 3 / 1). |
| `team_id` | Int32 | Unique team identifier. |
| `athlete_id_1` | Int32 | Primary athlete identifier (e.g. shooter). |
| `athlete_id_2` | Int32 | Secondary athlete identifier (e.g. assister / fouler). |
| `athlete_id_3` | Int32 | Athlete id 3. |
| `wallclock` | String | Wallclock. |
| `shooting_play` | Boolean | TRUE if the play was a shooting attempt. |
| `coordinate_x_raw` | Float64 | X coordinate as returned by the API before any adjustment. |
| `coordinate_y_raw` | Float64 | Y coordinate as returned by the API before any adjustment. |
| `points_attempted` | Int32 | Point value at stake on the shot attempt (3 for threes, 2 for other field goals, 1 for free throws), from the ESPN play type. |
| `short_description` | String | Shortened version of ESPN's play description text, without score context. |
| `game_id` | Int32 | Unique game identifier. |
| `season` | Int32 | Season, the calendar year it is played in. |
| `season_type` | Int32 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `home_team_id` | Int32 | Unique identifier for the home team. |
| `home_team_name` | String | Home team name. |
| `home_team_mascot` | String | Home team mascot. |
| `home_team_abbrev` | String | Home team three-letter abbreviation. |
| `home_team_name_alt` | String | Alternate versions of the home team abbreviation |
| `away_team_id` | Int32 | Unique identifier for the away team. |
| `away_team_name` | String | Away team name. |
| `away_team_mascot` | String | Away team mascot. |
| `away_team_abbrev` | String | Away team three-letter abbreviation. |
| `away_team_name_alt` | String | Alternate versions of the away team abbreviation |
| `game_spread` | Float64 | Game spread in (-X Team) format. There are almost none, I would recommend not trusting any of these three columns |
| `home_favorite` | Boolean | Logical (TRUE/FALSE) indicating whether the home team is favored |
| `game_spread_available` | Boolean | Logical (TRUE/FALSE) indicating whether the spread was available from ESPN. Basically, I would just not recommend using any of the spread information, I think I defaulted a lot of them to -2.5 for the home team. Most games probably do not have spread information. This column should really be listed first |
| `home_team_spread` | Float64 | The game spread with respect to the home team |
| `qtr` | Int32 | Quarter of the game |
| `time` | String | Time left within the period |
| `clock_minutes` | Int32 | Clock minutes split from seconds for developer convenience |
| `clock_seconds` | Float64 | Clock seconds split from minutes for developer convenience |
| `home_timeout_called` | Boolean | True when the home team called a timeout on the play. |
| `away_timeout_called` | Boolean | True when the away team called a timeout on the play. |
| `half` | Int32 | Half of the game |
| `game_half` | Int32 | Half of the game |
| `lag_qtr` | Int32 | A lag column on the quarter |
| `lead_qtr` | Int32 | A lead column on the quarter |
| `lag_half` | Int32 | A lag column on the half |
| `lead_half` | Int32 | A lead column on the half |
| `start_quarter_seconds_remaining` | Float64 | Quarter seconds remaining at the start of the play (these are more or less code artifacts from other sports, but may eventually be used more seriously) |
| `start_half_seconds_remaining` | Float64 | Game half seconds remaining at the start of the play (these are more or less code artifacts from other sports, but may eventually be used more seriously) |
| `start_game_seconds_remaining` | Float64 | Game seconds remaining at the start of the play (''') |
| `end_quarter_seconds_remaining` | Float64 | Quarter seconds remaining at the end of the play (''') |
| `end_half_seconds_remaining` | Float64 | Game half seconds remaining at the end of the play (''') |
| `end_game_seconds_remaining` | Float64 | Game seconds remaining at the end of the play (''') |
| `period` | Int32 | Period of the game (1-4 quarters; 5+ for OT). |
| `coordinate_x` | Float64 | X coordinate on the court (half-court layout). |
| `coordinate_y` | Float64 | Y coordinate on the court (half-court layout). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `game_date_time` | Datetime(time_unit='us', time_zone='America/New_York') | Game start date/time (ISO 8601). |
| `score_source` | String | Where this game's home_score/away_score come from: 'rebuilt' (summed from the scoring plays in the order given and equal to the official final on the last play), 'patched' (the feed is missing scoring plays and ESPN's scores fall somewhere: the same sum plus the missing points, placed where ESPN's scores show them, so it never falls) or 'espn' (ESPN's per-play values, kept for every other game). The play-by-play builders place or repair only a 'rebuilt' game. |
| `order_index` | Int64 | 0-based position of the play in the placed order within its game (Int64); game_play_number keeps ESPN's array position. |
| `order_repair` | String | The R1 / R2 repair that moved this row, in a game left to R1 / R2 or in a tick of a v3-placed game where no row aligned to v3: "andone_ft_after_basket" (R1, a made basket moved ahead of the foul and free throw of its own trip) or "putback_rebound_before_basket" (R2, a rebound moved ahead of its putback); null for a row no named repair moved, including every row v3 placement ordered. |
| `order_source` | String | Per game: "v3_placement" when its rows were ordered inside each ESPN clock tick by the aligned stats.nba.com / stats.wnba.com v3 actions; otherwise the R1 / R2 result, "espn_array+R1/R2" when a repair moved any row, else "espn_array". The helper_<lg>_play_by_play builders give "espn_array+scores_kept" to a game they leave in array order because it keeps ESPN's posted scores although a move applies. |
| `v3_game_id` | String | The zero-padded stats.nba.com / stats.wnba.com game id (String, e.g. "0021400168") the game was aligned to, from the schedule crosswalk; null unless order_source is "v3_placement". |
| `v3_action_number` | Int64 | The v3 actionNumber of the action this row aligned to (same event class and period, at most 1.5 s of game clock and 3 numbers apart); null for an unaligned row and in a game that was not v3-placed. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When a non-empty `espn_pbp` lacks `game_id`, `period_number` or `clock_display_value`; when `v3_pbp` lacks a column it reads; when `crosswalk` lacks `espn_game_id` or a v3 game id column; when an ESPN id column holds floats, or strings that are not integers; when a v3 game id column is not String or holds an id that is not ten characters; or when `games` holds an id `game_id` cannot take. |

**Example**

```python
from sportsdataverse.basketball.espn_v3_placement import place_espn_by_v3
from sportsdataverse.nba import load_nba_pbp, load_nba_schedule_crosswalk, load_nba_stats_pbp
pbp = load_nba_pbp(seasons=[2015])
placed = place_espn_by_v3(pbp, load_nba_stats_pbp(2014), load_nba_schedule_crosswalk(2015))
print(placed["order_source"].value_counts())

# WNBA (the WNBA loaders; a WNBA season's v3 release has the same year, an NBA one the start year)

from sportsdataverse.wnba import load_wnba_pbp, load_wnba_schedule_crosswalk, load_wnba_stats_pbp
wpbp = load_wnba_pbp(seasons=[2025])
wplaced = place_espn_by_v3(wpbp, load_wnba_stats_pbp(2025), load_wnba_schedule_crosswalk(2025))

# Place only the games whose running score is rebuilt (the builders' choice)

import polars as pl
rebuilt = pbp.filter(pl.col("score_source") == "rebuilt")["game_id"].unique()
placed = place_espn_by_v3(pbp, load_nba_stats_pbp(2014), load_nba_schedule_crosswalk(2015), games=rebuilt)

# Pipeline next step (the rows placement moved)

placed.filter(pl.col("order_index") + 1 != pl.col("game_play_number"))
```

### repair_espn_pbp_order {#repair_espn_pbp_order}

`repair_espn_pbp_order(pbp: 'pl.DataFrame', *, games: 'Iterable[int | str] | None' = None) -> 'pl.DataFrame'`

Apply the named in-tick order repairs R1 and R2 to ESPN basketball play-by-play.

ESPN's `plays` array is clock-ordered, but inside one clock tick it follows ESPN's typing order. Two
named repairs of the basketball pbp event-order policy fix the impossible placements that order
produces. Each acts inside one tick (a run of equal `(period_number, clock_display_value)` in array
order) and moves one row:

* R1 `andone_ft_after_basket`: the shooter's lone non-technical free throw at a tick comes before that
  shooter's made field goal at the same tick, with no rebound of any kind between (team rebounds
  included; a turnover does not stop it), and the free throw does not already follow that shooter's
  made field goal at the tick. The field goal moves to just before the earliest foul or free throw of
  that trip (the rows after the tick's previous shot, rebound or turnover).
* R2 `putback_rebound_before_basket`: a player rebound whose nearest earlier shot is the same player's
  made field goal at the same tick (ESPN types some "Defensive Rebound"). The rebound moves to just
  before that field goal, wherever R1 put it.

Detection follows the event-order audit's checks C3 (`andone_ft_first`) and C4a (`putback_after`).
Each game is first put back in ESPN's array order (`game_play_number`, when the frame has it), so a
second call returns the same rows and the same provenance. Rows are never added or dropped,
`game_play_number` keeps the array position, no row leaves its tick, and every operation is grouped
by `game_id`. A game whose `score_source` is `"rebuilt"` and whose rows moved (a repair moved one,
or the frame came in another order than the array order) gets its `home_score` / `away_score` summed
again inside each tick in the repaired order (the builders' rule, crediting `home_team_id` /
`away_team_id`), from the score entering the tick: the tick's lowest score less that row's points, so
the result does not depend on the order the rows came in, and the rebuilt score never dips. A game
whose ESPN scores are kept or patched (`score_source` `"espn"` or `"patched"`, or no
`score_source`) keeps its score columns: a moved basket carries the score of the row it was posted
on, after its free throw, and the score dips. The `helper_<lg>_play_by_play(...,
order_repairs=True)` builders repair only rebuilt games; pass `games=` to do the same.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | ESPN basketball play-by-play for one or more games (`helper_<lg>_play_by_play` or `load_<lg>_pbp` output). Reads `game_id` (a frame without it is one game), `game_play_number` (else the rows are taken as array order), `period_number`, `clock_display_value`, `type_text`, `athlete_id_1`, `scoring_play`, `shooting_play`, `score_value` and `points_attempted` (a missing one of the last six reads as null), and for the re-score `score_source`, `team_id`, `home_team_id` and `away_team_id`. |
| `games` | `Iterable[int \| str] \| None` | `None` | Only repair these `game_id` values; the other games keep the array order (`order_source` `"espn_array"`). None (default) repairs every game. |

**Returns**

The same rows in the repaired order (games in first-appearance order) with three columns appended: `order_index` (Int64, 0-based position in the repaired order within the game), `order_repair` (String: `"andone_ft_after_basket"` or `"putback_rebound_before_basket"` on a moved row, else null) and `order_source` (String, per game: `"espn_array+R1/R2"` where a repair moved a row, else `"espn_array"`). Existing columns of those names are replaced in place (a frame that already has all three keeps their positions). Inside a moved tick, `end_*_seconds_remaining` and the `lag_` / `lead_` period columns keep their array-order sequence by position. A zero-row `pbp` comes back with the three columns added.

| col_name | type | description |
|---|---|---|
| `game_play_number` | Int64 | Game play number |
| `id` | Int64 | Unique play identification number |
| `sequence_number` | Int64 | Sequence number representing a shot-possession (V3 PBP). |
| `type_id` | Int64 | Type identifier (numeric). |
| `type_text` | String | Display text for the type field. |
| `text` | String | Text description of the play / record. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `period_number` | Int64 | Numeric period (1-4 for quarters; 5+ for OT). |
| `period_display_value` | String | Period display label (e.g. '1st Quarter', 'OT'). |
| `clock_display_value` | String | Game clock display string (e.g. '8:32'). |
| `scoring_play` | Boolean | TRUE if the play resulted in points scored. |
| `score_value` | Int64 | Point value of the play (2 / 3 / 1). |
| `team_id` | Int64 | Unique team identifier. |
| `athlete_id_1` | Int64 | Primary athlete identifier (e.g. shooter). |
| `athlete_id_2` | Int64 | Secondary athlete identifier (e.g. assister / fouler). |
| `athlete_id_3` | Int64 | Athlete id 3. |
| `wallclock` | String | Wallclock. |
| `shooting_play` | Boolean | TRUE if the play was a shooting attempt. |
| `coordinate_x_raw` | Float64 | X coordinate as returned by the API before any adjustment. |
| `coordinate_y_raw` | Float64 | Y coordinate as returned by the API before any adjustment. |
| `points_attempted` | Int64 | Point value at stake on the shot attempt (3 for threes, 2 for other field goals, 1 for free throws), from the ESPN play type. |
| `short_description` | String | Shortened version of ESPN's play description text, without score context. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season, the calendar year it is played in. |
| `season_type` | Int64 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `home_team_id` | Int64 | Unique identifier for the home team. |
| `home_team_name` | String | Home team name. |
| `home_team_mascot` | String | Home team mascot. |
| `home_team_abbrev` | String | Home team three-letter abbreviation. |
| `home_team_name_alt` | String | Alternate versions of the home team abbreviation |
| `away_team_id` | Int64 | Unique identifier for the away team. |
| `away_team_name` | String | Away team name. |
| `away_team_mascot` | String | Away team mascot. |
| `away_team_abbrev` | String | Away team three-letter abbreviation. |
| `away_team_name_alt` | String | Alternate versions of the away team abbreviation |
| `game_spread` | Float64 | Game spread in (-X Team) format. There are almost none, I would recommend not trusting any of these three columns |
| `home_favorite` | Boolean | Logical (TRUE/FALSE) indicating whether the home team is favored |
| `game_spread_available` | Boolean | Logical (TRUE/FALSE) indicating whether the spread was available from ESPN. Basically, I would just not recommend using any of the spread information, I think I defaulted a lot of them to -2.5 for the home team. Most games probably do not have spread information. This column should really be listed first |
| `home_team_spread` | Float64 | The game spread with respect to the home team |
| `qtr` | Int64 | Quarter of the game |
| `time` | String | Time left within the period |
| `clock_minutes` | Int64 | Clock minutes split from seconds for developer convenience |
| `clock_seconds` | Float64 | Clock seconds split from minutes for developer convenience |
| `home_timeout_called` | Boolean | True when the home team called a timeout on the play. |
| `away_timeout_called` | Boolean | True when the away team called a timeout on the play. |
| `half` | Int64 | Half of the game |
| `game_half` | Int64 | Half of the game |
| `lag_qtr` | Int64 | A lag column on the quarter |
| `lead_qtr` | Int64 | A lead column on the quarter |
| `lag_half` | Int64 | A lag column on the half |
| `lead_half` | Int64 | A lead column on the half |
| `start_quarter_seconds_remaining` | Float64 | Quarter seconds remaining at the start of the play (these are more or less code artifacts from other sports, but may eventually be used more seriously) |
| `start_half_seconds_remaining` | Float64 | Game half seconds remaining at the start of the play (these are more or less code artifacts from other sports, but may eventually be used more seriously) |
| `start_game_seconds_remaining` | Float64 | Game seconds remaining at the start of the play (''') |
| `end_quarter_seconds_remaining` | Float64 | Quarter seconds remaining at the end of the play (''') |
| `end_half_seconds_remaining` | Float64 | Game half seconds remaining at the end of the play (''') |
| `end_game_seconds_remaining` | Float64 | Game seconds remaining at the end of the play (''') |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `coordinate_x` | Float64 | X coordinate on the court (half-court layout). |
| `coordinate_y` | Float64 | Y coordinate on the court (half-court layout). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `game_date_time` | Datetime | Game start date/time (ISO 8601). |
| `score_source` | String | Where this game's home_score/away_score come from: 'rebuilt' (summed from the scoring plays in the order given and equal to the official final on the last play), 'patched' (the feed is missing scoring plays and ESPN's scores fall somewhere: the same sum plus the missing points, placed where ESPN's scores show them, so it never falls) or 'espn' (ESPN's per-play values, kept for every other game). The play-by-play builders repair only a 'rebuilt' game. |
| `order_index` | Int64 | 0-based position of the play in the repaired order within its game (Int64); game_play_number keeps ESPN's array position. |
| `order_repair` | String | The repair that moved this row: "andone_ft_after_basket" (R1, a made basket moved ahead of the foul and free throw of its own trip) or "putback_rebound_before_basket" (R2, a rebound moved ahead of its putback); null for a row that did not move. |
| `order_source` | String | Per game: "espn_array+R1/R2" when the repairs moved any row, else "espn_array" (ESPN's array order kept). The helper_<lg>_play_by_play builders give "espn_array+scores_kept" to a game they leave in array order because it keeps ESPN's posted scores although a repair applies. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When a non-empty `pbp` lacks `period_number` or `clock_display_value`, or `games` is given and `pbp` (empty or not) has no `game_id` or holds an id `game_id` cannot take. |

**Example**

```python
from sportsdataverse.basketball.espn_order_repairs import repair_espn_pbp_order
from sportsdataverse.nba import load_nba_pbp
pbp = load_nba_pbp(seasons=[2015])
fixed = repair_espn_pbp_order(pbp)
print(fixed["order_repair"].value_counts())

# Repair only the games whose running score is rebuilt (the builders' choice)

import polars as pl
rebuilt = pbp.filter(pl.col("score_source") == "rebuilt")["game_id"].unique()
fixed = repair_espn_pbp_order(pbp, games=rebuilt)

# Pipeline next step (the rows a repair moved)

fixed.filter(pl.col("order_repair").is_not_null()).select("game_id", "game_play_number", "order_index")
```

### wnba_enhanced_pbp {#wnba_enhanced_pbp}

`wnba_enhanced_pbp(game_id: 'str', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Return a normalized enhanced play-by-play frame for a WNBA game.

Fetches the raw `playbyplayv3` payload from `stats.wnba.com` via
`~sportsdataverse.wnba.wnba_stats.wnba_stats_playbyplayv3` then
delegates all transformation to the league-agnostic
`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`
core with `league_id="10"`.  Never raises on malformed or empty
payloads — returns a zero-row frame instead.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `str` |  | WNBA game identifier string (e.g. `"1022400001"`). |
| `return_as_pandas` | `bool` | `False` | If `True`, convert the result to a `pandas.DataFrame` before returning. |

**Returns**

Polars (or pandas) DataFrame with schema `sportsdataverse.nba.nba_enhanced_pbp.ENHANCED_PBP_SCHEMA`. Key columns include `game_id` (Utf8), `action_number` (Int64), `period` (Int64), `seconds_remaining` (Float64), `team_id` (Int64), `person_id` (Int64), `is_substitution` (Boolean), and one Boolean flag per event type.

No returns table is published for this function: no capture: it reads stats.wnba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Example**

```python
from sportsdataverse.wnba.wnba_engine import wnba_enhanced_pbp
df = wnba_enhanced_pbp("1022400001")
print(df.shape)

# Pandas output

df_pd = wnba_enhanced_pbp("1022400001", return_as_pandas=True)
print(type(df_pd))

# Filter substitution events

subs = df.filter(df["is_substitution"] == True)  # noqa: E712
print(subs.select(["period", "seconds_remaining", "person_id"]))
```

### wnba_on_court {#wnba_on_court}

`wnba_on_court(game_id: 'str', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Return the rotation-keyed on-court player frame for a WNBA game.

Makes three network calls (play-by-play v3, game rotation,
box-score traditional v3), infers on-court rosters from the rotation
stints via
`~sportsdataverse.nba.nba_lineups.players_on_court_from_rotation`
(or, when the rotation is missing or malformed, from the play-by-play
substitutions via `~sportsdataverse.nba.nba_lineups.players_on_court_from_pbp`),
and returns one row per PBP action with ten Int64 player-ID columns
(`home_player_1..5` / `away_player_1..5`).  All transformation is
performed by the shared `nba/` core with `league_id="10"` forwarded
to the rotation endpoint.  Never raises on malformed payloads.

When `SDV_PY_WNBA_RAW_JSON_DIR` names a raw store that holds the game's
period-start box scores (`boxscoretraditionalv3_period`, 2006 on), the
play-by-play fallback starts each period with the five players they list
instead of inferring them.  They are never requested from the site.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `str` |  | WNBA game identifier string (e.g. `"1022400001"`). |
| `return_as_pandas` | `bool` | `False` | If `True`, convert the result to a `pandas.DataFrame` before returning. |

**Returns**

Polars (or pandas) DataFrame with one row per PBP action and columns `home_player_1` … `home_player_5`, `away_player_1` … `away_player_5` (all Int64), plus the `game_id` / `order_index` row key (`action_number` repeats on paired events).

No returns table is published for this function: no capture: it reads stats.wnba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Example**

```python
from sportsdataverse.wnba.wnba_engine import wnba_on_court
oc = wnba_on_court("1022400001")
print(oc.select(["action_number", "home_player_1"]).head())

# Pandas output

oc_pd = wnba_on_court("1022400001", return_as_pandas=True)
print(type(oc_pd))

# Join on enhanced PBP

from sportsdataverse.wnba.wnba_engine import wnba_enhanced_pbp
enh = wnba_enhanced_pbp("1022400001")
# a finished game: order_index is each fetch's own row order, so both calls must see the same feed
joined = enh.join(oc, on=["game_id", "order_index"], how="left")  # action_number repeats on paired events
```

### wnba_pbp_disk {#wnba_pbp_disk}

`wnba_pbp_disk(game_id: 'int | str', path_to_json: 'str | os.PathLike[str]') -> 'dict[str, _Any]'`

Read a saved ESPN WNBA play-by-play payload from disk.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | The ESPN game id; the file read is `{game_id}.json`. |
| `path_to_json` | `str \| PathLike[str]` |  | The directory holding the saved payloads. |

**Returns**

The payload exactly as saved (the raw ESPN summary JSON), ready for `helper_wnba_pbp`.

**Raises**

| Exception | Description |
|---|---|
| `FileNotFoundError` | There is no `{game_id}.json` in `path_to_json`. |
| `ValueError` | The file is invalid JSON or its root is not an object. |

### wnba_play_context {#wnba_play_context}

`wnba_play_context(game_id: 'str', *, transition_seconds: 'float' = 6.0, transition_variant: 'str' = 'hoop_math', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Return a WNBA game's possessions with the full CTG play-context surface.

WNBA sibling of
`~sportsdataverse.nba.nba_play_context.nba_play_context` — the
Cleaning the Glass recreation (possession start-type taxonomy + the
halfcourt / transition / putback contexts + CTG's garbage-time and heave
filters). One network call (`playbyplayv3` on `stats.wnba.com`); every
transformation is done by the league-agnostic
`~sportsdataverse.nba.nba_play_context.add_play_context` core, so
there is **no WNBA-specific classification logic** to drift.

Two caveats worth stating plainly:

* **CTG is NBA-only.** There is no published WNBA play-context table to
  calibrate against, so `transition_seconds` inherits the NBA's fitted
  6.0 s default. The WNBA fixtures land inside the NBA's transition-frequency
  gate at that value (`tests/wnba/test_wnba_play_context_shim.py`), which
  is a sanity check on the shared engine — not evidence that 6.0 s is the
  *right* WNBA cutoff. Re-fit it if a WNBA oracle ever appears.
* Shot-zone boundaries are league-agnostic (feet from the rim), and the
  corner-three test uses the same legacy coordinates, which the WNBA feed
  also ships.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `str` |  | WNBA game identifier (e.g. `"1022400001"`). |
| `transition_seconds` | `float` | `6.0` | Transition initial-play cutoff, in seconds. |
| `transition_variant` | `str` | `'hoop_math'` | See `~sportsdataverse.nba.nba_play_context.add_transition`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

The possession frame (`POSSESSIONS_SCHEMA`) plus `~sportsdataverse.nba.nba_play_context.PLAY_CONTEXT_POSSESSIONS_SCHEMA`. Empty or malformed payloads return a zero-row frame — never raises on payload content.

No returns table is published for this function: no capture: it reads stats.wnba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When *transition_variant* is not one of `~sportsdataverse.nba.nba_play_context_constants.TRANSITION_VARIANTS` (propagated from `~sportsdataverse.nba.nba_play_context.add_transition`). |

**Example**

```python
from sportsdataverse.wnba.wnba_engine import wnba_play_context
poss = wnba_play_context("1022400001")
print(poss["possession_start_type_ctg"].value_counts())

# Transition rate (CTG's default filtered view)

import polars as pl
clean = poss.filter(
    (pl.col("is_garbage_time_ctg") == False)  # noqa: E712
    & (pl.col("is_heave_possession") == False)  # noqa: E712
)
print(clean["is_transition_ctg"].mean())
```

### wnba_possessions {#wnba_possessions}

`wnba_possessions(game_id: 'str', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Return the possession-level lineup stint matrix for a WNBA game.

Builds possessions from the enhanced PBP via
`~sportsdataverse.nba.nba_possessions.build_possessions`, resolves
on-court rosters via
`~sportsdataverse.nba.nba_lineups.players_on_court_from_rotation`
(play-by-play substitutions when the rotation is missing or malformed,
with the period starts of `wnba_on_court`),
then attaches the 5v5 lineups via
`~sportsdataverse.nba.nba_possessions.attach_possession_lineups`.
All transformation is performed by the shared `nba/` cores — no WNBA-
specific logic.  Never raises on malformed payloads.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `str` |  | WNBA game identifier string (e.g. `"1022400001"`). |
| `return_as_pandas` | `bool` | `False` | If `True`, convert the result to a `pandas.DataFrame` before returning. |

**Returns**

Polars (or pandas) DataFrame with schema combining `POSSESSIONS_SCHEMA` and ten lineup columns: `off_player_1` … `off_player_5`, `def_player_1` … `def_player_5` (all Int64). One row per possession. Empty or malformed inputs return a zero-row frame.

No returns table is published for this function: no capture: it reads stats.wnba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Example**

```python
from sportsdataverse.wnba.wnba_engine import wnba_possessions
poss = wnba_possessions("1022400001")
print(poss.shape)

# Pandas output

poss_pd = wnba_possessions("1022400001", return_as_pandas=True)
print(type(poss_pd))

# Total points check

total = int(poss["points"].sum())
print(f"Total points scored: {total}")
```

### wnba_rapm_from_games {#wnba_rapm_from_games}

`wnba_rapm_from_games(game_ids: 'Sequence[str]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Compute per-player RAPM estimates over a sequence of WNBA games.

Iterates *game_ids*, builds the possession-level stint matrix for each
via `wnba_possessions`, concatenates the results, and fits a
ridge-regression RAPM model via
`~sportsdataverse.nba.nba_rapm.nba_rapm`.  Games whose possession
frame is empty (e.g. a malformed payload) are silently skipped.  Returns
a zero-row frame when no valid possessions are found.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_ids` | `Sequence[str]` |  | Sequence of WNBA game identifier strings. |
| `return_as_pandas` | `bool` | `False` | If `True`, convert the result to a `pandas.DataFrame` before returning. |

**Returns**

Polars (or pandas) DataFrame with one row per player and columns `player_id` (Int64), `o_rapm` (Float64), `d_rapm` (Float64), `rapm` (Float64), `off_poss` (Int64), `def_poss` (Int64).

No returns table is published for this function: no capture: it reads stats.wnba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Example**

```python
from sportsdataverse.wnba.wnba_engine import wnba_rapm_from_games
rapm = wnba_rapm_from_games(["1022400001", "1022400003"])
print(rapm.sort("rapm", descending=True).head())

# Pandas output

rapm_pd = wnba_rapm_from_games(["1022400001"], return_as_pandas=True)
print(type(rapm_pd))

# Multi-season aggregation

import polars as pl
game_ids = pl.read_parquet("wnba_schedule.parquet")["game_id"].to_list()
rapm = wnba_rapm_from_games(game_ids)
print(rapm.sort("rapm", descending=True).head(10))
```
