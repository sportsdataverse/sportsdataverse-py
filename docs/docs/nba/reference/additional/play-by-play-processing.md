---
title: "NBA — additional Python functions — Play-by-play processing"
sidebar_label: "Play-by-play processing"
sidebar_position: 13
description: "NBA — additional Python functions — Play-by-play processing — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Play-by-play processing

### build_athlete_identity_lookup {#build_athlete_identity_lookup}

`build_athlete_identity_lookup(rosters: 'dict[int | str, dict]') -> 'dict[str, dict[str, Any]]'`

R `build_athlete_identity_lookup`: athlete_id -> identity from team rosters.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `rosters` | `dict[int \| str, dict]` |  | Mapping of team_id -> that team's raw roster payload (`wbb/team_rosters/json/{season}/{team_id}.json`). NOTE: R walks `raw$athletes` directly here (no position-bucket unwrap, unlike the rosters dataset itself). |

**Returns**

athlete_id (str) -> identity fields for `helper_wbb_player_season_stats`.

### build_nba_player_identity_lookup {#build_nba_player_identity_lookup}

`build_nba_player_identity_lookup(player_box: 'pl.DataFrame') -> 'dict[str, dict[str, Any]]'`

R `build_identity_lookup(season)`: athlete_id -> identity from the

season's already-compiled `player_box` -- the authoritative "who played
in season Y" source (ESPN's team-roster endpoint is current-only and
cannot answer that for historical seasons).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_box` | `DataFrame` |  | The season's compiled player_box frame (e.g. `nba/player_box/parquet/player_box_{season}.parquet`, or whatever the season builder just wrote for this pass). Must carry `athlete_id`; other identity columns are best-effort. |

**Returns**

athlete_id (str) -> identity fields for `helper_nba_player_season_stats`. When an athlete appears in multiple rows (multiple games), the row of the LATEST `game_date` wins (frame order breaks ties and decides when there is no `game_date`) -- R's `!duplicated(athlete_id, fromLast = TRUE)`, which keeps an athlete's most recent team within the season. The published player_box is written newest game first, so frame order alone kept a traded athlete's FIRST team.

### nba_pbp_disk {#nba_pbp_disk}

`nba_pbp_disk(game_id: 'int | str', path_to_json: 'str | os.PathLike[str]') -> 'dict[str, _Any]'`

Load a previously cached ESPN NBA summary JSON for a game from disk.

Reads `{path_to_json}/{game_id}.json`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | ESPN game / event identifier. |
| `path_to_json` | `str` |  | Directory containing the cached JSON file. |

**Returns**

Parsed JSON contents.

**Example**

```python
from sportsdataverse.nba import nba_pbp_disk
pbp = nba_pbp_disk(game_id=401585183, path_to_json="./cache")
print(list(pbp.keys()))
```

### nba_v3_to_v2_pbp {#nba_v3_to_v2_pbp}

`nba_v3_to_v2_pbp(pbp_v3: 'dict', box_v3: 'dict', *, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Convert a v3 `playbyplayv3` payload into the full v2-schema pbp frame.

Ports hoopR's `.v3_to_v2_format()` (`R/nba_stats_pbp.R` lines
210-810) to polars: the v3 feed (`stats.nba.com` `playbyplayv3`) is
reshaped into the older v2 schema that the committed hoopR-nba-stats-data
dataset carries and that `pbpstats`' `stats_nba` provider consumes.
This is a pure, network-free function -- both payloads must already be
fetched (e.g. via `nba_stats_playbyplayv3` / `nba_stats_boxscoretraditionalv3`).

Pipeline:

1. Build the per-`person_id` roster from `box_v3`
   (`_build_roster`) and recover `player2_id`/`player3_id`
   (assist/block/steal/sub-in/jump) from `pbp_v3` (
   `_extract_secondary_players`).
2. Drop the standalone block/steal rows consolidated into their parent
   Missed Shot / Turnover (`_is_dropped_block_steal`) -- the only
   row-count change versus the raw v3 action list.
3. Derive `event_type`/`event_action_type` from the module's lookup
   tables, split `description` by `location` into home/visitor/
   neutral, forward-fill the running score, and enrich `player2`/
   `player3` from the roster **by id** (see `_secondary_fields`
   for the deliberate divergence from hoopR's name-based re-resolution).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp_v3` | `dict` |  | Raw `playbyplayv3` dict (`nba_stats_playbyplayv3` / `wnba_stats_playbyplayv3` payload shape); actions live at `pbp_v3["game"]["actions"]`. |
| `box_v3` | `dict` |  | Raw `boxscoretraditionalv3` dict, passed through to `_build_roster`. |
| `return_as_pandas` | `bool` | `False` | If `True`, return a `pandas.DataFrame` instead of `polars.DataFrame`. |

**Returns**

Polars (or pandas) DataFrame with the full v2 schema (game/event identifiers, event/action type codes, home/visitor/neutral descriptions, forward-filled score + margin + leader, per-player columns for players 1-3, and the v3 passthrough columns). Empty or malformed input returns a zero-row frame with the same schema (never raises). Malformed or empty input returns a zero-row frame with the documented schema instead of raising.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `event_num` | String | Sequential event number within the game (V2 PBP). |
| `event_type` | String | Event / play type code (V2 PBP). |
| `event_action_type` | String | Numeric event-action-type code (V2 PBP). |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `minute_game` | Float64 | Minute game. |
| `time_remaining` | Float64 | Time remaining. |
| `wc_time_string` | String | Wc time string. |
| `time_quarter` | String | Time quarter. |
| `minute_remaining_quarter` | Int64 | Minute remaining quarter. |
| `seconds_remaining_quarter` | Int64 | Seconds remaining quarter. |
| `action_type` | String | Action type label (e.g. 'Made Shot', 'Substitution'). |
| `sub_type` | String | Action sub-type label. |
| `home_description` | String | Home team's description. |
| `neutral_description` | String | Neutral description. |
| `visitor_description` | String | Visitor description. |
| `description` | String | Long-form description text. |
| `location` | String | Location. |
| `score` | String | Final score. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `score_margin` | String | Score margin. |
| `team_leading` | String | Team leading. |
| `person1type` | String | Person1type. |
| `player1_id` | String | V2 PBP primary player ID (e.g. shooter / fouler). |
| `player1_name` | String | V2 PBP primary player name. |
| `player1_team_id` | String | Team ID of player1. |
| `player1_team_city` | String | Player1 team city. |
| `player1_team_nickname` | String | Player1 team nickname. |
| `player1_team_abbreviation` | String | Player1 team abbreviation. |
| `person2type` | String | Person2type. |
| `player2_id` | String | V2 PBP secondary player ID (e.g. assister / fouled-by). |
| `player2_name` | String | V2 PBP secondary player name. |
| `player2_team_id` | String | Team ID of player2. |
| `player2_team_city` | String | Player2 team city. |
| `player2_team_nickname` | String | Player2 team nickname. |
| `player2_team_abbreviation` | String | Player2 team abbreviation. |
| `person3type` | String | Person3type. |
| `player3_id` | String | V2 PBP tertiary player ID (e.g. blocker). |
| `player3_name` | String | V2 PBP tertiary player name. |
| `player3_team_id` | String | Team ID of player3. |
| `player3_team_city` | String | Player3 team city. |
| `player3_team_nickname` | String | Player3 team nickname. |
| `player3_team_abbreviation` | String | Player3 team abbreviation. |
| `video_available_flag` | String | Video available flag. |
| `x_legacy` | Int64 | V2-format X coordinate (preserved for V3-to-V2 compatibility). |
| `y_legacy` | Int64 | V2-format Y coordinate (preserved for V3-to-V2 compatibility). |
| `shot_distance` | Int64 | Shot distance from the basket, in feet. |
| `shot_result` | String | Shot result ('Made' / 'Missed'). |
| `is_field_goal` | Int64 | 1 if the action was a field goal; 0 otherwise. |
| `points_total` | Int64 | Running total of points scored. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `team_id` | Int64 | Unique team identifier. |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_name` | String | Player name. |
| `score_home` | String | Score home. |
| `score_away` | String | Score away. |
| `action_id` | Int64 | Unique action identifier within a game (V3 PBP). |

**Example**

```python
from sportsdataverse.nba.nba_v3_v2_adapter import nba_v3_to_v2_pbp
from sportsdataverse.nba.nba_stats import nba_stats_playbyplayv3, nba_stats_boxscoretraditionalv3

pbp_v3 = nba_stats_playbyplayv3(game_id="0022300001", return_parsed=False)
box_v3 = nba_stats_boxscoretraditionalv3(game_id="0022300001", return_parsed=False)
df = nba_v3_to_v2_pbp(pbp_v3, box_v3)
print(df.shape, df.columns)

# Pandas output

df_pd = nba_v3_to_v2_pbp(pbp_v3, box_v3, return_as_pandas=True)
print(type(df_pd))

# Pipeline next step (feed a pbpstats-style consumer)

df.filter(pl.col("event_type") == "1").select("player1_name", "player2_name")
```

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
files after its ruling or after the free throws the overturned call gave goes before them when ESPN lists it
before them. An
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
| `id` | Int64 | Id. |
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
| `season` | Int32 | Season year. |
| `season_type` | Int32 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `home_team_id` | Int32 | Unique identifier for the home team. |
| `home_team_name` | String | Home team name. |
| `home_team_mascot` | String | Home team mascot. |
| `home_team_abbrev` | String | Home team three-letter abbreviation. |
| `home_team_name_alt` | String | Alternate home team name. |
| `away_team_id` | Int32 | Unique identifier for the away team. |
| `away_team_name` | String | Away team name. |
| `away_team_mascot` | String | Away team mascot. |
| `away_team_abbrev` | String | Away team three-letter abbreviation. |
| `away_team_name_alt` | String | Alternate away team name. |
| `game_spread` | Float64 | Game spread (signed; positive = home favored). |
| `home_favorite` | Boolean | TRUE if the home team is the betting favorite. |
| `game_spread_available` | Boolean | TRUE if a point spread was available. |
| `home_team_spread` | Float64 | Home team's point spread. |
| `qtr` | Int32 | Quarter (1-4) or OT period (5+). |
| `time` | String | Time / clock value. |
| `clock_minutes` | Int32 | Clock minutes split out for convenience. |
| `clock_seconds` | Float64 | Clock seconds split out for convenience. |
| `home_timeout_called` | Boolean | True when the home team called a timeout on the play. |
| `away_timeout_called` | Boolean | True when the away team called a timeout on the play. |
| `half` | Int32 | Half of the game (1 or 2). |
| `game_half` | Int32 | Half of the game (1 or 2). |
| `lag_qtr` | Int32 | Quarter lag (the previous-play's quarter). |
| `lead_qtr` | Int32 | Quarter lead (the next-play's quarter). |
| `lag_half` | Int32 | A lag column on the half |
| `lead_half` | Int32 | A lead column on the half |
| `start_quarter_seconds_remaining` | Float64 | Seconds remaining in the period at the start of the play. |
| `start_half_seconds_remaining` | Float64 | Seconds remaining in the half at the start of the play. |
| `start_game_seconds_remaining` | Float64 | Seconds remaining in the game at the start of the play. |
| `end_quarter_seconds_remaining` | Float64 | Seconds remaining in the period at the end of the play. |
| `end_half_seconds_remaining` | Float64 | Seconds remaining in the half at the end of the play. |
| `end_game_seconds_remaining` | Float64 | Seconds remaining in the game at the end of the play. |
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
| `game_play_number` | Int64 | Sequential play number within the game. |
| `id` | Int64 | Id. |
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
| `season` | Int64 | Season year. |
| `season_type` | Int64 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `home_team_id` | Int64 | Unique identifier for the home team. |
| `home_team_name` | String | Home team name. |
| `home_team_mascot` | String | Home team mascot. |
| `home_team_abbrev` | String | Home team three-letter abbreviation. |
| `home_team_name_alt` | String | Alternate home team name. |
| `away_team_id` | Int64 | Unique identifier for the away team. |
| `away_team_name` | String | Away team name. |
| `away_team_mascot` | String | Away team mascot. |
| `away_team_abbrev` | String | Away team three-letter abbreviation. |
| `away_team_name_alt` | String | Alternate away team name. |
| `game_spread` | Float64 | Game spread (signed; positive = home favored). |
| `home_favorite` | Boolean | TRUE if the home team is the betting favorite. |
| `game_spread_available` | Boolean | TRUE if a point spread was available. |
| `home_team_spread` | Float64 | Home team's point spread. |
| `qtr` | Int64 | Quarter (1-4) or OT period (5+). |
| `time` | String | Time / clock value. |
| `clock_minutes` | Int64 | Clock minutes split out for convenience. |
| `clock_seconds` | Float64 | Clock seconds split out for convenience. |
| `home_timeout_called` | Boolean | True when the home team called a timeout on the play. |
| `away_timeout_called` | Boolean | True when the away team called a timeout on the play. |
| `half` | Int64 | Half of the game (1 or 2). |
| `game_half` | Int64 | Half of the game (1 or 2). |
| `lag_qtr` | Int64 | Quarter lag (the previous-play's quarter). |
| `lead_qtr` | Int64 | Quarter lead (the next-play's quarter). |
| `lag_half` | Int64 | A lag column on the half |
| `lead_half` | Int64 | A lead column on the half |
| `start_quarter_seconds_remaining` | Float64 | Seconds remaining in the period at the start of the play. |
| `start_half_seconds_remaining` | Float64 | Seconds remaining in the half at the start of the play. |
| `start_game_seconds_remaining` | Float64 | Seconds remaining in the game at the start of the play. |
| `end_quarter_seconds_remaining` | Float64 | Seconds remaining in the period at the end of the play. |
| `end_half_seconds_remaining` | Float64 | Seconds remaining in the half at the end of the play. |
| `end_game_seconds_remaining` | Float64 | Seconds remaining in the game at the end of the play. |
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
