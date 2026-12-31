---
title: "Women's college basketball — additional Python functions — Play-by-play processing"
sidebar_label: "Play-by-play processing"
sidebar_position: 10
description: "Women's college basketball — additional Python functions — Play-by-play processing — function reference in sdv-py, the SportsDataverse Python package."
---
# Women's college basketball — additional Python functions — Play-by-play processing

### build_athlete_identity_lookup {#build_athlete_identity_lookup}

`build_athlete_identity_lookup(rosters: 'dict[int | str, dict]') -> 'dict[str, dict[str, Any]]'`

R `build_athlete_identity_lookup`: athlete_id -> identity from team rosters.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `rosters` | `dict[int \| str, dict]` |  | Mapping of team_id -> that team's raw roster payload (`wbb/team_rosters/json/{season}/{team_id}.json`). NOTE: R walks `raw$athletes` directly here (no position-bucket unwrap, unlike the rosters dataset itself). |

**Returns**

athlete_id (str) -> identity fields for `helper_wbb_player_season_stats`.

### classify_point_value {#classify_point_value}

`classify_point_value(dist_ft: 'float', x: 'float', y: 'float', *, league: 'str', season: 'int') -> 'int'`

2 or 3 from basket-relative geometry (arc radius + corner band).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `dist_ft` | `float` |  | Euclidean distance from the basket, feet. |
| `x` | `float` |  | Lateral offset from the basket, feet (baseline direction). |
| `y` | `float` |  | Distance up-court from the basket, feet. |
| `league` | `str` |  | `"mens"` or `"womens"`. |
| `season` | `int` |  | Season-ending year (selects the arc era). |

**Returns**

`3` at/beyond the arc or in the corner band, else `2`.

**Example**

```python
from sportsdataverse.mbb.mbb_shots_adapter import classify_point_value
classify_point_value(24.0, 0.0, 24.0, league="mens", season=2020)
```

### classify_zone_geometry {#classify_zone_geometry}

`classify_zone_geometry(dist_ft: 'float', x: 'float', y: 'float', *, league: 'str', season: 'int') -> 'str'`

Shot zone from geometry: `rim | paint | mid | corner3 | abovebreak3`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `dist_ft` | `float` |  | Euclidean distance from the basket, feet. |
| `x` | `float` |  | Lateral offset from the basket, feet. |
| `y` | `float` |  | Distance up-court from the basket, feet. |
| `league` | `str` |  | `"mens"` or `"womens"`. |
| `season` | `int` |  | Season-ending year (selects the arc era). |

**Returns**

One of `rim`, `paint`, `mid`, `corner3`, `abovebreak3`.

**Example**

```python
from sportsdataverse.mbb.mbb_shots_adapter import classify_zone_geometry
classify_zone_geometry(2.0, 0.0, 2.0, league="mens", season=2020)
```

### classify_zone_type {#classify_zone_type}

`classify_zone_type(type_text: 'str | None') -> 'str | None'`

Collapse a source shot-type label to `rim | arc3 | jump`.

Note: the 2025+ ESPN shots release carries NO three-point marker in
`type_text` (vocabulary is JumpShot/LayUpShot/DunkShot/TipShot), so
`arc3` typically comes from geometry/score_value there; the branch
exists for sources that do label threes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `type_text` | `str \| None` |  | Source label (e.g. `"DunkShot"`); `None` passes through. |

**Returns**

`rim`, `arc3`, `jump`, or `None` for null input.

**Example**

```python
from sportsdataverse.mbb.mbb_shots_adapter import classify_zone_type
classify_zone_type("DunkShot")
```

### espn_shots_to_canonical {#espn_shots_to_canonical}

`espn_shots_to_canonical(espn: 'pl.DataFrame', *, league: 'str', season: 'int', scale: 'tuple[float, float, float] | None' = None) -> 'pl.DataFrame'`

ESPN `load_mbb_shots` frame -> the canonical shot frame.

Field-goal attempts only (free throws and sentinel-coordinate rows are
dropped). `point_value` comes from `score_value`, or from the play
type through 2013, when a miss has no `score_value`
(`~sportsdataverse._common.espn_college_shots.college_shot_value`);
`type_text` stops marking threes in 2020, so `arc3` is
value-derived. Those older seasons carry no coordinates, so they return
zero rows. Coordinates are re-based to the
fitted basket origin and scaled to feet.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `espn` | `DataFrame` |  | `load_mbb_shots`-shaped frame. |
| `league` | `str` |  | `"mens"` or `"womens"`. |
| `season` | `int` |  | Season-ending year. |
| `scale` | `tuple[float, float, float] \| None` | `None` | Optional pre-fitted `(origin_x, origin_y, feet_per_unit)`; fitted from `espn` when `None`. |

**Returns**

The canonical shot frame (`CANONICAL_SHOT_SCHEMA`); empty input returns the zero-row schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int64 | Season, named by the year it ends (2026 is 2025-26). |
| `team_id` | String | Unique team identifier. |
| `shooter_id` | String | Unique identifier for shooter. |
| `shot_x` | Float64 | Horizontal shot location in feet relative to the basket, computed from ESPN's raw x coordinate minus the fitted basket origin and multiplied by the fitted feet-per-unit scale. |
| `shot_y` | Float64 | Shot location in feet along the court's second axis relative to the basket, computed from ESPN's raw y coordinate minus the fitted basket origin and multiplied by the fitted feet-per-unit scale. |
| `dist_ft` | Float64 | Straight-line distance of the shot from the basket in feet, computed as the square root of shot_x squared plus shot_y squared. |
| `shot_zone` | String | Court zone of the attempt: "corner3" or "abovebreak3" for three-pointers, split by corner geometry. Two-pointers are "rim" when they are dunks, layups or tips or fall within the rim radius, "paint" when within the paint radius, and "mid" otherwise. |
| `shot_type` | String | Shot type label (e.g. 'Jump Shot', 'Layup'). |
| `made` | Boolean | Whether the field-goal attempt was made, taken from ESPN's scoring-play flag. |
| `point_value` | Int64 | Point value of the field-goal attempt, 2 or 3, taken from ESPN's score value, which is populated on misses as well. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `sec_left` | Float64 | Seconds remaining in the period at the time of the shot, parsed from the game-clock display (minutes times 60 plus seconds). |
| `source` | String | Data provider the shot row came from; this adapter always sets it to "espn". |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_mbb_shots
from sportsdataverse.mbb.mbb_shots_adapter import espn_shots_to_canonical
df = espn_shots_to_canonical(load_mbb_shots([2025]), league="mens", season=2025)
```

### fit_espn_court_scale {#fit_espn_court_scale}

`fit_espn_court_scale(espn: 'pl.DataFrame', *, league: 'str', season: 'int') -> 'tuple[float, float, float]'`

Fit the ESPN raw-coordinate court scale: `(origin_x, origin_y, feet_per_unit)`.

The release's `coordinate_{x,y}_raw` grid is basket-anchored half-court
(width 0-50, rim cluster near `(25, 2)`). Origin = median raw
coordinates of made rim-type shots; `feet_per_unit` = arc radius /
median unit-distance of made threes from that origin -- fitted, not
guessed, so a units change in the release shows up as a scale shift.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `espn` | `DataFrame` |  | `load_mbb_shots`-shaped frame. |
| `league` | `str` |  | `"mens"` or `"womens"`. |
| `season` | `int` |  | Season-ending year (selects the arc radius). |

**Returns**

`(origin_x, origin_y, feet_per_unit)`; documented fallbacks `(25.0, 2.0, 1.0)` when either calibration subset is empty.

**Example**

```python
from sportsdataverse.mbb.mbb_shots_adapter import fit_espn_court_scale
scale = fit_espn_court_scale(espn, league="mens", season=2025)
```

### infer_wbb_period_model {#infer_wbb_period_model}

`infer_wbb_period_model(html: 'str') -> 'tuple[int, int, int]'`

Tell a halves-era WBB page from a quarters-era one by its first-period clock.

stats.ncaa.org serves one table per period after the line score; the first
period table's clock column runs down from 20:00 in a halves game and from
10:00 in a quarters game, so any clock above 600 seconds identifies the
halves era. The line-score width alone cannot (halves + 2 OT and quarters
+ 0 OT both have six columns).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `html` | `str` |  | The raw play-by-play page. |

**Returns**

`(2, 1200, 300)` when a first-period clock above 10:00 is present, otherwise the quarters model (an unreadable page falls through to the modern model, matching `~sportsdataverse.scrape.ncaa.parse.wbb_period_model`).

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_game_pbp import infer_wbb_period_model
infer_wbb_period_model(open("pbp_1613299.html").read())  # (2, 1200, 300)
```

### ncaa_wbb_game_pbp {#ncaa_wbb_game_pbp}

`ncaa_wbb_game_pbp(game_id: 'object', *, season: 'object | None' = None, fetcher: '_SupportsFetchGamePbp | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Scrape one WBB game's play-by-play (wbigballR `scrape_game`, era-aware).

Same engine as `sportsdataverse.mbb.mbb_ncaa_game_pbp.ncaa_mbb_game_pbp`
with the WBB period model for the game's era bound: halves through 2014-15,
quarters from 2015-16 (see the module docstring).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `object` |  | NCAA contest id (e.g. `"5722355"`). |
| `season` | `object \| None` | `None` | Season as an ending year (`2015`) or span (`"2014-15"`). When omitted, NaN or blank, the era is inferred from the page's first-period clock (`infer_wbb_period_model`). |
| `fetcher` | `_SupportsFetchGamePbp \| None` | `None` | Optional injected fetcher exposing `fetch_game_pbp` (for tests/offline use). Defaults to a fresh `NcaaFetcher.with_browser()` context per call. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

The 108-column play-by-play frame (zero rows when the game is not found).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `game_time` | String | Game start time. |
| `game_seconds` | Int64 | Cumulative game clock at the event, in seconds elapsed since the start of the game. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `event_team` | String | Team the event is credited to, such as the side taking the shot or free throw, getting the rebound or committing the turnover. |
| `event_description` | String | Play-by-play text of the event from stats.ncaa.org, including any LiveStats qualifiers. |
| `player_1` | String | Primary player on the event, such as the player entering or leaving on a substitution row; can be a TEAM label on team events. |
| `player_2` | String | Second player on the event; on a made field goal, the player credited with the assist, null when it was unassisted. |
| `event_type` | String | Event / play type code (V2 PBP). |
| `event_result` | String | Result of a shot attempt: `made` or `missed`. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `event_length` | Int64 | Game time attributed to the event, in seconds; summed over a lineup's events to give its minutes. |
| `poss_num` | Int64 | Number identifying the possession the event belongs to within the game. |
| `poss_team` | String | Team in possession of the ball for the possession the event belongs to. |
| `poss_length` | Int64 | Time elapsed in the possession as of the event, in seconds. |
| `is_transition` | Boolean | True when the row belongs to a transition possession: its first event is a shot, a steal or a foul by the defense within 10 seconds of the previous event, and the possession before it ended normally. Adapted from bigballR. |
| `home_1` | String | First of the five home players on the floor at the event. |
| `home_2` | String | Second of the five home players on the floor at the event. |
| `home_3` | String | Third of the five home players on the floor at the event. |
| `home_4` | String | Fourth of the five home players on the floor at the event. |
| `home_5` | String | Fifth of the five home players on the floor at the event. |
| `away_1` | String | First of the five away players on the floor at the event. |
| `away_2` | String | Second of the five away players on the floor at the event. |
| `away_3` | String | Third of the five away players on the floor at the event. |
| `away_4` | String | Fourth of the five away players on the floor at the event. |
| `away_5` | String | Name of the fifth of the five away team players on the court at the time of the play. |
| `status` | String | Status label. |
| `is_garbage_time` | Boolean | True when the play took place in garbage time, when the outcome of the game is effectively decided. |
| `sub_deviate` | Int64 | Per-game count of substitution-tracking deviations found while walking lineups forward; nonzero flags imperfect substitution data. |
| `points_in_paint` | Int8 | 1 when the event's stats.ncaa.org (LiveStats) description carries the pointsinthepaint qualifier, else 0; null on a pre-LiveStats (V1) page, which has no qualifiers. Same flag as the NBA / WNBA CDN qualifier of that name. |
| `from_turnover` | Int8 | 1 when the description carries the fromturnover qualifier (the shot or free throw came off a turnover), else 0; null on a V1 page. |
| `second_chance` | Int8 | 1 when the description carries the 2ndchance qualifier (the shot or free throw came after an offensive rebound), else 0; null on a V1 page. |
| `fast_break` | Int8 | 1 when the description carries the fastbreak qualifier, else 0; null on a V1 page. The vendor's own tag, independent of is_transition, which bigballR derives from the possession's timing. |
| `in_penalty` | Int8 | On a foul row, 1 when the fouling team's team_fouls_period has reached the bonus (the 7th team foul of a half, the one-and-one; the 5th of a quarter), else 0; null on other rows and on every row of an unsplit 2009-10 page. stats.ncaa.org prints no penalty token, so this is counted, not read; an Int8 like the NBA / WNBA CDN qualifier. |
| `foul_subtype` | String | The LiveStats foul type on a foul row, the lower-case token after "foul" (e.g., "personal", "offensive", "technical", "flagrant1"); null on every other row and on V1 pages. |
| `foul_descriptor` | String | The LiveStats qualifiers after the foul type, lower-case and ';'-joined in vendor order (e.g., "shooting", "oneandone", "looseball", "flagrant1", "classa", "looseball;oneandone"), without the free-throw count (free_throws_awarded) and the "Technical" repeated on coach / bench / admin fouls; null when the foul carries none, on other rows and on V1 pages. |
| `turnover_subtype` | String | The LiveStats turnover type on a turnover row, the lower-case token after "turnover" (e.g., "badpass", "lostball", "travel", "offensive", "shotclock"); null on every other row and on V1 pages. |
| `free_throws_awarded` | Int8 | Free throws a foul awards, read from its 1freethrow / 2freethrow / 3freethrow token; null when the foul row carries none (a one-and-one, or a foul with no free throws) and on non-foul rows. |
| `is_field_goal` | Boolean | True on a field-goal attempt (bigballR event_type Two/Three Point Jumper, Layup, Dunk, Hook or Tip In); read on both page formats. A game whose page bigballR cannot split (most 2009-10 pages, 'First Last made Layup' left in event_type) gets every descriptor null. |
| `is_made_shot` | Boolean | True on a made field goal (event_result 'made'). |
| `is_missed_shot` | Boolean | True on a missed field goal (event_result 'missed'). |
| `is_free_throw` | Boolean | True on a free-throw attempt. |
| `is_rebound` | Boolean | True on a rebound row (offensive, defensive or deadball). |
| `is_turnover` | Boolean | True on a turnover row. |
| `is_foul` | Boolean | True on a committed foul; False on the 'Draw Foul' row of the player fouled and on a head coach's challenge of a foul call, which bigballR also types 'Commits Foul'. |
| `is_substitution` | Boolean | True on an 'Enters Game' or 'Leaves Game' row. |
| `is_jump_ball` | Boolean | True on a jump-ball row, including a block that ends in a held ball ('Team, jumpball blocktieup', typed 'Blocked Shot'). |
| `is_timeout` | Boolean | True on a timeout row (V1 pages: '30 Second', 'Media', 'Team' timeouts). |
| `is_steal` | Boolean | True on a steal row; the turnover it ends, when the page logs one, is flagged is_live_ball_turnover. |
| `is_block` | Boolean | True on a block row, but not the held ball after a block; the shot it stops is flagged is_blocked. |
| `shot_family` | String | Family of the field goal: jump_shot, layup, dunk, hook or tip (a tip-in layup; a tip-in dunk stays a dunk with is_tip); null off field goals. The same values as the ESPN play-by-play. |
| `is_driving` | Boolean | True when the field goal is a driving layup (LiveStats shot token drivinglayup); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_pullup` | Boolean | True when the field goal is a pull-up jumper (LiveStats shot token pullupjumpshot); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_step_back` | Boolean | True when the field goal is a step-back jumper (LiveStats shot token stepbackjumpshot); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_floater` | Boolean | True when the field goal is a floater (LiveStats shot token floatingjumpshot); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_turnaround` | Boolean | True when the field goal is a turnaround jumper (LiveStats shot token turnaroundjumpshot); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_fadeaway` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no fadeaway token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_running` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no running-shot token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_cutting` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no cutting-shot token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_alley_oop` | Boolean | True when the field goal is an alley-oop (LiveStats shot token alleyoop); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_putback_type` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no putback token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_tip` | Boolean | True when the field goal is a tip-in (LiveStats shot token tipinlayup / tipindunk); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_bank` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no bank-shot token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_reverse` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no reverse-layup token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_finger_roll` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no finger-roll token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_assisted` | Boolean | True on a made field goal with an assister (bigballR's player_2); False otherwise. |
| `is_blocked` | Boolean | True on a missed field goal that was blocked: a LiveStats shot carries the blocked token; on a V1 page the block is the next shot-or-block row, the other team's, in the same period and within 24 seconds. |
| `ft_number` | Int32 | Attempt number of a free throw, from the LiveStats 'freethrow NofM' token (the N); null off free throws and on V1 pages. |
| `ft_attempts` | Int32 | Free throws in the trip, from the 'freethrow NofM' token (the M); null off free throws and on V1 pages. |
| `ft_kind` | String | Kind of free throw: 'technical' or 'flagrant' when a technical or flagrant foul shares its clock reading (the parser's fix_technicals rule), else 'regular'; null off free throws and on a V1 page's regular free throws. |
| `foul_class` | String | Canonical class of a committed foul: personal, shooting, offensive, loose_ball, technical (player, coach, bench, administrative, or WBB unsportsmanlike), flagrant_1, flagrant_2, double_personal or intentional (WBB); null off fouls and on V1 pages. The vendor token stays in foul_subtype. |
| `is_shooting_foul` | Boolean | True on a shooting foul; False on other fouls and off fouls; null on a V1 page's fouls. |
| `is_offensive_foul` | Boolean | True on an offensive foul; False on other fouls and off fouls; null on a V1 page's fouls. |
| `is_flagrant` | Boolean | True on a flagrant 1 or 2 foul (a WBB intentional foul is its own class); False otherwise; null on a V1 page's fouls. |
| `is_technical` | Boolean | True on a technical foul (player, coach, bench or administrative); False otherwise; null on a V1 page's fouls. |
| `is_take_foul` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no take foul, so False on a LiveStats foul and off fouls; null on a V1 page's fouls. |
| `is_looseball_foul` | Boolean | True on a loose-ball foul; False otherwise; null on a V1 page's fouls. |
| `turnover_type_std` | String | Canonical turnover type (the ESPN values): bad_pass, lost_ball, offensive_foul, traveling, out_of_bounds, shot_clock, ten_seconds, five_seconds, three_seconds, offensive_goaltending, lane_violation, dribbling (NCAA only: the vendor does not split double dribble, discontinued dribble and palming) or unspecified (the vendor's other, or no token); null off turnovers and on a V1 page's turnovers, which name no type. |
| `is_live_ball_turnover` | Boolean | True on a turnover the other team's steal ends: the next steal-or-turnover row is that steal (same period, within 24 seconds), or the previous one is that steal at most 3 seconds earlier (a V1 page sometimes logs the steal first) and no earlier turnover took it. A steal pairs with at most one turnover. |
| `is_team_turnover` | Boolean | True on a turnover charged to the team (player_1 TEAM, or the LiveStats team token). |
| `violation_type` | String | ESPN descriptor kept for a shared column set: always null, stats.ncaa.org logs violations as turnovers (turnover_type_std). |
| `timeout_type` | String | Timeout kind: 'full' or 'short' (LiveStats), 'short' for a V1 '30 Second' timeout and 'official' for a media timeout; null off timeouts and on a V1 'Team Timeout'. |
| `challenge_outcome` | String | Outcome of a head coach's challenge: 'overturned' (the vendor's accepted) or 'stands' (rejected); null off challenges. |
| `is_ref_review` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org logs no referee-initiated review, so always False. |
| `challenge_timeout_retained` | Boolean | False off challenges; null on a challenge, since stats.ncaa.org does not say whether the challenger kept its timeout. |
| `is_offensive_rebound` | Boolean | True on an offensive rebound, including a deadball rebound whose LiveStats token says offensivedeadball; False on defensive rebounds and off rebounds; null on a V1 page's deadball rebounds, whose side is unrecorded. |
| `is_deadball_rebound` | Boolean | True on a deadball rebound row. |
| `is_team_play` | Boolean | True on a rebound, turnover, field goal or free throw credited to the team (player_1 TEAM, or the LiveStats team token). |
| `is_one_and_one` | Boolean | True on a foul whose LiveStats token says oneandone (the bonus one-and-one); False on other fouls and off fouls; null on a V1 page's fouls. |
| `foul_tech_class` | String | Class of a technical foul, lower-cased: the word after the technical token (classa, classb, administrative, contactdeadball, benchclassb, coachclassb; WBB also direct, coachindirect, delaycourt..., toomanyplayers); null otherwise. |
| `possession_start_type` | String | How the row's possession began: period_start, or the last hand-over before its first row (after_made_fg, after_made_ft, after_live_ball_turnover, after_dead_ball_turnover, after_jump_ball, or after_def_rebound for a miss a player's rebound won, after_other_dead_ball when only a team rebound won it (out of bounds, an inbound); a technical or flagrant free throw hands nothing over, unless the other team's shooting or bonus foul shares its clock, since stats.ncaa.org labels by clock); after_other_dead_ball when none came since the previous possession began. A held ball opening the possession at a team rebound's clock (a tie-up on the rebound), or after no hand-over, is after_jump_ball. Null on a row in no possession, and on every row of an unsplit 2009-10 page. |
| `is_ato` | Boolean | True on every row of a possession that begins after a team timeout (not an official one) called between the hand-over and the possession's first field-goal attempt, free throw or turnover. Null on every row of an unsplit 2009-10 page. |
| `seconds_into_possession` | Float64 | Period-clock seconds since the possession began: since the hand-over (the period's start for period_start, from 20:00 for a half, 10:00 for a quarter, 5:00 for an overtime; the rebound when the possession's first row is a rebound that won a miss; the held ball that opened it). stats.ncaa.org keeps the winning rebound on the old possession, so after a miss this counts from the miss. Null on every row of an unsplit 2009-10 page. |
| `is_putback` | Boolean | True on an unassisted field-goal attempt whose previous attempt, rebound, free throw, timeout, held ball or foul (other than one at the shot's own clock) is a player's live offensive rebound in the same possession at most 3 seconds earlier (a dead ball since means an inbound came first). Null on every row of an unsplit 2009-10 page. |
| `is_and_one` | Boolean | True on a made field goal with a foul by the other team at its clock whose team shoots the next free throw alone (1 of 1, regular) within 5 seconds; False when that free throw is a technical or flagrant; null where it names no n of m (a V1 text page). Null on every row of an unsplit 2009-10 page. |
| `ft_trip_id` | Int32 | The free-throw trip, numbered 1, 2, ... in the game by its first row, on free-throw rows: one team's free throws each within 5 seconds of the last (the clock can run between them), the j-th 1 of m, 2 of m, ... of one kind and length making that trip j. Null off free throws. Null on every row of an unsplit 2009-10 page. |
| `ft_trip_kind` | String | The trip's kind: technical or flagrant (the free throw, or the last foul within 5 seconds, says so), and_one, away_from_play, shooting (the other team's foul at that clock is a shooting foul) or bonus (a classed non-shooting foul); null when the foul's class is unknown. Null on every row of an unsplit 2009-10 page. |
| `is_end_period_heave` | Boolean | Never True on stats.ncaa.org rows: the flag needs a shot typed a heave or a shot distance (ESPN), and stats.ncaa.org names no heave shot type and carries no distance. False on other attempts and off field goals; null on an attempt in the last 4 seconds with no shot type (a V1 text page). Null on every row of an unsplit 2009-10 page. |
| `is_clutch` | Boolean | True in the last 5:00 of regulation's last period (the second half, or the fourth quarter for women's quarters) or of an overtime, with the score within 5 points before the play. Null on every row of an unsplit 2009-10 page. |
| `team_fouls_period` | Int64 | On a foul row, the fouling team's team fouls in the half so far, this one included (the quarter in a women's quarters game; an overtime continues the second half's or fourth quarter's count). Every foul counts but a technical that is not a player's (Class A and contact dead-ball technicals count). Null on other rows and on every row of an unsplit 2009-10 page. |
| `is_foul_to_give` | Boolean | True on a non-shooting defensive foul (personal, take, loose ball, blocking, inbound; not a transition take or a clear path, which give free throws and the ball at any count) that leaves the fouling team short of the bonus, with a shot clock (30 seconds; 35 in a men's game from 1993-94 through 2014-15 when the page was parsed as men's, mens=True as the men's scrapers set it, and has a game_date; the 2015 NIT, CBI and CIT read 35 though they tried 30) or less left in the period. Null on every row of an unsplit 2009-10 page. |
| `is_intentional_foul` | Boolean | True on a non-shooting defensive foul by the trailing team, down 1 to 10 points before the play, in the last 60 seconds of regulation's last period or of an overtime (the foul to stop the clock; the officials' intentional foul is foul_class 'intentional'). Null on every row of an unsplit 2009-10 page. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `game_id` is not an integral contest id (`None`, NaN, `5722355.5`); a float such as `5722355.0` is accepted. |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_game_pbp import ncaa_wbb_game_pbp
df = ncaa_wbb_game_pbp("5722355")
print(df.shape)

# Pin the era explicitly for a 2014-15 (halves) game

df = ncaa_wbb_game_pbp("1613299", season=2015)
```

### ncaa_wbb_play_by_play {#ncaa_wbb_play_by_play}

`ncaa_wbb_play_by_play(game_ids: 'Sequence[object]', *, season: 'object | None' = None, fetcher: '_SupportsFetchGamePbp | None' = None, return_as_pandas: 'bool' = False, errors: "Literal['raise', 'skip']" = 'raise') -> 'pl.DataFrame | pd.DataFrame'`

Scrape many WBB games' play-by-play (wbigballR `get_play_by_play`, era-aware).

Same driver as `sportsdataverse.mbb.mbb_ncaa_game_pbp.ncaa_mbb_play_by_play`
(drop missing ids, shared fetcher session, one retry per empty or failed scrape
except a page the format guard rejected) with
the WBB period model for each game's era bound.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_ids` | `Sequence[object]` |  | NCAA contest ids; `None`/NaN entries and non-integral floats (`5722355.5`) are dropped, an integral float (`5722355.0`) is read as `"5722355"`. |
| `season` | `object \| None` | `None` | Season shared by every id, as an ending year or span. When omitted, NaN or blank, each page's era is inferred from its first-period clock, so ids from both eras may be mixed. |
| `fetcher` | `_SupportsFetchGamePbp \| None` | `None` | Optional injected fetcher exposing `fetch_game_pbp`. Defaults to one shared `NcaaFetcher.with_browser()` context. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |
| `errors` | `Literal['raise', 'skip']` | `'raise'` | `"raise"` (default): a failed fetch (a ban, an exhausted proxy pool, an uncleared challenge) raises `AssetFetchError`. `"skip"`: it is dropped like a missing game, and the frame gains a `scrape_status` column -- `"ok"` on every play row, plus one row per dropped game (`game_id` and why: `fetch_failed: ...`, `no_data: ...`, `request_error: ...`, `parse_failed: ...` or `empty`). |

**Returns**

Row-bound play-by-play for every game that scraped successfully (zero-row contract frame when none did).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `game_time` | String | Game start time. |
| `game_seconds` | Int64 | Cumulative game clock at the event, in seconds elapsed since the start of the game. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `event_team` | String | Team the event is credited to. |
| `event_description` | String | Play-by-play text of the event from stats.ncaa.org, including any LiveStats qualifiers the page carries. |
| `player_1` | String | Main player on the event, such as the shooter or the player entering or leaving the game; can be a team entry instead of a player. |
| `player_2` | String | Player credited with the assist on a made field goal; null when the made shot was unassisted. |
| `event_type` | String | Event / play type code (V2 PBP). |
| `event_result` | String | Outcome of a shot attempt: `made` or `missed`. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `event_length` | Int64 | Game time attributed to the event, in seconds. |
| `poss_num` | Int64 | Number of the possession the event belongs to, shared by all events in that possession. |
| `poss_team` | String | Team in possession of the ball for the possession the event belongs to. |
| `poss_length` | Int64 | Seconds elapsed in the possession at the time of the event. |
| `is_transition` | Boolean | True when the row belongs to a transition possession: its first event is a shot, a steal or a foul by the defense within 10 seconds of the previous event, and the possession before it ended normally. Adapted from bigballR. |
| `home_1` | String | First listed of the five home team players on the floor at the event. |
| `home_2` | String | Second listed of the five home team players on the floor at the event. |
| `home_3` | String | Third listed of the five home team players on the floor at the event. |
| `home_4` | String | Fourth listed of the five home team players on the floor at the event. |
| `home_5` | String | Fifth listed of the five home team players on the floor at the event. |
| `away_1` | String | First listed of the five away team players on the floor at the event. |
| `away_2` | String | Second listed of the five away team players on the floor at the event. |
| `away_3` | String | Third listed of the five away team players on the floor at the event. |
| `away_4` | String | Fourth listed of the five away team players on the floor at the event. |
| `away_5` | String | Fifth of the five away-team players listed as on the court for the play. |
| `status` | String | Status label. |
| `is_garbage_time` | Boolean | True when the play came in garbage time, the late stretch of a game whose outcome is effectively decided. |
| `sub_deviate` | Int64 | Per-game count of substitution-tracking deviations found while walking lineups forward; nonzero flags imperfect substitution data. |
| `points_in_paint` | Int8 | 1 when the event's stats.ncaa.org (LiveStats) description carries the pointsinthepaint qualifier, else 0; null on a pre-LiveStats (V1) page, which has no qualifiers. Same flag as the NBA / WNBA CDN qualifier of that name. |
| `from_turnover` | Int8 | 1 when the description carries the fromturnover qualifier (the shot or free throw came off a turnover), else 0; null on a V1 page. |
| `second_chance` | Int8 | 1 when the description carries the 2ndchance qualifier (the shot or free throw came after an offensive rebound), else 0; null on a V1 page. |
| `fast_break` | Int8 | 1 when the description carries the fastbreak qualifier, else 0; null on a V1 page. The vendor's own tag, independent of is_transition, which bigballR derives from the possession's timing. |
| `in_penalty` | Int8 | On a foul row, 1 when the fouling team's team_fouls_period has reached the bonus (the 7th team foul of a half, the one-and-one; the 5th of a quarter), else 0; null on other rows and on every row of an unsplit 2009-10 page. stats.ncaa.org prints no penalty token, so this is counted, not read; an Int8 like the NBA / WNBA CDN qualifier. |
| `foul_subtype` | String | The LiveStats foul type on a foul row, the lower-case token after "foul" (e.g., "personal", "offensive", "technical", "flagrant1"); null on every other row and on V1 pages. |
| `foul_descriptor` | String | The LiveStats qualifiers after the foul type, lower-case and ';'-joined in vendor order (e.g., "shooting", "oneandone", "looseball", "flagrant1", "classa", "looseball;oneandone"), without the free-throw count (free_throws_awarded) and the "Technical" repeated on coach / bench / admin fouls; null when the foul carries none, on other rows and on V1 pages. |
| `turnover_subtype` | String | The LiveStats turnover type on a turnover row, the lower-case token after "turnover" (e.g., "badpass", "lostball", "travel", "offensive", "shotclock"); null on every other row and on V1 pages. |
| `free_throws_awarded` | Int8 | Free throws a foul awards, read from its 1freethrow / 2freethrow / 3freethrow token; null when the foul row carries none (a one-and-one, or a foul with no free throws) and on non-foul rows. |
| `is_field_goal` | Boolean | True on a field-goal attempt (bigballR event_type Two/Three Point Jumper, Layup, Dunk, Hook or Tip In); read on both page formats. A game whose page bigballR cannot split (most 2009-10 pages, 'First Last made Layup' left in event_type) gets every descriptor null. |
| `is_made_shot` | Boolean | True on a made field goal (event_result 'made'). |
| `is_missed_shot` | Boolean | True on a missed field goal (event_result 'missed'). |
| `is_free_throw` | Boolean | True on a free-throw attempt. |
| `is_rebound` | Boolean | True on a rebound row (offensive, defensive or deadball). |
| `is_turnover` | Boolean | True on a turnover row. |
| `is_foul` | Boolean | True on a committed foul; False on the 'Draw Foul' row of the player fouled and on a head coach's challenge of a foul call, which bigballR also types 'Commits Foul'. |
| `is_substitution` | Boolean | True on an 'Enters Game' or 'Leaves Game' row. |
| `is_jump_ball` | Boolean | True on a jump-ball row, including a block that ends in a held ball ('Team, jumpball blocktieup', typed 'Blocked Shot'). |
| `is_timeout` | Boolean | True on a timeout row (V1 pages: '30 Second', 'Media', 'Team' timeouts). |
| `is_steal` | Boolean | True on a steal row; the turnover it ends, when the page logs one, is flagged is_live_ball_turnover. |
| `is_block` | Boolean | True on a block row, but not the held ball after a block; the shot it stops is flagged is_blocked. |
| `shot_family` | String | Family of the field goal: jump_shot, layup, dunk, hook or tip (a tip-in layup; a tip-in dunk stays a dunk with is_tip); null off field goals. The same values as the ESPN play-by-play. |
| `is_driving` | Boolean | True when the field goal is a driving layup (LiveStats shot token drivinglayup); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_pullup` | Boolean | True when the field goal is a pull-up jumper (LiveStats shot token pullupjumpshot); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_step_back` | Boolean | True when the field goal is a step-back jumper (LiveStats shot token stepbackjumpshot); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_floater` | Boolean | True when the field goal is a floater (LiveStats shot token floatingjumpshot); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_turnaround` | Boolean | True when the field goal is a turnaround jumper (LiveStats shot token turnaroundjumpshot); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_fadeaway` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no fadeaway token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_running` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no running-shot token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_cutting` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no cutting-shot token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_alley_oop` | Boolean | True when the field goal is an alley-oop (LiveStats shot token alleyoop); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_putback_type` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no putback token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_tip` | Boolean | True when the field goal is a tip-in (LiveStats shot token tipinlayup / tipindunk); False off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_bank` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no bank-shot token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_reverse` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no reverse-layup token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_finger_roll` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no finger-roll token, so False on a field goal of a LiveStats page and off field goals; null on a pre-LiveStats (V1) page, which carries no tokens. |
| `is_assisted` | Boolean | True on a made field goal with an assister (bigballR's player_2); False otherwise. |
| `is_blocked` | Boolean | True on a missed field goal that was blocked: a LiveStats shot carries the blocked token; on a V1 page the block is the next shot-or-block row, the other team's, in the same period and within 24 seconds. |
| `ft_number` | Int32 | Attempt number of a free throw, from the LiveStats 'freethrow NofM' token (the N); null off free throws and on V1 pages. |
| `ft_attempts` | Int32 | Free throws in the trip, from the 'freethrow NofM' token (the M); null off free throws and on V1 pages. |
| `ft_kind` | String | Kind of free throw: 'technical' or 'flagrant' when a technical or flagrant foul shares its clock reading (the parser's fix_technicals rule), else 'regular'; null off free throws and on a V1 page's regular free throws. |
| `foul_class` | String | Canonical class of a committed foul: personal, shooting, offensive, loose_ball, technical (player, coach, bench, administrative, or WBB unsportsmanlike), flagrant_1, flagrant_2, double_personal or intentional (WBB); null off fouls and on V1 pages. The vendor token stays in foul_subtype. |
| `is_shooting_foul` | Boolean | True on a shooting foul; False on other fouls and off fouls; null on a V1 page's fouls. |
| `is_offensive_foul` | Boolean | True on an offensive foul; False on other fouls and off fouls; null on a V1 page's fouls. |
| `is_flagrant` | Boolean | True on a flagrant 1 or 2 foul (a WBB intentional foul is its own class); False otherwise; null on a V1 page's fouls. |
| `is_technical` | Boolean | True on a technical foul (player, coach, bench or administrative); False otherwise; null on a V1 page's fouls. |
| `is_take_foul` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no take foul, so False on a LiveStats foul and off fouls; null on a V1 page's fouls. |
| `is_looseball_foul` | Boolean | True on a loose-ball foul; False otherwise; null on a V1 page's fouls. |
| `turnover_type_std` | String | Canonical turnover type (the ESPN values): bad_pass, lost_ball, offensive_foul, traveling, out_of_bounds, shot_clock, ten_seconds, five_seconds, three_seconds, offensive_goaltending, lane_violation, dribbling (NCAA only: the vendor does not split double dribble, discontinued dribble and palming) or unspecified (the vendor's other, or no token); null off turnovers and on a V1 page's turnovers, which name no type. |
| `is_live_ball_turnover` | Boolean | True on a turnover the other team's steal ends: the next steal-or-turnover row is that steal (same period, within 24 seconds), or the previous one is that steal at most 3 seconds earlier (a V1 page sometimes logs the steal first) and no earlier turnover took it. A steal pairs with at most one turnover. |
| `is_team_turnover` | Boolean | True on a turnover charged to the team (player_1 TEAM, or the LiveStats team token). |
| `violation_type` | String | ESPN descriptor kept for a shared column set: always null, stats.ncaa.org logs violations as turnovers (turnover_type_std). |
| `timeout_type` | String | Timeout kind: 'full' or 'short' (LiveStats), 'short' for a V1 '30 Second' timeout and 'official' for a media timeout; null off timeouts and on a V1 'Team Timeout'. |
| `challenge_outcome` | String | Outcome of a head coach's challenge: 'overturned' (the vendor's accepted) or 'stands' (rejected); null off challenges. |
| `is_ref_review` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org logs no referee-initiated review, so always False. |
| `challenge_timeout_retained` | Boolean | False off challenges; null on a challenge, since stats.ncaa.org does not say whether the challenger kept its timeout. |
| `is_offensive_rebound` | Boolean | True on an offensive rebound, including a deadball rebound whose LiveStats token says offensivedeadball; False on defensive rebounds and off rebounds; null on a V1 page's deadball rebounds, whose side is unrecorded. |
| `is_deadball_rebound` | Boolean | True on a deadball rebound row. |
| `is_team_play` | Boolean | True on a rebound, turnover, field goal or free throw credited to the team (player_1 TEAM, or the LiveStats team token). |
| `is_one_and_one` | Boolean | True on a foul whose LiveStats token says oneandone (the bonus one-and-one); False on other fouls and off fouls; null on a V1 page's fouls. |
| `foul_tech_class` | String | Class of a technical foul, lower-cased: the word after the technical token (classa, classb, administrative, contactdeadball, benchclassb, coachclassb; WBB also direct, coachindirect, delaycourt..., toomanyplayers); null otherwise. |
| `possession_start_type` | String | How the row's possession began: period_start, or the last hand-over before its first row (after_made_fg, after_made_ft, after_live_ball_turnover, after_dead_ball_turnover, after_jump_ball, or after_def_rebound for a miss a player's rebound won, after_other_dead_ball when only a team rebound won it (out of bounds, an inbound); a technical or flagrant free throw hands nothing over, unless the other team's shooting or bonus foul shares its clock, since stats.ncaa.org labels by clock); after_other_dead_ball when none came since the previous possession began. A held ball opening the possession at a team rebound's clock (a tie-up on the rebound), or after no hand-over, is after_jump_ball. Null on a row in no possession, and on every row of an unsplit 2009-10 page. |
| `is_ato` | Boolean | True on every row of a possession that begins after a team timeout (not an official one) called between the hand-over and the possession's first field-goal attempt, free throw or turnover. Null on every row of an unsplit 2009-10 page. |
| `seconds_into_possession` | Float64 | Period-clock seconds since the possession began: since the hand-over (the period's start for period_start, from 20:00 for a half, 10:00 for a quarter, 5:00 for an overtime; the rebound when the possession's first row is a rebound that won a miss; the held ball that opened it). stats.ncaa.org keeps the winning rebound on the old possession, so after a miss this counts from the miss. Null on every row of an unsplit 2009-10 page. |
| `is_putback` | Boolean | True on an unassisted field-goal attempt whose previous attempt, rebound, free throw, timeout, held ball or foul (other than one at the shot's own clock) is a player's live offensive rebound in the same possession at most 3 seconds earlier (a dead ball since means an inbound came first). Null on every row of an unsplit 2009-10 page. |
| `is_and_one` | Boolean | True on a made field goal with a foul by the other team at its clock whose team shoots the next free throw alone (1 of 1, regular) within 5 seconds; False when that free throw is a technical or flagrant; null where it names no n of m (a V1 text page). Null on every row of an unsplit 2009-10 page. |
| `ft_trip_id` | Int32 | The free-throw trip, numbered 1, 2, ... in the game by its first row, on free-throw rows: one team's free throws each within 5 seconds of the last (the clock can run between them), the j-th 1 of m, 2 of m, ... of one kind and length making that trip j. Null off free throws. Null on every row of an unsplit 2009-10 page. |
| `ft_trip_kind` | String | The trip's kind: technical or flagrant (the free throw, or the last foul within 5 seconds, says so), and_one, away_from_play, shooting (the other team's foul at that clock is a shooting foul) or bonus (a classed non-shooting foul); null when the foul's class is unknown. Null on every row of an unsplit 2009-10 page. |
| `is_end_period_heave` | Boolean | Never True on stats.ncaa.org rows: the flag needs a shot typed a heave or a shot distance (ESPN), and stats.ncaa.org names no heave shot type and carries no distance. False on other attempts and off field goals; null on an attempt in the last 4 seconds with no shot type (a V1 text page). Null on every row of an unsplit 2009-10 page. |
| `is_clutch` | Boolean | True in the last 5:00 of regulation's last period (the second half, or the fourth quarter for women's quarters) or of an overtime, with the score within 5 points before the play. Null on every row of an unsplit 2009-10 page. |
| `team_fouls_period` | Int64 | On a foul row, the fouling team's team fouls in the half so far, this one included (the quarter in a women's quarters game; an overtime continues the second half's or fourth quarter's count). Every foul counts but a technical that is not a player's (Class A and contact dead-ball technicals count). Null on other rows and on every row of an unsplit 2009-10 page. |
| `is_foul_to_give` | Boolean | True on a non-shooting defensive foul (personal, take, loose ball, blocking, inbound; not a transition take or a clear path, which give free throws and the ball at any count) that leaves the fouling team short of the bonus, with a shot clock (30 seconds; 35 in a men's game from 1993-94 through 2014-15 when the page was parsed as men's, mens=True as the men's scrapers set it, and has a game_date; the 2015 NIT, CBI and CIT read 35 though they tried 30) or less left in the period. Null on every row of an unsplit 2009-10 page. |
| `is_intentional_foul` | Boolean | True on a non-shooting defensive foul by the trailing team, down 1 to 10 points before the play, in the last 60 seconds of regulation's last period or of an overtime (the foul to stop the clock; the officials' intentional foul is foul_class 'intentional'). Null on every row of an unsplit 2009-10 page. |

**Raises**

| Exception | Description |
|---|---|
| `AssetFetchError` | A fetch failed and `errors="raise"`. |
| `ValueError` | `errors` is not `"raise"` or `"skip"`. |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_game_pbp import ncaa_wbb_play_by_play
df = ncaa_wbb_play_by_play(["5722355", "5732292"])
print(df.shape)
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
| `wallclock` | String | Wallclock. |
| `shooting_play` | Boolean | TRUE if the play was a shooting attempt. |
| `points_attempted` | Int64 | Point value at stake on the shot attempt (3 for threes, 2 for other field goals, 1 for free throws), from the ESPN play type. |
| `short_description` | String | Shortened version of ESPN's play description text, without score context. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season, named by the year it ends (2026 is 2025-26). |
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
| `clock_seconds` | Int64 | Clock seconds split from minutes for developer convenience |
| `home_timeout_called` | Boolean | True when the home team called a timeout on the play. |
| `away_timeout_called` | Boolean | True when the away team called a timeout on the play. |
| `half` | Int64 | Half of the game |
| `game_half` | Int64 | Half of the game |
| `lag_qtr` | Int64 | A lag column on the quarter |
| `lead_qtr` | Int64 | A lead column on the quarter |
| `lag_half` | Int64 | A lag column on the half |
| `lead_half` | Int64 | A lead column on the half |
| `start_quarter_seconds_remaining` | Int64 | Quarter seconds remaining at the start of the play (these are more or less code artifacts from other sports, but may eventually be used more seriously) |
| `start_half_seconds_remaining` | Int64 | Game half seconds remaining at the start of the play (these are more or less code artifacts from other sports, but may eventually be used more seriously) |
| `start_game_seconds_remaining` | Int64 | Game seconds remaining at the start of the play (''') |
| `end_quarter_seconds_remaining` | Int64 | Quarter seconds remaining at the end of the play (''') |
| `end_half_seconds_remaining` | Int64 | Game half seconds remaining at the end of the play (''') |
| `end_game_seconds_remaining` | Int64 | Game seconds remaining at the end of the play (''') |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `game_date_time` | Datetime | Game start date/time (ISO 8601). |
| `coordinate_x` | Float64 | X coordinate on the court (half-court layout). |
| `coordinate_y` | Float64 | Y coordinate on the court (half-court layout). |
| `coordinate_x_raw` | Float64 | X coordinate as returned by the API before any adjustment. |
| `coordinate_y_raw` | Float64 | Y coordinate as returned by the API before any adjustment. |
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

### shot_events_to_frame {#shot_events_to_frame}

`shot_events_to_frame(events: 'list[ShotEvent]', *, season: 'int', league: 'str' = 'mens') -> 'pl.DataFrame'`

Flatten NCAA HTML `ShotEvent` objects to the canonical frame.

The NCAA SVG shot maps carry location + made/miss but no shot-type label
(`shot_type = "unknown"`); `point_value`/`shot_zone` come from the
geometry classifiers. The parser-phase `pts` field is the MADE flag
(1/0), not the point value.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `events` | `list[ShotEvent]` |  | Parsed shot events (`create_shot_event_data` output). |
| `season` | `int` |  | Season-ending year the events belong to. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |

**Returns**

The canonical shot frame (`CANONICAL_SHOT_SCHEMA`); empty input returns the zero-row schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int64 | Season, named by the year it ends (2026 is 2025-26). |
| `team_id` | String | Unique team identifier. |
| `shooter_id` | String | Unique identifier for shooter. |
| `shot_x` | Float64 | Lateral offset of the shot from the basket, in feet, along the court's width axis; the NCAA shot-map y coordinate swapped into place at ingestion. |
| `shot_y` | Float64 | Distance of the shot up-court from the basket, in feet; the NCAA shot-map x coordinate swapped into place at ingestion. |
| `dist_ft` | Float64 | Euclidean distance of the shot from the basket, in feet. |
| `shot_zone` | String | Shot zone classified from the shot's distance and location: one of "rim" (under the rim radius), "paint", "mid", "corner3" or "abovebreak3". |
| `shot_type` | String | Shot type label (e.g. 'Jump Shot', 'Layup'). |
| `made` | Boolean | Whether the shot was made (true) or missed (false). It is derived from the parsed shot event's pts field, which is a made flag (1 or 0) rather than a point value. |
| `point_value` | Int64 | Point value of the attempt, 2 or 3, inferred from the shot's geometry: 3 at or beyond the season's three-point arc radius or inside the corner band, otherwise 2. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `sec_left` | Float64 | Seconds remaining in the current period when the shot was taken, derived from the elapsed game minute and the era's period schedule (halves or quarters); null when the game-clock minute is missing, invalid or negative. |
| `source` | String | Provider the shot row came from; always "ncaa" for rows built from NCAA HTML shot-map events. |

**Example**

```python
from sportsdataverse.mbb.mbb_shots_adapter import shot_events_to_frame
df = shot_events_to_frame(events, season=2025)
```

### wbb_pbp_disk {#wbb_pbp_disk}

`wbb_pbp_disk(game_id: 'int | str', path_to_json: 'str | os.PathLike[str]') -> 'dict[str, _Any]'`

Read a saved ESPN WBB play-by-play payload from disk.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | The ESPN game id; the file read is `{game_id}.json`. |
| `path_to_json` | `str \| PathLike[str]` |  | The directory holding the saved payloads. |

**Returns**

The payload exactly as saved (the raw ESPN summary JSON), ready for `helper_wbb_pbp`.

**Raises**

| Exception | Description |
|---|---|
| `FileNotFoundError` | There is no `{game_id}.json` in `path_to_json`. |
