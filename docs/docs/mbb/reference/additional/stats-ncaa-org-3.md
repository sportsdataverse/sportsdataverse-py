---
title: "Men's college basketball — additional Python functions — stats.ncaa.org: ncaa_mbb"
sidebar_label: "stats.ncaa.org: ncaa_mbb"
sidebar_position: 6
description: "Men's college basketball — additional Python functions — stats.ncaa.org: ncaa_mbb — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — stats.ncaa.org: ncaa_mbb

### ncaa_mbb_date_games {#ncaa_mbb_date_games}

`ncaa_mbb_date_games(date: 'str | None' = None, *, conference: 'str' = 'All', conference_id: 'int | None' = None, fetcher: 'NcaaFetcher | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Discover every NCAA MBB game played on a date (bigballR `get_date_games`).

Fetches `stats.ncaa.org/season_divisions/{sid}/scoreboards` for the
date's season and returns one row per game with the `/contests/{id}`
game id needed by the play-by-play / box-score scrapers. Port of bigballR
`get_date_games` (all_functions.R:1119-1427).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `date` | `str \| None` | `None` | `"MM/DD/YYYY"`. Defaults to yesterday (R default). |
| `conference` | `str` | `'All'` | Conference name filter (e.g. `"ACC"`, `"Big Ten"`, `"Metro"` / `"MAAC"`); case/punctuation-insensitive, and both the current stats.ncaa.org label and bigballR's abbreviation work. Default `"All"` (every conference). Unknown names raise. |
| `conference_id` | `int \| None` | `None` | Explicit stats.ncaa.org conference id; overrides *conference* when given (R's `conference.ID`). |
| `fetcher` | `NcaaFetcher \| None` | `None` | Injectable `~sportsdataverse.mbb.mbb_ncaa_fetch .NcaaFetcher` (tests pass an offline fake). `None` uses `NcaaFetcher.with_browser()` — the page is JS-rendered behind Akamai bm-verify, so the browser transport is the live default. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per game with columns `date, start_time, home, away, box_id, game_id, home_score, away_score, attendance, neutral_site, home_wins, home_losses, away_wins, away_losses` (`SCOREBOARD_SCHEMA`). Scores stay Utf8 — they hold `"Canceled"` / `"Ppd"` for unplayed games; `game_id` is null for games without a box score.

| col_name | type | description |
|---|---|---|
| `date` | String | Date in YYYY-MM-DD format. |
| `start_time` | String | Scheduled start time of the game as text, taken from the time portion of the game's date and time on the stats.ncaa.org scoreboard. |
| `home` | String | Home. |
| `away` | String | Away record. |
| `box_id` | String | Contest id issued by stats.ncaa.org for the game's box score, identical to `game_id` and null for games without a box score. |
| `game_id` | String | Unique game identifier. |
| `home_score` | String | Home team score at the time of the play. |
| `away_score` | String | Away team score at the time of the play. |
| `attendance` | String | Reported attendance. |
| `neutral_site` | Boolean | Neutral site. |
| `home_wins` | Int64 | Home team's wins. |
| `home_losses` | Int64 | Home team's losses. |
| `away_wins` | Int64 | Away team's wins. |
| `away_losses` | Int64 | Away team's losses. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | The date's season has no known `season_divisions` id (R returns the string `"Season Not Available"` — deliberate fix), *conference* is not a known conference (R falls back to all conferences), the date is not `MM/DD/YYYY`, the fetched page has no games table, or the game-id link count mismatches the schedule. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_scoreboard import ncaa_mbb_date_games
games = ncaa_mbb_date_games("11/11/2025")
print(games.shape)

# Useful parameter combination

acc_pd = ncaa_mbb_date_games("02/01/2025", conference="ACC",
                             return_as_pandas=True)

# Pipeline next step (one line)

games.filter(pl.col("game_id").is_not_null())["game_id"].to_list()
```

### ncaa_mbb_join_pbp_shots {#ncaa_mbb_join_pbp_shots}

`ncaa_mbb_join_pbp_shots(pbp: 'pl.DataFrame', shots: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | Any'`

Attach shot-chart coordinates to play-by-play rows (bigballR

`join_pbp_shots`, `get_shot_locations.R:93-135`).

FG attempts (`shot_value` 2/3, made or missed) are matched to chart shots on
`(game_id, game_seconds, event_result == shot_result, shot_no)` where
`shot_no` is the within-second same-result sequence number on BOTH
sides — free throws and non-shot rows are deliberately excluded from
matching (the chart plots FGs only) and pass through NA-filled. Row
count and per-game row order are preserved; the explicit `shot_dist`
carry-through is fork-skew fix #11 (wbigballR's unexported copy drops
it). Works identically for the WBB extension — feed it quarter-model
pbp + shots frames. If a chart result is unknown, other shots in that
second require a unique team and player match as well as a known result.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | The snake_case pbp contract frame (see `~sportsdataverse.mbb.mbb_ncaa_game_pbp.PBP_SCHEMA`). |
| `shots` | `DataFrame` |  | A `SHOTS_SCHEMA` frame (from `parse_ncaa_bb_shots` / `ncaa_mbb_shot_locations`) covering exactly the same game ids. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

The input pbp frame + `team`, `player`, `x`, `y`, `shot_dist` (null on non-FG rows and unmatched FG rows), sorted by (game_id, original per-game row order) exactly as R's `arrange(row, .by_group = TRUE)`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `game_time` | String | Game start time. |
| `game_seconds` | Int64 | Seconds elapsed in the game at the event, counted from the start of play (halves of 1200 seconds, overtimes of 300). It is one of the keys that match field-goal attempts to charted shots. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `event_team` | String | Team the play-by-play event is credited to. |
| `event_description` | String | Text of the play-by-play event as logged by stats.ncaa.org, including any LiveStats qualifiers. |
| `player_1` | String | Primary player credited with the event, such as the shooter on a shot or the player entering or leaving on a substitution; team events carry a team label instead. |
| `player_2` | String | Second player on the event, the assister on a made field goal; null on a made field goal means it was unassisted. |
| `event_type` | String | Event / play type code (V2 PBP). |
| `event_result` | String | Outcome of a shot event, 'made' or 'missed'. It is the pbp-side key matched against the shot chart's result. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `event_length` | Int64 | Length of the event in seconds, summed and divided by 60 to give lineup minutes. |
| `poss_num` | Int64 | Number identifying the possession the event belongs to, shared by all events of that possession. |
| `poss_team` | String | Team in possession of the ball on the event's possession. |
| `poss_length` | Int64 | Time elapsed in the possession at the event, in seconds. |
| `is_transition` | Boolean | True when the row belongs to a transition possession: its first event is a shot, a steal or a foul by the defense within 10 seconds of the previous event, and the possession before it ended normally. Adapted from bigballR. |
| `home_1` | String | First of the five home team players listed on the court at the event. |
| `home_2` | String | Second of the five home team players listed on the court at the event. |
| `home_3` | String | Third of the five home team players listed on the court at the event. |
| `home_4` | String | Fourth of the five home team players listed on the court at the event. |
| `home_5` | String | Fifth of the five home team players listed on the court at the event. |
| `away_1` | String | First of the five away team players listed on the court at the event. |
| `away_2` | String | Second of the five away team players listed on the court at the event. |
| `away_3` | String | Third of the five away team players listed on the court at the event. |
| `away_4` | String | Fourth of the five away team players listed on the court at the event. |
| `away_5` | String | Fifth of the five away team players listed on the court at the event. |
| `status` | String | Status label. |
| `is_garbage_time` | Boolean | True when the event is classed as garbage time, when the outcome of the game is effectively decided. |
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
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |
| `x` | Float64 | X. |
| `y` | Float64 | Y. |
| `shot_dist` | Float64 | Distance in feet from the charted shot location (x, y) to the basket the shooting team attacks in that period. The basket side is inferred from where the team's shots cluster. Null on non-field-goal rows and on field goals with no matching chart shot. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the pbp and shots game-id sets differ (R `stop("PBP and Shot Locations do not match.")`, `:97-99`), or if a join-key dtype disagrees between the two frames. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_game_pbp import ncaa_mbb_play_by_play
from sportsdataverse.mbb.mbb_ncaa_shots import (
    ncaa_mbb_join_pbp_shots,
    ncaa_mbb_shot_locations,
)
pbp = ncaa_mbb_play_by_play(["6470186"])
shots = ncaa_mbb_shot_locations(["6470186"])
joined = ncaa_mbb_join_pbp_shots(pbp, shots)

# Pipeline next step (one line)

joined.filter(pl.col("x").is_not_null()).head()
```

### ncaa_mbb_player_stats {#ncaa_mbb_player_stats}

`ncaa_mbb_player_stats(pbp: 'pl.DataFrame', *, multi_games: 'bool' = False, simple: 'bool' = False, fix_tip_in: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Aggregate bigballR-contract play-by-play into per-player box stats.

Port of bigballR `get_player_stats` (`all_functions.R:2810-3177`) +
its `get_mins` helper (`:3240-3263`). Counting stats are summarized
per (game, team, player), assists counted from `player_2`, minutes and
offensive possessions derived from the ten on-court columns, and rates
(FG%, TS%, eFG%, rim/mid splits, ...) computed from the counters and
rounded to 3 decimals with R's `round` semantics. With
`multi_games=True` the per-game rows are summed per (player, team),
every rate is recomputed from the summed counters (never averaged), and
`GP`/`GS` are appended.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract. May span multiple games. |
| `multi_games` | `bool` | `False` | When True, aggregate across games per (player, team) — the season-stat surface. When False (default, R parity), treat each game separately and keep the game id columns. |
| `simple` | `bool` | `False` | When True, return the reduced 33-column (multi) / 35-column (per-game) surface without the transition / assisted / putback / block-location splits. |
| `fix_tip_in` | `bool` | `True` | When True (default), rim and putback stats count the scrape engine's real `"Tip In"` vocabulary. When False, reproduce R's literal `"Tip-In"` test (`all_functions.R:2827`) — tip-ins silently excluded — for oracle parity. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`): one row per player+team (+game when `multi_games=False`). Columns follow `PLAYER_STATS_COLUMNS` / `PLAYER_STATS_SIMPLE_COLUMNS` / `PLAYER_GAME_STATS_COLUMNS` / `PLAYER_GAME_STATS_SIMPLE_COLUMNS`. Rows sorted by the group keys (byte order, matching dplyr's C-locale group order). Empty input yields an empty frame with the documented schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |
| `mins` | Float64 | Minutes the player was on the court, computed as the summed play-by-play event lengths across the ten lineup slots divided by 60 and rounded to 3 decimals. |
| `o_poss` | Float64 | Offensive possessions played: the count of distinct possession numbers during which the player was on the court and the player's team had the ball. |
| `pts` | Float64 | Points scored. |
| `orb` | Float64 | Offensive rebounds credited to the player, counted from "Offensive Rebound" events. |
| `drb` | Float64 | Defensive rebounds credited to the player, counted from "Defensive Rebound" events. |
| `ast` | Float64 | Assists. |
| `stl` | Float64 | Steals. |
| `blk` | Float64 | Blocks. |
| `tov` | Float64 | Turnovers. |
| `pf` | Float64 | Personal fouls. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `efg_pct` | Float64 | Effective field-goal percentage as a 0-1 fraction, (fgm + 0.5 * tpm) / fga, rounded to 3 decimals (0 when there were no attempts). |
| `fgm` | Float64 | Field goals made. |
| `fga` | Float64 | Field goal attempts. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `tpm` | Float64 | Three-point field goals made by the player. |
| `tpa` | Float64 | Three-point field goals attempted by the player. |
| `tp_pct` | Float64 | Three-point percentage as a 0-1 fraction, tpm / tpa, rounded to 3 decimals (0 when there were no attempts). |
| `ftm` | Float64 | Free throws made. |
| `fta` | Float64 | Free throw attempts. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `rimm` | Float64 | Rim shots made by the player: made events whose type is "Dunk", "Layup", "Hook" or "Tip In" ("Tip In" counts only with the default fix_tip_in=True). |
| `rima` | Float64 | Rim shot attempts by the player: events whose type is "Dunk", "Layup", "Hook" or "Tip In" ("Tip In" counts only with the default fix_tip_in=True). |
| `rim_pct` | Float64 | Rim field-goal percentage as a 0-1 fraction, rimm / rima, rounded to 3 decimals (0 when there were no attempts). |
| `midm` | Float64 | Mid-range field goals made, derived as fgm - tpm - rimm, meaning two-point makes that were not rim shots. |
| `mida` | Float64 | Mid-range field-goal attempts, derived as fga - tpa - rima, meaning two-point attempts that were not rim shots. |
| `mid_pct` | Float64 | Mid-range field-goal percentage as a 0-1 fraction, midm / mida, rounded to 3 decimals (0 when there were no attempts). |
| `pbackm` | Float64 | Putbacks made: made rim shots where the player's previous event in the play-by-play was an offensive rebound. |
| `pbacka` | Float64 | Putback attempts: rim shots where the player's previous event in the play-by-play was an offensive rebound. |
| `pback_pct` | Float64 | Putback percentage as a 0-1 fraction, pbackm / pbacka, rounded to 3 decimals (0 when there were no attempts). |
| `blk_rim` | Float64 | Blocks the player recorded where the immediately preceding play-by-play event was a rim-type shot. |
| `blk_mid` | Float64 | Blocks the player recorded where the immediately preceding play-by-play event was a "Two Point Jumper". |
| `blk_three` | Float64 | Blocks the player recorded where the immediately preceding play-by-play event was a "Three Point Jumper". |
| `pct_fga_trans` | Float64 | Share of the player's field-goal attempts that came in transition, fga_trans / fga, as a 0-1 fraction. |
| `pct_tpa_trans` | Float64 | Share of the player's total field-goal attempts that were three-point attempts in transition, tpa_trans / fga, as a 0-1 fraction. |
| `pct_rima_trans` | Float64 | Share of the player's total field-goal attempts that were rim shot attempts in transition, rima_trans / fga, as a 0-1 fraction. |
| `pct_fgm_trans` | Float64 | Share of the player's made field goals that came in transition, fgm_trans / fgm, as a 0-1 fraction. |
| `pct_tpm_trans` | Float64 | Share of the player's total made field goals that were three-pointers made in transition, tpm_trans / fgm, as a 0-1 fraction. |
| `pct_rimm_trans` | Float64 | Share of the player's total made field goals that were rim shots made in transition, rimm_trans / fgm, as a 0-1 fraction. |
| `pct_fgm_ast` | Float64 | Share of the player's made field goals that were assisted, fgm_ast / fgm, as a 0-1 fraction. |
| `pct_tpm_ast` | Float64 | Share of the player's made three-point field goals that were assisted, tpm_ast / tpm, as a 0-1 fraction. |
| `pct_rimm_ast` | Float64 | Share of the player's made rim shots that were assisted, rimm_ast / rimm, as a 0-1 fraction. |
| `pts_trans` | Float64 | Points the player scored on plays flagged as transition. |
| `orb_trans` | Float64 | Offensive rebounds the player grabbed on plays flagged as transition. |
| `drb_trans` | Float64 | Defensive rebounds the player grabbed on plays flagged as transition. |
| `ast_trans` | Float64 | Assists the player made (as the play's secondary player) on plays flagged as transition. |
| `stl_trans` | Float64 | Steals the player recorded on plays flagged as transition. |
| `blk_trans` | Float64 | Blocks the player recorded on plays flagged as transition. |
| `tov_trans` | Float64 | Turnovers the player committed on plays flagged as transition. |
| `ts_pct_trans` | Float64 | True-shooting percentage in transition as a 0-1 fraction, (pts_trans / 2) / (fga_trans + 0.475 * fta_trans), rounded to 3 decimals. |
| `efg_pct_trans` | Float64 | Effective field-goal percentage in transition as a 0-1 fraction, (fgm_trans + 0.5 * tpm_trans) / fga_trans, rounded to 3 decimals. |
| `fgm_trans` | Float64 | Field goals the player made on plays flagged as transition. |
| `fga_trans` | Float64 | Field goals the player attempted on plays flagged as transition. |
| `fg_pct_trans` | Float64 | Transition field-goal percentage as a 0-1 fraction, fgm_trans / fga_trans, rounded to 3 decimals. |
| `tpm_trans` | Float64 | Three-pointers the player made on plays flagged as transition. |
| `tpa_trans` | Float64 | Three-pointers the player attempted on plays flagged as transition. |
| `tp_pct_trans` | Float64 | Transition three-point percentage as a 0-1 fraction, tpm_trans / tpa_trans, rounded to 3 decimals. |
| `ftm_trans` | Float64 | Free throws the player made on plays flagged as transition. |
| `fta_trans` | Float64 | Free throws the player attempted on plays flagged as transition. |
| `ft_pct_trans` | Float64 | Transition free-throw percentage as a 0-1 fraction, ftm_trans / fta_trans, rounded to 3 decimals. |
| `rimm_trans` | Float64 | Rim shots the player made on plays flagged as transition. |
| `rima_trans` | Float64 | Rim shots the player attempted on plays flagged as transition. |
| `rim_pct_trans` | Float64 | Transition rim field-goal percentage as a 0-1 fraction, rimm_trans / rima_trans, rounded to 3 decimals. |
| `midm_trans` | Float64 | Mid-range field goals made in transition, derived as fgm_trans - tpm_trans - rimm_trans. |
| `mida_trans` | Float64 | Mid-range field-goal attempts in transition, derived as fga_trans - tpa_trans - rima_trans. |
| `mid_pct_trans` | Float64 | Transition mid-range field-goal percentage as a 0-1 fraction, midm_trans / mida_trans, rounded to 3 decimals. |
| `pts_half` | Float64 | Points the player scored on half-court (non-transition) plays. |
| `orb_half` | Float64 | Offensive rebounds the player grabbed on half-court (non-transition) plays. |
| `drb_half` | Float64 | Defensive rebounds the player grabbed on half-court (non-transition) plays. |
| `ast_half` | Float64 | Assists the player made (as the play's secondary player) on half-court (non-transition) plays. |
| `stl_half` | Float64 | Steals the player recorded on half-court (non-transition) plays. |
| `blk_half` | Float64 | Blocks the player recorded on half-court (non-transition) plays. |
| `tov_half` | Float64 | Turnovers the player committed on half-court (non-transition) plays. |
| `ts_pct_half` | Float64 | Half-court true-shooting percentage as a 0-1 fraction, (pts_half / 2) / (fga_half + 0.475 * fta_half), rounded to 3 decimals. |
| `efg_pct_half` | Float64 | Half-court effective field-goal percentage as a 0-1 fraction, (fgm_half + 0.5 * tpm_half) / fga_half, rounded to 3 decimals. |
| `fgm_half` | Float64 | Field goals the player made on half-court (non-transition) plays. |
| `fga_half` | Float64 | Field goals the player attempted on half-court (non-transition) plays. |
| `fg_pct_half` | Float64 | Half-court field-goal percentage as a 0-1 fraction, fgm_half / fga_half, rounded to 3 decimals. |
| `tpm_half` | Float64 | Three-pointers the player made on half-court (non-transition) plays. |
| `tpa_half` | Float64 | Three-pointers the player attempted on half-court (non-transition) plays. |
| `tp_pct_half` | Float64 | Half-court three-point percentage as a 0-1 fraction, tpm_half / tpa_half, rounded to 3 decimals. |
| `ftm_half` | Float64 | Free throws the player made on half-court (non-transition) plays. |
| `fta_half` | Float64 | Free throws the player attempted on half-court (non-transition) plays. |
| `ft_pct_half` | Float64 | Half-court free-throw percentage as a 0-1 fraction, ftm_half / fta_half, rounded to 3 decimals. |
| `rimm_half` | Float64 | Rim shots the player made on half-court (non-transition) plays. |
| `rima_half` | Float64 | Rim shots the player attempted on half-court (non-transition) plays. |
| `rim_pct_half` | Float64 | Half-court rim field-goal percentage as a 0-1 fraction, rimm_half / rima_half, rounded to 3 decimals. |
| `midm_half` | Float64 | Half-court mid-range field goals made, derived as fgm_half - tpm_half - rimm_half. |
| `mida_half` | Float64 | Half-court mid-range field-goal attempts, derived as fga_half - tpa_half - rima_half. |
| `mid_pct_half` | Float64 | Half-court mid-range field-goal percentage as a 0-1 fraction, midm_half / mida_half, rounded to 3 decimals. |
| `pts_ast` | Float64 | Points the player scored on made shots that had an assisting player recorded. |
| `fgm_ast` | Float64 | Field goals the player made that had an assisting player recorded. |
| `tpm_ast` | Float64 | Three-pointers the player made that had an assisting player recorded. |
| `rimm_ast` | Float64 | Rim shots the player made that had an assisting player recorded. |
| `midm_ast` | Float64 | Assisted mid-range field goals made, derived as fgm_ast - tpm_ast - rimm_ast (summed over the per-game values in multi-game output). |
| `pts_unast` | Float64 | Points the player scored on plays with no assisting player recorded. |
| `efg_pct_unast` | Float64 | Effective field-goal percentage on unassisted shots as a 0-1 fraction, (fgm_unast + 0.5 * tpm_unast) / fga_unast, rounded to 3 decimals. |
| `fgm_unast` | Float64 | Field goals the player made with no assisting player recorded. |
| `fga_unast` | Float64 | Field-goal attempts (two- and three-pointers) by the player that had no assisting player recorded, including misses. |
| `fg_pct_unast` | Float64 | Unassisted field-goal percentage as a 0-1 fraction, fgm_unast / fga_unast, rounded to 3 decimals. |
| `tpm_unast` | Float64 | Three-pointers the player made with no assisting player recorded. |
| `tpa_unast` | Float64 | Three-point attempts with no assisting player recorded, including misses. |
| `tp_pct_unast` | Float64 | Unassisted three-point percentage as a 0-1 fraction, tpm_unast / tpa_unast, rounded to 3 decimals. |
| `rimm_unast` | Float64 | Rim shots the player made with no assisting player recorded. |
| `rima_unast` | Float64 | Rim-shot attempts with no assisting player recorded, including misses. |
| `rim_pct_unast` | Float64 | Unassisted rim field-goal percentage as a 0-1 fraction, rimm_unast / rima_unast, rounded to 3 decimals. |
| `midm_unast` | Float64 | Unassisted mid-range field goals made, derived as fgm_unast - tpm_unast - rimm_unast. |
| `mida_unast` | Float64 | Unassisted mid-range field-goal attempts, derived as fga_unast - tpa_unast - rima_unast. |
| `mid_pct_unast` | Float64 | Unassisted mid-range field-goal percentage as a 0-1 fraction, midm_unast / mida_unast, rounded to 3 decimals. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_stats_agg import ncaa_mbb_player_stats
season = ncaa_mbb_player_stats(pbp, multi_games=True)
print(season.shape)

# Reduced surface, pandas out

df_pd = ncaa_mbb_player_stats(pbp, multi_games=True, simple=True, return_as_pandas=True)

# Pipeline next step (one line)

season.filter(pl.col("mins") > 50).sort("pts", descending=True).head()
```

### ncaa_mbb_possessions {#ncaa_mbb_possessions}

`ncaa_mbb_possessions(pbp: 'pl.DataFrame', *, simple: 'bool' = False, fix_cross_game_leak: 'bool' = True, drop_unknown_players: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Aggregate bigballR-contract play-by-play into one row per possession.

Port of bigballR `get_possessions` (`all_functions.R:3686-3745`).
Groups by the possession keys stamped upstream by the scrape engine
(`poss_num`, `poss_team`, the ten on-court lineup columns, plus game
identity) and — in the full variant — sorts each row's home/away lineup
alphabetically so a given lineup always occupies the same columns. An
on-court player the log does not identify is null, in the last slots.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract (`parse_ncaa_bb_game_pbp` output). May span multiple games; rows must be in scrape order. |
| `simple` | `bool` | `False` | When True, return only the 17-column possession/points frame (`all_functions.R:3687-3694`) with lineups in on-court order. When False (default), return the full 28-column frame with per-possession context columns and alpha-sorted lineups. |
| `fix_cross_game_leak` | `bool` | `True` | When True (default, and the CORRECT behavior), window the `start_event_type` lag with `.over("game_id")` so a game's first possession has a null start event instead of inheriting the PREVIOUS game's last event. When False, reproduce R's ungrouped `dplyr::lag` (`all_functions.R:3698`) and its cross-game leak. Parity tests pass False. Ignored when `simple=True` (that variant emits no `start_event_type`). |
| `drop_unknown_players` | `bool` | `False` | When False (default), keep a possession whose five is not fully known, with the unknown slots null, so a game's possessions and points stay complete. When True, drop it as R does (`all_functions.R:3719-3723`). Lineup and RAPM work needs all ten names: filter the null slots there. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with one row per possession — 28 columns per `POSSESSION_SEG_SCHEMA` (full) or 17 per `POSSESSIONS_SIMPLE_SCHEMA` (simple). Empty input yields an empty frame carrying the documented schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | stats.ncaa.org game id of the play-by-play page the possession comes from. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home team's name as the stats.ncaa.org play-by-play page lists it. |
| `away` | String | Away team's name as the stats.ncaa.org play-by-play page lists it. |
| `period` | Int64 | Period number from the stats.ncaa.org page: 1-2 for halves (3+ = overtime), or 1-4 for quarters (5+ = overtime) on a quarters page (women's games from 2015-16). |
| `poss_num` | Int64 | Possession number within the game, stamped upstream by the play-by-play chain (parse_ncaa_bb_game_pbp). |
| `poss_team` | String | Name of the team in possession. |
| `home_1` | String | Home on-court player 1 of 5. The full variant sorts the five names alphabetically within the row, so a lineup always occupies the same columns; simple=True keeps on-court order. |
| `home_2` | String | Home on-court player 2 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `home_3` | String | Home on-court player 3 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `home_4` | String | Home on-court player 4 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `home_5` | String | Home on-court player 5 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `away_1` | String | Away on-court player 1 of 5. The full variant sorts the five names alphabetically within the row, so a lineup always occupies the same columns; simple=True keeps on-court order. |
| `away_2` | String | Away on-court player 2 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `away_3` | String | Away on-court player 3 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `away_4` | String | Away on-court player 4 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `away_5` | String | Away on-court player 5 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `home_score` | Int64 | Home team's score on the possession's first event row (the page's running score after that event). |
| `away_score` | Int64 | Away team's score on the possession's first event row (the page's running score after that event). |
| `pts` | Int64 | Points scored on the possession, summing shot_value (3, 2, or 1 for a free throw) over its made shots. |
| `is_assisted` | Int64 | Count of the possession's events that carry a second player (player_2), usually 0 or 1 -- a count, not a flag, kept from bigballR's get_possessions for parity. |
| `is_transition` | Int64 | 1 when the possession is a transition possession, else 0: its first event (a steal or a shot type, or a foul in the possessing team's favor) came within 10 seconds of the possession start and the previous possession ended on a terminal event. Null when any event of the possession has no flag. |
| `is_garbage_time` | Int64 | 1 when any event of the possession falls in garbage time, else 0. Garbage time starts at the first event with a margin of 25+ inside the last 10 minutes of regulation (or later), 20+ inside the last 5 or 15+ inside the last 2, while at most 3 of the two teams' 10 starters are on the floor, and lasts to the end of the game. Null when any event has no flag. |
| `start_event_type` | String | Event type of the play immediately before the possession's first event (what started it, e.g. a defensive rebound or a made basket). Null for a game's first possession (fix_cross_game_leak=True, the default). |
| `first_shot_time` | Int64 | Seconds into the possession (poss_length) at its first field-goal attempt; null when the possession had no shot. |
| `first_shot_type` | String | Event type of the possession's first field-goal attempt ("Layup", "Three Point Jumper", "Two Point Jumper", "Hook", "Dunk", "Tip In"); null when the possession had no shot. |
| `last_event_time` | Int64 | Seconds into the possession (poss_length) at its final event. |
| `last_event_type` | String | Event type of the possession's final event (e.g. a made shot, a turnover or a defensive rebound). |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_possession_seg import ncaa_mbb_possessions
poss = ncaa_mbb_possessions(pbp)
print(poss.shape)

# Simple points-per-possession variant

poss_pd = ncaa_mbb_possessions(pbp, simple=True, return_as_pandas=True)

# Pipeline next step (one line)

poss.group_by("poss_team").agg(pl.col("pts").mean())
```

### ncaa_mbb_shot_locations {#ncaa_mbb_shot_locations}

`ncaa_mbb_shot_locations(game_ids: 'Sequence[object]', *, fetcher: '_SupportsFetchGameBox | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | Any'`

Scrape MBB shot locations for one or more games (bigballR

`get_shot_locations`, `get_shot_locations.R:3-89`).

Fetches each game's `stats.ncaa.org/contests/{id}/box_score` page and
parses the embedded shot-chart JS through `parse_ncaa_bb_shots`.
NA ids are dropped up front (R `:5`); per-game "shots found" messages
go to the module logger (R `message`, `:69-70`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_ids` | `Sequence[object]` |  | NCAA contest ids; `None`/NaN entries are dropped. |
| `fetcher` | `_SupportsFetchGameBox \| None` | `None` | Optional injected fetcher exposing `fetch_game_box` (for tests/offline use). Defaults to a fresh `NcaaFetcher.with_browser()` context per call. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

All games' shots row-bound (zero-row `SHOTS_SCHEMA` frame when no ids survive or no charts are found).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `game_seconds` | Int64 | Seconds of game time elapsed since the opening tip when the event occurred, counting up through halves and any overtime. |
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |
| `shot_result` | String | Shot result ('Made' / 'Missed'). |
| `x` | Float64 | X. |
| `y` | Float64 | Y. |
| `shot_dist` | Float64 | Distance of the shot in feet, measured from the center of the basket the team is inferred to be shooting at. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_shots import ncaa_mbb_shot_locations
df = ncaa_mbb_shot_locations(["6470186", "6479639"])
print(df.shape)

# Offline with an injected fetcher

df = ncaa_mbb_shot_locations(["6470186"], fetcher=my_fetcher)

# Pipeline next step (one line)

df.group_by("team").agg(pl.col("shot_dist").mean()).head()
```

### ncaa_mbb_team_stats {#ncaa_mbb_team_stats}

`ncaa_mbb_team_stats(pbp: 'pl.DataFrame', *, include_transition: 'bool' = False, fix_tip_in: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Aggregate bigballR-contract play-by-play into per-team game stats.

Port of bigballR `get_team_stats` (`all_functions.R:2530-2538`): the
ten on-court columns are blanked so every row shares one "lineup", then
`get_lineups` (`ncaa_mbb_lineups`) runs per game and the lineup
key columns are dropped — yielding two rows (one per team) per game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract. May span multiple games. |
| `include_transition` | `bool` | `False` | When True, append the `_trans`/`_half` split surface plus `o_trans_pct`/`d_trans_pct`. |
| `fix_tip_in` | `bool` | `True` | When True (default), rim stats count the scrape engine's real `"Tip In"` vocabulary; `False` reproduces R's literal `"Tip-In"` bug for oracle parity. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with one row per team per game — `TEAM_STATS_COLUMNS` (73) or `TEAM_STATS_TRANSITION_COLUMNS` with `include_transition=True`. Games ordered by the Utf8 `game_id` byte sort (R's do() sorts a numeric ID — identical for equal-width ids), teams within a game byte-sorted. Empty input yields an empty frame with the documented schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `home` | String | Home. |
| `away` | String | Away record. |
| `team` | String | Team-side label or team identifier. |
| `mins` | Float64 | Minutes of game time covered by the team's play-by-play in the game. |
| `o_mins` | Float64 | Minutes the team spent on offense in the game. |
| `d_mins` | Float64 | Minutes the team spent on defense in the game. |
| `o_poss` | Float64 | Count of offensive possessions, counted from the play-by-play possession numbers where the team held the ball. |
| `d_poss` | Float64 | Count of defensive possessions, counted from the play-by-play possession numbers where the opponent held the ball. |
| `ortg` | Float64 | Offensive rating: points scored per 100 offensive possessions (pts / o_poss * 100), rounded to 3 decimals; 0 when undefined. |
| `drtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions (d_pts / d_poss * 100), rounded to 3 decimals; 0 when undefined. |
| `netrtg` | Float64 | Net rating: ortg minus drtg, computed from the unrounded ratings and then rounded to 3 decimals. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points scored by the opponent, i.e., points the team allowed. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Field-goal attempts by the opponent. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Field goals made by the opponent. |
| `tpa` | Float64 | Three-point field-goal attempts by the team. |
| `d_tpa` | Float64 | Three-point field-goal attempts by the opponent. |
| `tpm` | Float64 | Three-point field goals made by the team. |
| `d_tpm` | Float64 | Three-point field goals made by the opponent. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Free-throw attempts by the opponent. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Free throws made by the opponent. |
| `rima` | Float64 | Shot attempts at the rim by the team. Tip-ins are counted by default (fix_tip_in=True). |
| `d_rima` | Float64 | Shot attempts at the rim by the opponent. Tip-ins are counted by default (fix_tip_in=True). |
| `rimm` | Float64 | Made shots at the rim by the team. |
| `d_rimm` | Float64 | Made shots at the rim by the opponent. |
| `orb` | Float64 | Offensive rebounds grabbed by the team. |
| `d_orb` | Float64 | Offensive rebounds grabbed by the opponent. |
| `drb` | Float64 | Defensive rebounds grabbed by the team. |
| `d_drb` | Float64 | Defensive rebounds grabbed by the opponent. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocks recorded by the opponent, i.e., the team's shot attempts that were blocked. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Assists recorded by the opponent. |
| `e_poss` | Float64 | Estimated possessions: the average of each side's rounded FGA + weighted FTA - ORB + TO, using the college free-throw possession weight. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field-goal percentage as a fraction (d_fgm / d_fga), rounded to 3 decimals; 0 when undefined. |
| `tpp` | Float64 | Team three-point percentage as a fraction (tpm / tpa), rounded to 3 decimals; 0 when undefined. |
| `d_tpp` | Float64 | Opponent three-point percentage as a fraction (d_tpm / d_tpa), rounded to 3 decimals; 0 when undefined. |
| `ftp` | Float64 | Team free-throw percentage as a fraction (ftm / fta), rounded to 3 decimals; 0 when undefined. |
| `d_ftp` | Float64 | Opponent free-throw percentage as a fraction (d_ftm / d_fta), rounded to 3 decimals; 0 when undefined. |
| `efg_pct` | Float64 | Team effective field-goal percentage as a fraction ((fgm + 0.5 * tpm) / fga), rounded to 3 decimals. |
| `d_efg_pct` | Float64 | Opponent effective field-goal percentage as a fraction ((d_fgm + 0.5 * d_tpm) / d_fga), rounded to 3 decimals. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true-shooting percentage as a fraction ((d_pts / 2) / (d_fga + 0.475 * d_fta)), rounded to 3 decimals. |
| `rim_pct` | Float64 | Team field-goal percentage on shots at the rim as a fraction (rimm / rima), rounded to 3 decimals. |
| `d_rim_pct` | Float64 | Opponent field-goal percentage on shots at the rim as a fraction (d_rimm / d_rima), rounded to 3 decimals. |
| `mid_pct` | Float64 | Team mid-range percentage as a fraction: makes over attempts, where mid-range means field goals that are neither rim shots nor threes. |
| `d_mid_pct` | Float64 | Opponent mid-range percentage as a fraction: makes over attempts, where mid-range means field goals that are neither rim shots nor threes. |
| `tp_rate` | Float64 | Share of the team's field-goal attempts that were threes (tpa / fga), rounded to 3 decimals. |
| `d_tp_rate` | Float64 | Share of the opponent's field-goal attempts that were threes (d_tpa / d_fga), rounded to 3 decimals. |
| `rim_rate` | Float64 | Share of the team's field-goal attempts taken at the rim (rima / fga), rounded to 3 decimals. |
| `d_rim_rate` | Float64 | Share of the opponent's field-goal attempts taken at the rim (d_rima / d_fga), rounded to 3 decimals. |
| `mid_rate` | Float64 | Share of the team's field-goal attempts that were mid-range, i.e., (fga - rima - tpa) / fga, rounded to 3 decimals. |
| `d_mid_rate` | Float64 | Share of the opponent's field-goal attempts that were mid-range, i.e., (d_fga - d_rima - d_tpa) / d_fga, rounded to 3 decimals. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free-throw rate: opponent free-throw attempts per field-goal attempt (d_fta / d_fga), rounded to 3 decimals. |
| `ast_rate` | Float64 | Share of the team's made field goals that were assisted (ast / fgm), rounded to 3 decimals. |
| `d_ast_rate` | Float64 | Share of the opponent's made field goals that were assisted (d_ast / d_fgm), rounded to 3 decimals. |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per defensive possession (d_to / d_poss), rounded to 3 decimals. |
| `blk_rate` | Float64 | Share of the opponent's field-goal attempts blocked by the team (blk / d_fga), rounded to 3 decimals. |
| `o_blk_rate` | Float64 | Share of the team's field-goal attempts blocked by the opponent (d_blk / fga), rounded to 3 decimals. |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average length of an offensive possession in seconds (o_mins / o_poss * 60), rounded to 3 decimals. |
| `d_time_per_poss` | Float64 | Average length of a defensive possession in seconds (d_mins / d_poss * 60), rounded to 3 decimals. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_stats_agg import ncaa_mbb_team_stats
teams = ncaa_mbb_team_stats(pbp)
print(teams.shape)

# Transition splits, pandas out

df_pd = ncaa_mbb_team_stats(pbp, include_transition=True, return_as_pandas=True)

# Pipeline next step (one line)

teams.sort("netrtg", descending=True).head()
```
