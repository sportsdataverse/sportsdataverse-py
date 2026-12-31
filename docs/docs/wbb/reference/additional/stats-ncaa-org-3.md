---
title: "Women's college basketball — additional Python functions — stats.ncaa.org: ncaa_wbb–select_matching"
sidebar_label: "stats.ncaa.org: ncaa_wbb–select_matching"
sidebar_position: 5
description: "Women's college basketball — additional Python functions — stats.ncaa.org: ncaa_wbb–select_matching — function reference in sdv-py, the SportsDataverse Python package."
---
# Women's college basketball — additional Python functions — stats.ncaa.org: ncaa_wbb–select_matching

### ncaa_wbb_join_pbp_shots {#ncaa_wbb_join_pbp_shots}

`ncaa_wbb_join_pbp_shots(pbp: 'pl.DataFrame', shots: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Attach WBB chart shots onto the pbp frame (pure delegation).

See `sportsdataverse.mbb.mbb_ncaa_shots.ncaa_mbb_join_pbp_shots`
for the matching rules (FG-only, within-second same-result sequence) and
the joined contract (the pbp columns plus five shot columns).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Snake_case pbp frame (`ncaa_wbb_play_by_play`). |
| `shots` | `DataFrame` |  | Shots frame from `ncaa_wbb_shot_locations`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

The pbp frame with shot columns attached (unmatched rows NA-filled).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `game_time` | String | Game start time. |
| `game_seconds` | Int64 | Elapsed game seconds at the event, counted from the opening tip through all earlier periods, including overtime. It is one of the keys that matches field-goal rows to chart shots. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `event_team` | String | Team the event is credited to, such as the side that took the shot or free throw, got the rebound or made the turnover. |
| `event_description` | String | Text of the play as logged on the stats.ncaa.org play-by-play page, including any LiveStats qualifiers. |
| `player_1` | String | Main player on the event, such as the player entering or leaving on a substitution row; team events can carry a team label instead. |
| `player_2` | String | Second player on the event; on a made field goal, the player credited with the assist, null when it was unassisted. |
| `event_type` | String | Event / play type code (V2 PBP). |
| `event_result` | String | Outcome of a shot attempt, 'made' or 'missed'. It is null on non-shot rows and is one of the keys matched to the chart's shot result. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `event_length` | Int64 | Game time attributed to the event, in seconds. |
| `poss_num` | Int64 | Number identifying the possession the event belongs to, shared by all events of that possession within the game. |
| `poss_team` | String | Team in possession of the ball for the possession the event belongs to. |
| `poss_length` | Int64 | Seconds elapsed in the possession at the time of the event. |
| `is_transition` | Boolean | True when the row belongs to a transition possession: its first event is a shot, a steal or a foul by the defense within 10 seconds of the previous event, and the possession before it ended normally. Adapted from bigballR. |
| `home_1` | String | First of the five home players listed on the court at the event. |
| `home_2` | String | Second of the five home players listed on the court at the event. |
| `home_3` | String | Third of the five home players listed on the court at the event. |
| `home_4` | String | Fourth of the five home players listed on the court at the event. |
| `home_5` | String | Fifth of the five home players listed on the court at the event. |
| `away_1` | String | First of the five away players listed on the court at the event. |
| `away_2` | String | Second of the five away players listed on the court at the event. |
| `away_3` | String | Third of the five away players listed on the court at the event. |
| `away_4` | String | Fourth of the five away players listed on the court at the event. |
| `away_5` | String | Fifth of the five away players listed on the court at the event. |
| `status` | String | Status label. |
| `is_garbage_time` | Boolean | True when the event took place in garbage time, the late stretch of a game whose outcome is already decided. |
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
| `shot_dist` | Float64 | Distance in feet from the charted shot location to the basket the team attacks in that period. The basket is the right one when at least 3 of the team's shots in the period have x > 50. Null on free throws, non-shot rows and field goals with no matching chart shot. |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_shots import ncaa_wbb_join_pbp_shots
joined = ncaa_wbb_join_pbp_shots(pbp, shots)
print(joined.shape)
```

### ncaa_wbb_player_stats {#ncaa_wbb_player_stats}

`ncaa_wbb_player_stats(pbp: 'pl.DataFrame', *, multi_games: 'bool' = False, simple: 'bool' = False, fix_tip_in: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Aggregate WBB play-by-play into per-player box stats (wbigballR `get_player_stats`).

Pure delegation to
`sportsdataverse.mbb.mbb_ncaa_stats_agg.ncaa_mbb_player_stats` —
see it for the algorithm and column contracts.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract (`ncaa_wbb_game_pbp` output). |
| `multi_games` | `bool` | `False` | Aggregate across games per (player, team) — the season-stat surface. |
| `simple` | `bool` | `False` | Return the reduced surface without the transition / assisted / putback / block-location splits. |
| `fix_tip_in` | `bool` | `True` | Count the real `"Tip In"` vocabulary (default); False reproduces R's `"Tip-In"` bug for oracle parity. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per player+team (+game when `multi_games=False`).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |
| `mins` | Float64 | Minutes the player was on the court, derived from the play-by-play's ten on-court lineup columns. |
| `o_poss` | Float64 | Offensive possessions played: the count of distinct possession numbers during which the player was on the court and the player's team had the ball. |
| `pts` | Float64 | Points scored. |
| `orb` | Float64 | Offensive rebounds credited to the player (count of "Offensive Rebound" events). |
| `drb` | Float64 | Defensive rebounds credited to the player (count of "Defensive Rebound" events). |
| `ast` | Float64 | Assists. |
| `stl` | Float64 | Steals. |
| `blk` | Float64 | Blocks. |
| `tov` | Float64 | Turnovers. |
| `pf` | Float64 | Personal fouls. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `efg_pct` | Float64 | Effective field-goal percentage as a 0-1 ratio, (fgm + 0.5 * tpm) / fga, rounded to 3 decimals. |
| `fgm` | Float64 | Field goals made. |
| `fga` | Float64 | Field goal attempts. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `tpm` | Float64 | Three-point field goals made by the player. |
| `tpa` | Float64 | Three-point field goals attempted by the player. |
| `tp_pct` | Float64 | Three-point percentage as a 0-1 ratio, tpm / tpa, rounded to 3 decimals. |
| `ftm` | Float64 | Free throws made. |
| `fta` | Float64 | Free throw attempts. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `rimm` | Float64 | Made field goals at the rim, i.e. made shots whose event type is a rim-shot type such as a tip-in. |
| `rima` | Float64 | Field-goal attempts at the rim, i.e. shots whose event type is a rim-shot type such as a tip-in. |
| `rim_pct` | Float64 | Rim field-goal percentage as a 0-1 ratio, rimm / rima, rounded to 3 decimals. |
| `midm` | Float64 | Made mid-range field goals, computed as fgm - tpm - rimm. |
| `mida` | Float64 | Mid-range field-goal attempts, computed as fga - tpa - rima. |
| `mid_pct` | Float64 | Mid-range field-goal percentage as a 0-1 ratio, midm / mida, rounded to 3 decimals. |
| `pbackm` | Float64 | Made putbacks: made rim shots whose preceding event in the player's own event sequence was an offensive rebound. |
| `pbacka` | Float64 | Putback attempts: rim shots whose preceding event in the player's own event sequence was an offensive rebound. |
| `pback_pct` | Float64 | Putback percentage as a 0-1 ratio, pbackm / pbacka, rounded to 3 decimals. |
| `blk_rim` | Float64 | Blocks by the player where the immediately preceding play-by-play row was a rim-type shot. |
| `blk_mid` | Float64 | Blocks by the player where the immediately preceding row in the play-by-play frame was a "Two Point Jumper". |
| `blk_three` | Float64 | Blocks by the player where the immediately preceding play-by-play row was a "Three Point Jumper". |
| `pct_fga_trans` | Float64 | Share of the player's field-goal attempts that came in transition, as a 0-1 ratio (fga_trans / fga). |
| `pct_tpa_trans` | Float64 | Share of all the player's field-goal attempts that were transition three-point attempts, as a 0-1 ratio (tpa_trans / fga). |
| `pct_rima_trans` | Float64 | Share of all the player's field-goal attempts that were transition rim attempts, as a 0-1 ratio (rima_trans / fga). |
| `pct_fgm_trans` | Float64 | Share of the player's made field goals that came in transition, as a 0-1 ratio (fgm_trans / fgm). |
| `pct_tpm_trans` | Float64 | Share of all the player's made field goals that were transition three-pointers, as a 0-1 ratio (tpm_trans / fgm). |
| `pct_rimm_trans` | Float64 | Share of all the player's made field goals that were transition rim makes, as a 0-1 ratio (rimm_trans / fgm). |
| `pct_fgm_ast` | Float64 | Share of the player's made field goals that were assisted, as a 0-1 ratio (fgm_ast / fgm). |
| `pct_tpm_ast` | Float64 | Share of the player's made threes that were assisted, as a 0-1 ratio (tpm_ast / tpm). |
| `pct_rimm_ast` | Float64 | Share of the player's made rim shots that were assisted, as a 0-1 ratio (rimm_ast / rimm). |
| `pts_trans` | Float64 | Points scored by the player on plays flagged as transition. |
| `orb_trans` | Float64 | Offensive rebounds by the player on plays flagged as transition. |
| `drb_trans` | Float64 | Defensive rebounds by the player on plays flagged as transition. |
| `ast_trans` | Float64 | Assists credited to the player (as the play's second player) on plays flagged as transition. |
| `stl_trans` | Float64 | Steals by the player on plays flagged as transition. |
| `blk_trans` | Float64 | Blocks by the player on plays flagged as transition. |
| `tov_trans` | Float64 | Turnovers by the player on plays flagged as transition. |
| `ts_pct_trans` | Float64 | True-shooting percentage on transition plays as a 0-1 ratio, (pts_trans / 2) / (fga_trans + 0.475 * fta_trans). |
| `efg_pct_trans` | Float64 | Effective field-goal percentage on transition plays as a 0-1 ratio, (fgm_trans + 0.5 * tpm_trans) / fga_trans. |
| `fgm_trans` | Float64 | Field goals made by the player on plays flagged as transition. |
| `fga_trans` | Float64 | Field goals attempted by the player on plays flagged as transition. |
| `fg_pct_trans` | Float64 | Field-goal percentage on transition plays as a 0-1 ratio, fgm_trans / fga_trans. |
| `tpm_trans` | Float64 | Three-pointers made by the player on plays flagged as transition. |
| `tpa_trans` | Float64 | Three-pointers attempted by the player on plays flagged as transition. |
| `tp_pct_trans` | Float64 | Three-point percentage on transition plays as a 0-1 ratio, tpm_trans / tpa_trans. |
| `ftm_trans` | Float64 | Free throws made by the player on plays flagged as transition. |
| `fta_trans` | Float64 | Free throws attempted by the player on plays flagged as transition. |
| `ft_pct_trans` | Float64 | Free-throw percentage on transition plays as a 0-1 ratio, ftm_trans / fta_trans. |
| `rimm_trans` | Float64 | Rim field goals made by the player on plays flagged as transition. |
| `rima_trans` | Float64 | Rim field-goal attempts by the player on plays flagged as transition. |
| `rim_pct_trans` | Float64 | Rim field-goal percentage on transition plays as a 0-1 ratio, rimm_trans / rima_trans. |
| `midm_trans` | Float64 | Mid-range field goals made in transition, computed as fgm_trans - tpm_trans - rimm_trans. |
| `mida_trans` | Float64 | Mid-range field-goal attempts in transition, computed as fga_trans - tpa_trans - rima_trans. |
| `mid_pct_trans` | Float64 | Mid-range field-goal percentage in transition as a 0-1 ratio, midm_trans / mida_trans. |
| `pts_half` | Float64 | Points scored by the player on half-court (non-transition) plays. |
| `orb_half` | Float64 | Offensive rebounds by the player on half-court (non-transition) plays. |
| `drb_half` | Float64 | Defensive rebounds by the player on half-court (non-transition) plays. |
| `ast_half` | Float64 | Assists credited to the player (as the play's second player) on half-court (non-transition) plays. |
| `stl_half` | Float64 | Steals by the player on half-court (non-transition) plays. |
| `blk_half` | Float64 | Blocks by the player on half-court (non-transition) plays. |
| `tov_half` | Float64 | Turnovers by the player on half-court (non-transition) plays. |
| `ts_pct_half` | Float64 | True-shooting percentage on half-court plays as a 0-1 ratio, (pts_half / 2) / (fga_half + 0.475 * fta_half). |
| `efg_pct_half` | Float64 | Effective field-goal percentage on half-court plays as a 0-1 ratio, (fgm_half + 0.5 * tpm_half) / fga_half. |
| `fgm_half` | Float64 | Field goals made by the player on half-court (non-transition) plays. |
| `fga_half` | Float64 | Field goals attempted by the player on half-court (non-transition) plays. |
| `fg_pct_half` | Float64 | Field-goal percentage on half-court plays as a 0-1 ratio, fgm_half / fga_half. |
| `tpm_half` | Float64 | Three-pointers made by the player on half-court (non-transition) plays. |
| `tpa_half` | Float64 | Three-pointers attempted by the player on half-court (non-transition) plays. |
| `tp_pct_half` | Float64 | Three-point percentage on half-court plays as a 0-1 ratio, tpm_half / tpa_half. |
| `ftm_half` | Float64 | Free throws made by the player on half-court (non-transition) plays. |
| `fta_half` | Float64 | Free throws attempted by the player on half-court (non-transition) plays. |
| `ft_pct_half` | Float64 | Free-throw percentage on half-court plays as a 0-1 ratio, ftm_half / fta_half. |
| `rimm_half` | Float64 | Rim field goals made by the player on half-court (non-transition) plays. |
| `rima_half` | Float64 | Rim field-goal attempts by the player on half-court (non-transition) plays. |
| `rim_pct_half` | Float64 | Rim field-goal percentage on half-court plays as a 0-1 ratio, rimm_half / rima_half. |
| `midm_half` | Float64 | Mid-range field goals made in the half court, computed as fgm_half - tpm_half - rimm_half. |
| `mida_half` | Float64 | Mid-range field-goal attempts in the half court, computed as fga_half - tpa_half - rima_half. |
| `mid_pct_half` | Float64 | Mid-range field-goal percentage in the half court as a 0-1 ratio, midm_half / mida_half. |
| `pts_ast` | Float64 | Points the player scored on made shots that carried an assisting second player. |
| `fgm_ast` | Float64 | Assisted field goals made by the player, i.e. made shots with an assisting second player. |
| `tpm_ast` | Float64 | Assisted three-pointers made by the player. |
| `rimm_ast` | Float64 | Assisted rim field goals made by the player. |
| `midm_ast` | Float64 | Assisted mid-range field goals made, computed as fgm_ast - tpm_ast - rimm_ast. |
| `pts_unast` | Float64 | Points the player scored with no assisting second player recorded, including made free throws. |
| `efg_pct_unast` | Float64 | Effective field-goal percentage on shots with no assisting player as a 0-1 ratio, (fgm_unast + 0.5 * tpm_unast) / fga_unast. |
| `fgm_unast` | Float64 | Unassisted field goals made by the player, i.e. made shots with no assisting second player. |
| `fga_unast` | Float64 | Field-goal attempts with no assisting second player recorded; this includes every missed shot. |
| `fg_pct_unast` | Float64 | Field-goal percentage on shots with no assisting player as a 0-1 ratio, fgm_unast / fga_unast. |
| `tpm_unast` | Float64 | Unassisted three-pointers made by the player. |
| `tpa_unast` | Float64 | Three-point attempts with no assisting second player recorded; this includes every missed three. |
| `tp_pct_unast` | Float64 | Three-point percentage on attempts with no assisting player as a 0-1 ratio, tpm_unast / tpa_unast. |
| `rimm_unast` | Float64 | Unassisted rim field goals made by the player. |
| `rima_unast` | Float64 | Rim attempts with no assisting second player recorded; this includes every missed rim shot. |
| `rim_pct_unast` | Float64 | Rim field-goal percentage on attempts with no assisting player as a 0-1 ratio, rimm_unast / rima_unast. |
| `midm_unast` | Float64 | Unassisted mid-range field goals made, computed as fgm_unast - tpm_unast - rimm_unast. |
| `mida_unast` | Float64 | Mid-range attempts with no assisting player recorded, computed as fga_unast - tpa_unast - rima_unast. |
| `mid_pct_unast` | Float64 | Mid-range field-goal percentage on attempts with no assisting player as a 0-1 ratio, midm_unast / mida_unast. |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_stats_agg import ncaa_wbb_player_stats
stats = ncaa_wbb_player_stats(pbp)
print(stats.shape)
```

### ncaa_wbb_possessions {#ncaa_wbb_possessions}

`ncaa_wbb_possessions(pbp: 'pl.DataFrame', *, simple: 'bool' = False, fix_cross_game_leak: 'bool' = True, drop_unknown_players: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Aggregate WBB play-by-play into one row per possession (wbigballR `get_possessions`).

Pure delegation to
`sportsdataverse.mbb.mbb_ncaa_possession_seg.ncaa_mbb_possessions`
— see it for the algorithm, the 28/17-column contracts, and the fixed-vs-
faithful flag convention.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract (`ncaa_wbb_game_pbp` output). |
| `simple` | `bool` | `False` | Return only the 17-column possession/points frame. |
| `fix_cross_game_leak` | `bool` | `True` | When True (default, and the CORRECT behavior), window the `start_event_type` lag with `.over("game_id")` so a game's first possession does not inherit the previous game's last event. When False, reproduce R's ungrouped `dplyr::lag` (`all_functions.R:3698`). Parity tests pass False. |
| `drop_unknown_players` | `bool` | `False` | When False (default), keep a possession whose five is not fully known, with the unknown slots null. When True, drop it as R does (`all_functions.R:3719-3723`). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per possession.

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
from sportsdataverse.wbb.wbb_ncaa_possession_seg import ncaa_wbb_possessions
poss = ncaa_wbb_possessions(pbp)
print(poss.shape)

# Faithful (R-buggy) start-event lag

poss = ncaa_wbb_possessions(pbp, fix_cross_game_leak=False)
```

### ncaa_wbb_shot_locations {#ncaa_wbb_shot_locations}

`ncaa_wbb_shot_locations(game_ids: 'Sequence[object]', *, season: 'object | None' = None, fetcher: 'Any | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Scrape WBB shot locations for one or more games.

Same driver as
`sportsdataverse.mbb.mbb_ncaa_shots.ncaa_mbb_shot_locations` with
the WBB `period_model` for the game's era bound — see the mbb sibling for
the parse algorithm and the `~sportsdataverse.mbb.mbb_ncaa_shots.SHOTS_SCHEMA`
contract. The default is the quarters model: stats.ncaa.org shot locations
only exist from 2019 (rules/wbb.yaml#wbb-2019-ncaa-stats-shot-locations),
so unlike `~sportsdataverse.wbb.wbb_ncaa_game_pbp.ncaa_wbb_game_pbp`
there is no page inference; `season` resolves the model through
`sportsdataverse.scrape.ncaa.parse.wbb_period_model` (halves through
2014-15, quarters from 2015-16, rules/wbb.yaml#wbb-2016-four-quarters).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_ids` | `Sequence[object]` |  | NCAA contest ids; `None`/NaN entries are dropped. |
| `season` | `object \| None` | `None` | Season as an ending year (`2015`) or span (`"2014-15"`); applies to every game in `game_ids`. `None` binds quarters. |
| `fetcher` | `Any \| None` | `None` | Optional injected fetcher exposing `fetch_game_box` (tests/offline). Defaults to a fresh `NcaaFetcher.with_browser()` context per call. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

All games' shots row-bound (zero-row schema frame when none found).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `game_seconds` | Int64 | Cumulative game clock at the time of the shot, in seconds elapsed since the start of the game. |
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |
| `shot_result` | String | Shot result ('Made' / 'Missed'). |
| `x` | Float64 | X. |
| `y` | Float64 | Y. |
| `shot_dist` | Float64 | Distance of the shot from the center of the basket, in feet, with the target basket inferred for each game, team and period. |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_shots import ncaa_wbb_shot_locations
shots = ncaa_wbb_shot_locations(["5722355"])
print(shots.shape)
```

### ncaa_wbb_team_roster {#ncaa_wbb_team_roster}

`ncaa_wbb_team_roster(team_id: 'int | None' = None, *, team: 'str | None' = None, season: 'str | None' = None, fetcher: 'NcaaFetcher | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Scrape a women's team roster from stats.ncaa.org.

Port of wbigballR `get_team_roster` with name resolution fixed to the
WBB crosswalk (see the module docstring). The roster parser itself is
league-agnostic; algorithm detail:
`sportsdataverse.mbb.mbb_ncaa_schedule.ncaa_mbb_team_roster`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| None` | `None` | stats.ncaa.org team id (changes every season). |
| `team` | `str \| None` | `None` | School name, e.g. `"South Carolina"`. |
| `season` | `str \| None` | `None` | Season string, e.g. `"2024-25"`; required with `team`. |
| `fetcher` | `NcaaFetcher \| None` | `None` | Injectable `~sportsdataverse.mbb.mbb_ncaa_fetch. NcaaFetcher`; defaults to a fresh browser-transport fetcher. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per player — see `~sportsdataverse.mbb.mbb_ncaa_schedule.parse_ncaa_bb_team_roster` for the column contract.

| col_name | type | description |
|---|---|---|
| `gp` | String | Games played. |
| `gs` | String | Games started. |
| `jersey` | String | Jersey number worn by the player. |
| `name` | String | Display name. |
| `class` | String | College class / draft eligibility note. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `height` | String | Player height (string e.g. '6-2' or inches). |
| `hometown` | String | Player hometown. |
| `high_school` | String | High school the player attended, taken as text from the roster page's High School column. |
| `player` | String | Player name. |
| `clean_name` | String | Player's display name exactly as shown on the stats.ncaa.org roster page. It duplicates `name` and is kept alongside the normalized `player` join key. |
| `ht_inches` | Int64 | Player height as a whole number of inches. |
| `player_id` | String | Unique player identifier. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Neither `team_id` nor a resolvable `team`/`season` pair was given. |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_schedule import ncaa_wbb_team_roster
df = ncaa_wbb_team_roster(team="South Carolina", season="2024-25")
print(df.select("jersey", "player", "ht_inches").head())
```

### ncaa_wbb_team_schedule {#ncaa_wbb_team_schedule}

`ncaa_wbb_team_schedule(team_id: 'int | None' = None, *, team: 'str | None' = None, season: 'str | None' = None, fetcher: 'NcaaFetcher | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Scrape a women's team's season schedule from stats.ncaa.org.

Port of wbigballR `get_team_schedule` with name resolution fixed to the
WBB crosswalk (see the module docstring). Algorithm detail:
`sportsdataverse.mbb.mbb_ncaa_schedule.ncaa_mbb_team_schedule`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| None` | `None` | stats.ncaa.org team id (changes every season). |
| `team` | `str \| None` | `None` | School name, e.g. `"South Carolina"`. |
| `season` | `str \| None` | `None` | Season string, e.g. `"2024-25"`; required with `team`. |
| `fetcher` | `NcaaFetcher \| None` | `None` | Injectable `~sportsdataverse.mbb.mbb_ncaa_fetch. NcaaFetcher`; defaults to a fresh browser-transport fetcher. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per scheduled game — see `~sportsdataverse.mbb.mbb_ncaa_schedule.parse_ncaa_bb_team_schedule` for the column contract.

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away` | String | Away record. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `box_id` | String | Game identifier from stats.ncaa.org, always the same value as `game_id`. |
| `game_id` | String | Unique game identifier. |
| `is_neutral` | Boolean | True when the game was played at a neutral site. |
| `detail` | String | Detail. |
| `attendance` | Int64 | Reported attendance. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Neither `team_id` nor a resolvable `team`/`season` pair was given. |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_schedule import ncaa_wbb_team_schedule
df = ncaa_wbb_team_schedule(team="South Carolina", season="2024-25")
print(df.shape)
```

### ncaa_wbb_team_stats {#ncaa_wbb_team_stats}

`ncaa_wbb_team_stats(pbp: 'pl.DataFrame', *, include_transition: 'bool' = False, fix_tip_in: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Aggregate WBB play-by-play into per-team game stats (wbigballR `get_team_stats`).

Pure delegation to
`sportsdataverse.mbb.mbb_ncaa_stats_agg.ncaa_mbb_team_stats` — see
it for the algorithm and column contract.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract (`ncaa_wbb_game_pbp` output). |
| `include_transition` | `bool` | `False` | Append the `_trans`/`_half` split surface. |
| `fix_tip_in` | `bool` | `True` | Count the real `"Tip In"` vocabulary (default); False reproduces R's `"Tip-In"` bug for oracle parity. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team per game.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `home` | String | Home. |
| `away` | String | Away record. |
| `team` | String | Team-side label or team identifier. |
| `mins` | Float64 | Minutes played by the team in the game. |
| `o_mins` | Float64 | Minutes the team spent on offense in the game. |
| `d_mins` | Float64 | Minutes the team spent on defense in the game. |
| `o_poss` | Float64 | Count of the team's offensive possessions in the game, counted from distinct play-by-play possession numbers. |
| `d_poss` | Float64 | Count of the opponent's offensive possessions (the team's defensive possessions) in the game. |
| `ortg` | Float64 | Offensive rating: points scored per 100 offensive possessions (pts / o_poss * 100), rounded to 3 decimals; 0 when undefined. |
| `drtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions (d_pts / d_poss * 100), rounded to 3 decimals; 0 when undefined. |
| `netrtg` | Float64 | Net rating: offensive rating minus defensive rating, computed from the unrounded ratings and then rounded to 3 decimals. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points scored by the opponent in the game. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Field goal attempts by the opponent. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Field goals made by the opponent. |
| `tpa` | Float64 | Three-point field-goal attempts by the team. |
| `d_tpa` | Float64 | Three-point field goal attempts by the opponent. |
| `tpm` | Float64 | Three-point field goals made by the team. |
| `d_tpm` | Float64 | Three-point field goals made by the opponent. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Free throw attempts by the opponent. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Free throws made by the opponent. |
| `rima` | Float64 | Shots attempted at the rim by the team, counted from rim-type shot events such as layups, dunks and tip-ins. |
| `d_rima` | Float64 | Shots attempted at the rim by the opponent, counted from rim-type shot events such as layups, dunks and tip-ins. |
| `rimm` | Float64 | Shots made at the rim by the team. |
| `d_rimm` | Float64 | Shots made at the rim by the opponent. |
| `orb` | Float64 | Offensive rebounds grabbed by the team. |
| `d_orb` | Float64 | Offensive rebounds by the opponent. |
| `drb` | Float64 | Defensive rebounds grabbed by the team. |
| `d_drb` | Float64 | Defensive rebounds by the opponent. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocks by the opponent. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Assists by the opponent. |
| `e_poss` | Float64 | Estimated possessions: the average of the team's and the opponent's rounded FGA + weighted FTA - ORB + TO possession estimates. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field-goal percentage as a fraction (d_fgm / d_fga), rounded to 3 decimals; 0 when undefined. |
| `tpp` | Float64 | Team three-point percentage as a fraction (tpm / tpa), rounded to 3 decimals; 0 when undefined. |
| `d_tpp` | Float64 | Opponent three-point percentage as a fraction (d_tpm / d_tpa), rounded to 3 decimals; 0 when undefined. |
| `ftp` | Float64 | Team free-throw percentage as a fraction (ftm / fta), rounded to 3 decimals; 0 when undefined. |
| `d_ftp` | Float64 | Opponent free-throw percentage as a fraction (d_ftm / d_fta), rounded to 3 decimals; 0 when undefined. |
| `efg_pct` | Float64 | Team effective field-goal percentage, (fgm + 0.5 * tpm) / fga, rounded to 3 decimals; 0 when undefined. |
| `d_efg_pct` | Float64 | Opponent effective field-goal percentage, (d_fgm + 0.5 * d_tpm) / d_fga, rounded to 3 decimals; 0 when undefined. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true-shooting percentage, (d_pts / 2) / (d_fga + 0.475 * d_fta), rounded to 3 decimals; 0 when undefined. |
| `rim_pct` | Float64 | Team field-goal percentage on rim attempts as a fraction (rimm / rima), rounded to 3 decimals; 0 when undefined. |
| `d_rim_pct` | Float64 | Opponent field-goal percentage on rim attempts as a fraction (d_rimm / d_rima), rounded to 3 decimals; 0 when undefined. |
| `mid_pct` | Float64 | Team mid-range field-goal percentage: (fgm - rimm - tpm) / (fga - rima - tpa), rounded to 3 decimals; 0 when undefined. |
| `d_mid_pct` | Float64 | Opponent mid-range field-goal percentage: (d_fgm - d_rimm - d_tpm) / (d_fga - d_rima - d_tpa), rounded to 3 decimals; 0 when undefined. |
| `tp_rate` | Float64 | Share of the team's field-goal attempts that were threes (tpa / fga), rounded to 3 decimals. |
| `d_tp_rate` | Float64 | Share of the opponent's field-goal attempts that were threes (d_tpa / d_fga), rounded to 3 decimals. |
| `rim_rate` | Float64 | Share of the team's field-goal attempts taken at the rim (rima / fga), rounded to 3 decimals. |
| `d_rim_rate` | Float64 | Share of the opponent's field-goal attempts taken at the rim (d_rima / d_fga), rounded to 3 decimals. |
| `mid_rate` | Float64 | Share of the team's field-goal attempts that were mid-range, (fga - rima - tpa) / fga, rounded to 3 decimals. |
| `d_mid_rate` | Float64 | Share of the opponent's field-goal attempts that were mid-range, (d_fga - d_rima - d_tpa) / d_fga, rounded to 3 decimals. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free-throw rate: free throws attempted per field-goal attempt (d_fta / d_fga), rounded to 3 decimals. |
| `ast_rate` | Float64 | Share of the team's made field goals that were assisted (ast / fgm), rounded to 3 decimals. |
| `d_ast_rate` | Float64 | Share of the opponent's made field goals that were assisted (d_ast / d_fgm), rounded to 3 decimals. |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per defensive possession (d_to / d_poss), rounded to 3 decimals; 0 when undefined. |
| `blk_rate` | Float64 | Team blocks per opponent field-goal attempt (blk / d_fga), rounded to 3 decimals. |
| `o_blk_rate` | Float64 | Share of the team's field-goal attempts blocked by the opponent (d_blk / fga), rounded to 3 decimals. |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average length of the team's offensive possessions in seconds (o_mins / o_poss * 60), rounded to 3 decimals. |
| `d_time_per_poss` | Float64 | Average length of the opponent's possessions in seconds (d_mins / d_poss * 60), rounded to 3 decimals. |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_stats_agg import ncaa_wbb_team_stats
team = ncaa_wbb_team_stats(pbp)
print(team.shape)
```

### phase1_shot_event_enrichment {#phase1_shot_event_enrichment}

`phase1_shot_event_enrichment(sorted_very_raw_events: 'list[tuple[int, ShotEvent]]', second_half_override: 'set[int] | None' = None) -> 'list[ShotEvent]'`

The court-geometry enrichment pass: ascending time, coordinate

transform + geo synthesis, and the self-correcting side-flip re-run
(`ShotEventParser.phase1_shot_event_enrichment`).

For each shot: compute the ascending game time, decide (from
`is_team_shooting_left_to_start` + which half the period falls in)
whether the shot's side needs flipping, run `transform_shot_location`
to get both the believed-correct and alternative (mirrored) locations,
keep whichever is closer to the basket (a >1.2x distance advantage for
the "alternative" wins, or ANY shot taken with <0.1 min left on the
clock always keeps the original -- a half-court heave near the buzzer
is plausible, so the tie-break favors trusting the raw geometry there),
then synthesize a lat/lon.

After all shots are processed, if any period had >=6 shots AND more than
75% of them came back implausibly long-distance (>50ft), the whole pass
re-runs ONCE with those periods' orientation flipped (the self-correcting
part) -- `second_half_override` is `None` on the initial call and a
non-`None` set on the one allowed retry, preventing infinite recursion.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sorted_very_raw_events` | `list[tuple[int, ShotEvent]]` |  | The chronologically-sorted (period, shot) pairs from `parse_shot_html`, pre-geometry-transform. |
| `second_half_override` | `set[int] \| None` | `None` | The set of periods whose `second_half_switch` orientation should be inverted (the self-correction re-run's input); `None` on the first call. |

**Returns**

The fully court-geometry-enriched shots, in the same order as `sorted_very_raw_events`.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_shot_parser import phase1_shot_event_enrichment
shots = phase1_shot_event_enrichment([(1, very_raw_shot)])
```

### playwright_transport {#playwright_transport}

`playwright_transport(*, headless_new: 'bool' = True, challenge_wait_ms: 'int' = 8000, nav_timeout_ms: 'int' = 45000, user_agent: 'str | None' = None, solve_attempts: 'int' = 3, relaunch_backoff: 'float' = 2.0) -> '_PlaywrightTransport'`

Build the **suggested** stats.ncaa.org game-detail scraping transport.

Drives a real Chromium via Playwright in Chrome's new-headless mode
(`--headless=new`) to clear the Akamai `bm-verify` challenge that
`curl_cffi` cannot, then serves raw server HTML for the 5a-5e parsers.
Playwright is a **lazy optional import** (not a hard dependency); a clear
`ImportError` fires on first use if it is missing.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `headless_new` | `bool` | `True` | Use `--headless=new` (real-GPU render, no window) -- the default and the proven-working mode. `False` runs old headless (`headless_shell`), which Akamai flags -- avoid. |
| `challenge_wait_ms` | `int` | `8000` | Milliseconds to let the bm-verify sensor run after the first navigation. |
| `nav_timeout_ms` | `int` | `45000` | Per-navigation timeout. |
| `user_agent` | `str \| None` | `None` | Override the Chrome UA string. |
| `solve_attempts` | `int` | `3` |  |
| `relaunch_backoff` | `float` | `2.0` |  |

**Returns**

A stateful, callable `FetchTransport` reusing one browser for the session. Close it when done (it is a context manager, has `close()`, and registers an `atexit` safety net).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher
with NcaaFetcher.with_browser() as fetcher:
    pbp = fetcher.fetch_game_pbp("1613299")               # raw PBP HTML
    box = fetcher.fetch_game_individual_stats("1613299")  # raw box HTML
# -> feed to get_box_lineup / create_lineup_data (mbb_ncaa_*_parser)
```

### remove_diacritics {#remove_diacritics}

`remove_diacritics(fragment: 'str') -> 'str'`

Strip diacritical marks, e.g. `"Juhász"` -> `"Juhasz"`

(NFD normalization then removal of the
combining-diacritical-marks block).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `fragment` | `str` |  | Any string (a full player name or a name fragment). |

**Returns**

The string with combining marks removed.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_stints import remove_diacritics
print(remove_diacritics("Dorka Juhász"))  # "Dorka Juhasz"
```

### reorder_and_reverse {#reorder_and_reverse}

`reorder_and_reverse(reversed_partial_events: 'Iterable[PlayByPlayEvent]') -> 'list[PlayByPlayEvent]'`

Orders same-minute play-by-play events so subs never enclose the plays

they logically precede/follow.

Groups consecutive events sharing the same `min` into a block (the
input arrives in descending/reverse-chronological order, so blocks are
discovered and internally accumulated in reverse too), then -- for any
block containing a sub -- reorders it via `_order_minute`: events
referencing a subbed-OUT player (or scoring no higher than the sub) land
in a pre-sub group, the subs themselves come next (in ascending-score
order), and events referencing a subbed-IN player (or scoring higher
than the sub) land in a trailing post-sub group. Free-throw attempts
sharing the sub's inferred "direction" (team vs. opponent, inferred from
the nearest preceding shot/FT/foul) are pulled into the pre-sub group
unless the shooter is one of the players being subbed in. Blocks with no
sub are returned unchanged apart from the initial score-based sort.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `reversed_partial_events` | `Iterable[PlayByPlayEvent]` |  | Events for one lineup event, in reverse-chronological (descending-time) order -- the natural order encountered walking play-by-play text bottom-up. |

**Returns**

The same events, forward-chronological (ascending time), with each same-minute block internally reordered so no sub encloses a play it logically shouldn't.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_models import Score
from sportsdataverse.mbb.mbb_ncaa_stints import (
    OtherTeamEvent,
    SubInEvent,
    reorder_and_reverse,
)
events = [
    SubInEvent(0.4, Score(0, 0), "player1"),
    OtherTeamEvent(0.4, Score(0, 0), "rebound"),
]
reorder_and_reverse(events)
# [OtherTeamEvent(...), SubInEvent(...)]
```

### reset_config {#reset_config}

`reset_config() -> 'NcaaFetchConfig'`

Reset the active config to its env-var-derived defaults.

**Returns**

The live singleton, now holding the env-var-derived defaults again.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_fetch import update_config, reset_config
update_config(timeout=5)
reset_config()
```

### right_kind_of_shot {#right_kind_of_shot}

`right_kind_of_shot(shot: 'ShotEvent', pbp_event: 'MiscGameEvent', strict: 'bool') -> 'bool'`

Whether `pbp_event`'s shot type is compatible with `shot`'s

distance and make/miss (`ShotEnrichmentUtils.right_kind_of_shot`).

The distance-in-the-data is approximate, so exact 2-vs-3 discrimination is
impossible; this only rules out the *obvious* mismatches (a clearly-short
shot matched to a 3, or vice versa) and always requires make/miss
agreement.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shot` | `ShotEvent` |  | The shot being enriched (`pts`/`dist` read). |
| `pbp_event` | `MiscGameEvent` |  | The candidate play-by-play event. |
| `strict` | `bool` |  | If `True`, also apply the distance gate; if `False`, only the make/miss agreement is required. |

**Returns**

`True` if the event could plausibly be this shot.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_pbp_glue import right_kind_of_shot
right_kind_of_shot(shot, pbp_event, strict=True)
```

### run_iterative_adjustment_with_hca {#run_iterative_adjustment_with_hca}

`run_iterative_adjustment_with_hca(teams: 'Sequence[TeamDetail]', team_by_name: 'dict[str, TeamDetail]', fields: 'Sequence[str]', league_averages: 'LeagueAverages', poss_splits: 'dict[str, PossessionSplits]', *, max_iterations: 'int' = 100, tolerance: 'float' = 1e-06) -> 'IterationResult'`

Iterative SoS + HCA fixed-point solver (`runIterativeAdjustmentWithHCA`, `ts:306-527`).

Each iteration (Jacobi -- all teams read the *previous* iteration's
adjustments, then commit together):

1. Per team/field, adjust every game
   `adj_game = raw_game * (league / (opp_adj +/- hca))` and take the
   weighted mean; a field with no valid games keeps its current value.
2. Re-estimate per-field HCA from home/away possession-imbalance residuals
   `hca = sum((raw - pred) * |imbalance|) / sum(|imbalance|)` over teams
   with `|imbalance| >= IMBALANCE_MIN`.

Stops when the max per-team/field change drops below `tolerance` or after
`max_iterations` sweeps (the HCA re-estimate still runs on the final
sweep). The cross-guard on the per-game branch, the asymmetric residual
prediction, and the cross-named opponent strengths are all preserved -- see
the module docstring's landmine list.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `teams` | `Sequence[TeamDetail]` |  | The teams to solve over. |
| `team_by_name` | `dict[str, TeamDetail]` |  | `{team_name: team_detail}` for opponent lookup. |
| `fields` | `Sequence[str]` |  | The stat fields to solve. |
| `league_averages` | `LeagueAverages` |  | Output of `compute_league_averages_from_per_game`. |
| `poss_splits` | `dict[str, PossessionSplits]` |  | `{team_name:` `PossessionSplits` `}`. |
| `max_iterations` | `int` | `100` | Iteration cap (default `MAX_ITERATIONS`; pin to `1` to inspect a single sweep). |
| `tolerance` | `float` | `1e-06` | Convergence tolerance (default `TOLERANCE`). |

**Returns**

An `IterationResult` (`adj_values`, `hca_per_field`).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_strength import (
    STRENGTH_ADJUSTED_FIELDS,
    compute_league_averages_from_per_game,
    compute_possession_splits,
    run_iterative_adjustment_with_hca,
)

by_name = {t["team_name"]: t for t in teams}
league = compute_league_averages_from_per_game(teams)
splits = {t["team_name"]: compute_possession_splits(t) for t in teams}
result = run_iterative_adjustment_with_hca(
    teams, by_name, STRENGTH_ADJUSTED_FIELDS, league, splits,
)
print(result.hca_per_field["3p"]["hca_off"])
```

### select_contains {#select_contains}

`select_contains(root: 'Tag', selector: 'str', text: 'str') -> 'list[Tag]'`

JSoup `root.select(sel + ":contains(text)")`: candidates whose full

text (own + every descendant's) case-insensitively CONTAINS `text` as
a plain substring -- **not** a regex (see the module
docstring's "Critical divergence" note).

JSoup's `:contains()` is documented case-insensitive substring
containment; soupsieve's `:-soup-contains()` (the non-deprecated
spelling of its `:contains()`) is case-SENSITIVE, with no
case-insensitive variant of its own. Reproducing JSoup's actual
semantics therefore needs this helper rather than `:-soup-contains()`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `root` | `Tag` |  | The element to search within. |
| `selector` | `str` |  | A plain (soupsieve-legal) CSS selector for the structural part of the match (everything before `:contains`). |
| `text` | `str` |  | The plain substring each candidate's collapsed text must case-insensitively contain. |

**Returns**

Every `selector` match whose `jsoup_text` case-insensitively contains `text`, in document order.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_html import parse_html, select_contains
soup = parse_html("<td>game date:</td><td>Location:</td>")
select_contains(soup, "td", "Game Date:")  # [<td>game date:</td>]
```

### select_matching {#select_matching}

`select_matching(root: 'Tag', selector: 'str', regex: 'str') -> 'list[Tag]'`

JSoup `root.select(sel + ":matches(regex)")`: candidates whose full

text (own + every descendant's) matches `regex`.

Soupsieve has no `:matches()` pseudo-class equivalent, so this runs the
plain structural `selector` first, then filters by `re.search`
over each candidate's `jsoup_text` (own text plus descendants',
matching JSoup's `:matches()` semantics -- as opposed to
`select_matching_own`'s own-text-only `:matchesOwn()`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `root` | `Tag` |  | The element to search within. |
| `selector` | `str` |  | A plain (soupsieve-legal) CSS selector. |
| `regex` | `str` |  | The pattern each candidate's collapsed text must `re.search`-match. |

**Returns**

Every `selector` match whose `jsoup_text` contains a `regex` match, in document order.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_html import parse_html, select_matching
soup = parse_html("<div><p>Home Team</p><p>Away Team</p></div>")
select_matching(soup, "p", r"^Home")  # [<p>Home Team</p>]
```

### select_matching_own {#select_matching_own}

`select_matching_own(root: 'Tag', selector: 'str', regex: 'str') -> 'list[Tag]'`

JSoup `root.select(sel + ":matchesOwn(regex)")`: candidates whose

OWN text only (excluding descendant elements' text) matches `regex`.

JSoup's `Element.ownText()` walks only the element's direct
`TextNode` children, not text nested inside child elements -- the
same distinction bs4 draws between a tag's direct
`bs4.NavigableString` children and its full `.get_text()`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `root` | `Tag` |  | The element to search within. |
| `selector` | `str` |  | A plain (soupsieve-legal) CSS selector. |
| `regex` | `str` |  | The pattern each candidate's own (whitespace-collapsed) text must `re.search`-match. |

**Returns**

Every `selector` match whose own text contains a `regex` match, in document order.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_html import parse_html, select_matching_own
soup = parse_html('<div class="card-header">Coach <b>Info</b></div>')
select_matching_own(soup, "div.card-header", r"^Coach")
# [<div class="card-header">Coach <b>Info</b></div>]
```
