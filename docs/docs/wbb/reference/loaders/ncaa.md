---
title: "WBB dataset loaders — NCAA (stats.ncaa.org): wbb"
sidebar_label: "NCAA (stats.ncaa.org): wbb"
sidebar_position: 2
description: "WBB dataset loaders — NCAA (stats.ncaa.org): wbb — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WBB dataset loaders — NCAA (stats.ncaa.org): wbb

## load_ncaa_wbb_rapm

Release: [ncaa_wbb_rapm](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_rapm) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_rapm/ncaa_wbb_rapm_{season}.parquet`
### Returns {#load_ncaa_wbb_rapm-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |
| `player_id` | String | Unique player identifier. |
| `person_id` | String | Unique player identifier (V3 endpoints). |
| `player` | String | Player name. |
| `team` | String | Team-side label or team identifier. |
| `orapm` | Float64 | Offensive regularized adjusted plus-minus: points contributed per 100 possessions on offense, adjusted for the other 9 players on the floor. |
| `drapm` | Float64 | Defensive regularized adjusted plus-minus: points prevented per 100 possessions on defense (higher is better defense), adjusted for the other 9 players on the floor. |
| `rapm_net` | Float64 | Net RAPM (orapm plus drapm): overall point contribution per 100 possessions. Verified against live data: rapm_net == orapm + drapm exactly. |
| `off_poss` | Int64 | Offensive possessions the player was on court for; the regression weight behind orapm. |
| `def_poss` | Int64 | Defensive possessions the player was on court for; the regression weight behind drapm. |
| `estimand` | String | Fit-scope tag for the RAPM model that produced this row (observed value: 'league', a Division I-wide fit) -- one row per player-season, not per estimand. |
| `orapm_se` | Float64 | Posterior standard error of orapm (per 100 possessions) from the ridge fit. |
| `drapm_se` | Float64 | Posterior standard error of drapm (per 100 possessions) from the ridge fit. |
| `rapm_net_se` | Float64 | Posterior standard error of rapm_net (per 100 possessions) from the ridge fit. |

```python
load_ncaa_wbb_rapm(seasons=2024)
```

## load_ncaa_wbb_pbp

Release: [ncaa_wbb_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_pbp/ncaa_wbb_pbp_{season}.parquet`

:::caution[Coverage]
stats.ncaa.org did not number free throws ("1 of 2") before 2018-19: none are numbered through 2018, about 29% in 2019 and 57% to 65% since. In the 2010 file event_type holds the whole sentence on most rows and poss_num is wrong, because it was built by an older parser; leave that season out until it is rebuilt. Older files being rebuilt one season at a time still lack the newer columns and name five of them is_fastbreak, is_from_turnover, is_paint, is_second_chance and ft_awarded instead of fast_break, from_turnover, points_in_paint, second_chance and free_throws_awarded.
:::

### Returns {#load_ncaa_wbb_pbp-returns}

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `game_time` | String | Game start time. |
| `game_seconds` | Int64 | Seconds of game time elapsed since the opening tip when the event occurred, counting up across periods. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `event_team` | String | Name of the team credited with the event, such as South Carolina. |
| `event_description` | String | Play-by-play text of the event, giving the player or team, the action and any details, such as Jennifer Aadland, 3pt jumpshot missed. |
| `player_1` | String | Name of the primary player credited on the event (shooter, fouler, rebounder, etc.), as scraped from stats.ncaa.org. |
| `player_2` | String | Name of the secondary player on the event (e.g., the assister or the player subbed for), when present. |
| `event_type` | String | Event / play type code (V2 PBP). |
| `event_result` | String | Outcome of the event, e.g. made or missed for shot attempts. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `event_length` | Int64 | Seconds elapsed between this event and the previous event in the game. |
| `poss_num` | Int64 | Sequential possession number within the game that the event belongs to. |
| `poss_team` | String | Name of the team in possession when the event occurred. |
| `poss_length` | Int64 | Duration of the enclosing possession in seconds. |
| `is_transition` | Boolean | Flag marking events that occurred in transition, within the opening seconds of the possession. |
| `home_1` | String | Name of the home team's on-floor player in lineup slot 1 for the event, from the substitution walk-forward. |
| `home_2` | String | Name of the home team's on-floor player in lineup slot 2 for the event, from the substitution walk-forward. |
| `home_3` | String | Name of the home team's on-floor player in lineup slot 3 for the event, from the substitution walk-forward. |
| `home_4` | String | Name of the home team's on-floor player in lineup slot 4 for the event, from the substitution walk-forward. |
| `home_5` | String | Name of the home team's on-floor player in lineup slot 5 for the event, from the substitution walk-forward. |
| `away_1` | String | Name of the away team's on-floor player in lineup slot 1 for the event, from the substitution walk-forward. |
| `away_2` | String | Name of the away team's on-floor player in lineup slot 2 for the event, from the substitution walk-forward. |
| `away_3` | String | Name of the away team's on-floor player in lineup slot 3 for the event, from the substitution walk-forward. |
| `away_4` | String | Name of the away team's on-floor player in lineup slot 4 for the event, from the substitution walk-forward. |
| `away_5` | String | Name of the away team's on-floor player in lineup slot 5 for the event, from the substitution walk-forward. |
| `status` | String | Status label. |
| `is_garbage_time` | Boolean | Flag marking events in garbage time under the score-margin and clock rule of the pbp builder. |
| `sub_deviate` | Int64 | Per-game count of substitution-tracking deviations found while walking lineups forward; nonzero flags imperfect substitution data. |
| `points_in_paint` | Int64 | 1 when the event's stats.ncaa.org (LiveStats) description carries the pointsinthepaint qualifier, else 0; null on a pre-LiveStats (V1) page, which has no qualifiers. Same flag as the NBA / WNBA CDN qualifier of that name. |
| `from_turnover` | Int64 | 1 when the description carries the fromturnover qualifier (the shot or free throw came off a turnover), else 0; null on a V1 page. |
| `second_chance` | Int64 | 1 when the description carries the 2ndchance qualifier (the shot or free throw came after an offensive rebound), else 0; null on a V1 page. |
| `fast_break` | Int64 | 1 when the description carries the fastbreak qualifier, else 0; null on a V1 page. The vendor's own tag, independent of is_transition, which bigballR derives from the possession's timing. |
| `in_penalty` | Int8 | On a foul row, 1 when the fouling team's team_fouls_period has reached the bonus (the 7th team foul of a half, the one-and-one; the 5th of a quarter), else 0; null on other rows and on every row of an unsplit 2009-10 page. stats.ncaa.org prints no penalty token, so this is counted, not read. |
| `foul_subtype` | String | The LiveStats foul type on a foul row, the lower-case token after "foul" (e.g., "personal", "offensive", "technical", "flagrant1"); null on every other row and on V1 pages. |
| `foul_descriptor` | String | The LiveStats qualifiers after the foul type, lower-case and ';'-joined in vendor order (e.g., "shooting", "oneandone", "looseball", "flagrant1", "classa", "looseball;oneandone"), without the free-throw count (free_throws_awarded) and the "Technical" repeated on coach / bench / admin fouls; null when the foul carries none, on other rows and on V1 pages. |
| `turnover_subtype` | String | The LiveStats turnover type on a turnover row, the lower-case token after "turnover" (e.g., "badpass", "lostball", "travel", "offensive", "shotclock"); null on every other row and on V1 pages. |
| `free_throws_awarded` | Int64 | Free throws a foul awards, read from its 1freethrow / 2freethrow / 3freethrow token; null when the foul row carries none (a one-and-one, or a foul with no free throws) and on non-foul rows. |
| `game_play_number` | Int64 | Number of the row within its game, 1 for the first, in the published order. |
| `order_repair` | String | Name of the order repair that moved the row: "oreb_after_missed_last_ft", an offensive rebound posted ahead of the missed last free throw it followed. Null on every other row. |
| `home_running_score` | Int64 | Home score after the row: home_score_rebuilt when score_source is "rebuilt", otherwise the score stats.ncaa.org posts. |
| `away_running_score` | Int64 | Away score after the row: away_score_rebuilt when score_source is "rebuilt", otherwise the score stats.ncaa.org posts. |
| `score_source` | String | Which score the game's running score uses: "rebuilt" when the score summed from the made shots ends on the line score, otherwise "ncaa", the posted score. One value per game. |
| `home_score_rebuilt` | Int64 | Home score after the row, summed from the made shots in the published order, so it never drops. It is not adjusted to the line score; score_source says whether it reaches it. Null in a game whose page parses no shot. |
| `away_score_rebuilt` | Int64 | Away score after the row, summed from the made shots in the published order, so it never drops. It is not adjusted to the line score; score_source says whether it reaches it. Null in a game whose page parses no shot. |
| `score_rebuilt_flag` | Boolean | True where the rebuilt home and away score differs from the posted one; null in a game whose page parses no shot. |
| `contest_id` | String | Game identifier issued by stats.ncaa.org. |
| `home_ncaa_team_id` | String | stats.ncaa.org team identifier for the home team. |
| `home_espn_team_id` | Int32 | ESPN home team id (NA for bart-only rows). |
| `away_ncaa_team_id` | String | stats.ncaa.org team identifier for the away team. |
| `away_espn_team_id` | Int32 | ESPN away team id (NA for bart-only rows). |
| `event_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team credited with the event. |
| `event_team_espn_team_id` | Int32 | ESPN team identifier of the team credited with the event, via the NCAA-to-ESPN crosswalk. |
| `poss_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team in possession. |
| `poss_team_espn_team_id` | Int32 | ESPN team identifier of the team in possession, via the NCAA-to-ESPN crosswalk. |
| `player_1_id` | String | stats.ncaa.org player identifier for player_1, resolved through the roster name matcher. |
| `player_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name for player_1. |
| `player_2_id` | String | stats.ncaa.org player identifier for player_2, resolved through the roster name matcher. |
| `player_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name for player_2. |
| `home_1_player_id` | String | stats.ncaa.org player identifier for the home slot-1 on-floor player. |
| `home_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-1 on-floor player. |
| `home_2_player_id` | String | stats.ncaa.org player identifier for the home slot-2 on-floor player. |
| `home_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-2 on-floor player. |
| `home_3_player_id` | String | stats.ncaa.org player identifier for the home slot-3 on-floor player. |
| `home_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-3 on-floor player. |
| `home_4_player_id` | String | stats.ncaa.org player identifier for the home slot-4 on-floor player. |
| `home_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-4 on-floor player. |
| `home_5_player_id` | String | stats.ncaa.org player identifier for the home slot-5 on-floor player. |
| `home_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-5 on-floor player. |
| `away_1_player_id` | String | stats.ncaa.org player identifier for the away slot-1 on-floor player. |
| `away_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-1 on-floor player. |
| `away_2_player_id` | String | stats.ncaa.org player identifier for the away slot-2 on-floor player. |
| `away_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-2 on-floor player. |
| `away_3_player_id` | String | stats.ncaa.org player identifier for the away slot-3 on-floor player. |
| `away_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-3 on-floor player. |
| `away_4_player_id` | String | stats.ncaa.org player identifier for the away slot-4 on-floor player. |
| `away_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-4 on-floor player. |
| `away_5_player_id` | String | stats.ncaa.org player identifier for the away slot-5 on-floor player. |
| `away_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-5 on-floor player. |
| `espn_game_id` | Int32 | ESPN game id (NA for bart-only rows). |
| `is_field_goal` | Boolean | True on a field-goal attempt, made or missed; False otherwise. |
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
| `is_assisted` | Boolean | True on a made field goal with an assister (player_2); False otherwise. |
| `is_blocked` | Boolean | True on a missed field goal that was blocked: a LiveStats shot carries the blocked token; on a V1 page the block is the next shot-or-block row, the other team's, in the same period and within 24 seconds. |
| `ft_number` | Int64 | Which free throw of the trip this attempt is (1 of 2, 2 of 2, etc.). |
| `ft_attempts` | Int64 | Total free throws in the trip this attempt belongs to. |
| `ft_kind` | String | Kind of free throw: 'technical' or 'flagrant' when a technical or flagrant foul shares its clock reading, else 'regular'; null off free throws and on a V1 page's regular free throws. |
| `foul_class` | String | Parsed category of the foul event (e.g. personal, offensive). |
| `is_shooting_foul` | Boolean | Flag marking the foul as a shooting foul. |
| `is_offensive_foul` | Boolean | True on an offensive foul; False on other fouls and off fouls; null on a V1 page's fouls. |
| `is_looseball_foul` | Boolean | Flag marking the foul as a loose-ball foul. |
| `turnover_type_std` | String | Canonical turnover type (the ESPN values): bad_pass, lost_ball, offensive_foul, traveling, out_of_bounds, shot_clock, ten_seconds, five_seconds, three_seconds, offensive_goaltending, lane_violation, dribbling (NCAA only: the vendor does not split double dribble, discontinued dribble and palming) or unspecified (the vendor's other, or no token); null off turnovers and on a V1 page's turnovers, which name no type. |
| `is_live_ball_turnover` | Boolean | True on a turnover the other team's steal ends: the next steal-or-turnover row is that steal (same period, within 24 seconds), or the previous one is that steal at most 3 seconds earlier (a V1 page sometimes logs the steal first) and no earlier turnover took it. A steal pairs with at most one turnover. |
| `is_one_and_one` | Boolean | Flag marking a bonus one-and-one free-throw trip. |
| `is_flagrant` | Boolean | Flag marking the foul as flagrant. |
| `is_technical` | Boolean | True on a technical foul (player, coach, bench or administrative); False otherwise; null on a V1 page's fouls. |
| `is_take_foul` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org has no take foul, so False on a LiveStats foul and off fouls; null on a V1 page's fouls. |
| `foul_tech_class` | String | Parsed technical-foul class for technical foul events, when present. |
| `possession_start_type` | String | How the row's possession began: period_start, or the last hand-over before its first row (after_made_fg, after_made_ft, after_live_ball_turnover, after_dead_ball_turnover, after_jump_ball, or after_def_rebound for a miss a player's rebound won, after_other_dead_ball when only a team rebound won it (out of bounds, an inbound); a technical or flagrant free throw hands nothing over, unless the other team's shooting or bonus foul shares its clock, since stats.ncaa.org labels by clock); after_other_dead_ball when none came since the previous possession began. A held ball opening the possession at a team rebound's clock (a tie-up on the rebound), or after no hand-over, is after_jump_ball. Null on a row in no possession, and on every row of an unsplit 2009-10 page. |
| `is_ato` | Boolean | True on every row of a possession that begins after a team timeout (not an official one) called between the hand-over and the possession's first field-goal attempt, free throw or turnover. Null on every row of an unsplit 2009-10 page. |
| `seconds_into_possession` | Float64 | Period-clock seconds since the possession began: since the hand-over (the period's start for period_start, from 20:00 for a half, 10:00 for a quarter, 5:00 for an overtime; the rebound when the possession's first row is a rebound that won a miss; the held ball that opened it). stats.ncaa.org keeps the winning rebound on the old possession, so after a miss this counts from the miss. Null on every row of an unsplit 2009-10 page. |
| `is_putback` | Boolean | True on an unassisted field-goal attempt whose previous attempt, rebound, free throw or timeout is a live offensive rebound in the same possession at most 3 seconds earlier (a dead ball since means an inbound came first). Null on every row of an unsplit 2009-10 page. |
| `is_and_one` | Boolean | True on a made field goal with a foul by the other team at its clock whose team shoots the next free throw alone (1 of 1, regular) within 5 seconds; False when that free throw is a technical or flagrant; null where it names no n of m (a V1 text page). Null on every row of an unsplit 2009-10 page. |
| `ft_trip_id` | Int32 | The free-throw trip, numbered 1, 2, ... in the game by its first row, on free-throw rows: one team's free throws each within 5 seconds of the last (the clock can run between them), the j-th 1 of m, 2 of m, ... of one kind and length making that trip j. Null off free throws. Null on every row of an unsplit 2009-10 page. |
| `ft_trip_kind` | String | The trip's kind: technical or flagrant (the free throw, or the last foul within 5 seconds, says so), and_one, away_from_play, shooting (the other team's foul at that clock is a shooting foul) or bonus (a classed non-shooting foul); null when the foul's class is unknown. Null on every row of an unsplit 2009-10 page. |
| `is_end_period_heave` | Boolean | Never True on stats.ncaa.org rows: the flag needs a shot typed a heave or a shot distance (ESPN), and stats.ncaa.org names no heave shot type and carries no distance. False on other attempts and off field goals; null on an attempt in the last 4 seconds with no shot type (a V1 text page). Null on every row of an unsplit 2009-10 page. |
| `is_clutch` | Boolean | True in the last 5:00 of regulation's last period (the second half, or the fourth quarter for women's quarters) or of an overtime, with the score within 5 points before the play. Null on every row of an unsplit 2009-10 page. |
| `team_fouls_period` | Int32 | On a foul row, the fouling team's team fouls in the half so far, this one included (the quarter in a women's quarters game; an overtime continues the second half's or fourth quarter's count). Every foul counts but a technical that is not a player's (Class A and contact dead-ball technicals count). Null on other rows and on every row of an unsplit 2009-10 page. |
| `is_foul_to_give` | Boolean | True on a non-shooting defensive foul (personal, take, loose ball, blocking, inbound; not a transition take or a clear path, which give free throws and the ball at any count) that leaves the fouling team short of the bonus, with a shot clock (30 seconds; 35 in a men's game from 1993-94 through 2014-15 when the page was parsed as men's, mens=True as the men's scrapers set it, and has a game_date; the 2015 NIT, CBI and CIT read 35 though they tried 30) or less left in the period. Null on every row of an unsplit 2009-10 page. |
| `is_intentional_foul` | Boolean | True on a non-shooting defensive foul by the trailing team, down 1 to 10 points before the play, in the last 60 seconds of regulation's last period or of an overtime (the foul to stop the clock; the officials' intentional foul is foul_class 'intentional'). Null on every row of an unsplit 2009-10 page. |
| `is_team_turnover` | Boolean | Flag marking a turnover charged to the team rather than an individual player. |
| `violation_type` | String | ESPN descriptor kept for a shared column set: always null, stats.ncaa.org logs violations as turnovers (turnover_type_std). |
| `timeout_type` | String | Type of timeout called (e.g. full, 30-second, media). |
| `challenge_outcome` | String | Outcome of a coach's challenge or video-review event, when present. |
| `is_ref_review` | Boolean | ESPN descriptor kept for a shared column set: stats.ncaa.org logs no referee-initiated review, so always False. |
| `challenge_timeout_retained` | Boolean | False off challenges; null on a challenge, since stats.ncaa.org does not say whether the challenger kept its timeout. |
| `is_offensive_rebound` | Boolean | True on an offensive rebound, including a deadball rebound whose LiveStats token says offensivedeadball; False on defensive rebounds and off rebounds; null on a V1 page's deadball rebounds, whose side is unrecorded. |
| `is_deadball_rebound` | Boolean | True on a deadball rebound row. |
| `is_team_play` | Boolean | True on a rebound, turnover, field goal or free throw credited to the team (player_1 TEAM, or the LiveStats team token). |
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |

```python
load_ncaa_wbb_pbp(seasons=2024)
```

## load_ncaa_wbb_schedule

Release: [ncaa_wbb_schedule](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_schedule) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_schedule/ncaa_wbb_schedule_{season}.parquet`
### Returns {#load_ncaa_wbb_schedule-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA contest identifier for the game, stored as a numeric string (e.g., "3728200"). |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |

```python
load_ncaa_wbb_schedule(seasons=2024)
```

## load_ncaa_wbb_player_box

Release: [ncaa_wbb_player_box](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_player_box) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_player_box/ncaa_wbb_player_box_{season}.parquet`
### Returns {#load_ncaa_wbb_player_box-returns}

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |
| `mins` | Float64 | Minutes played, derived from the lineup walk-forward through the play-by-play. |
| `o_poss` | Float64 | Offensive possessions the player was on the floor for. |
| `pts` | Float64 | Points scored. |
| `orb` | Float64 | Offensive rebounds. |
| `drb` | Float64 | Defensive rebounds. |
| `ast` | Float64 | Assists. |
| `stl` | Float64 | Steals. |
| `blk` | Float64 | Blocks. |
| `tov` | Float64 | Turnovers. |
| `pf` | Float64 | Personal fouls, added up from the plays. Through 2017-18, in most 2018-19 games and in a few later ones the NCAA writes a technical as a plain foul, so technicals are counted too. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `efg_pct` | Float64 | Effective field-goal percentage, weighting made threes at 1.5. |
| `fgm` | Float64 | Field goals made. |
| `fga` | Float64 | Field goal attempts. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `tpm` | Float64 | Three-point field goals made. |
| `tpa` | Float64 | Three-point field goals attempted. |
| `tp_pct` | Float64 | Three-point field-goal percentage. |
| `ftm` | Float64 | Free throws made. |
| `fta` | Float64 | Free throw attempts. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `rimm` | Float64 | Rim shots (dunks, layups, hooks, tip-ins) made. |
| `rima` | Float64 | Rim shots (dunks, layups, hooks, tip-ins) attempted. |
| `rim_pct` | Float64 | Field-goal percentage on rim attempts. |
| `midm` | Float64 | Mid-range (non-rim two-point) shots made. |
| `mida` | Float64 | Mid-range (non-rim two-point) shots attempted. |
| `mid_pct` | Float64 | Field-goal percentage on mid-range attempts. |
| `pbackm` | Float64 | Putbacks made — rim shots immediately following an offensive rebound. |
| `pbacka` | Float64 | Putbacks attempted — rim shots immediately following an offensive rebound. |
| `pback_pct` | Float64 | Field-goal percentage on putback attempts. |
| `blk_rim` | Float64 | Blocks recorded against opponent rim attempts. |
| `blk_mid` | Float64 | Blocks recorded against opponent mid-range attempts. |
| `blk_three` | Float64 | Blocks recorded against opponent three-point attempts. |
| `pct_fga_trans` | Float64 | Share of the player's field-goal attempts taken in transition. |
| `pct_tpa_trans` | Float64 | Share of all the player's field-goal attempts that were transition three-point attempts, as a 0-1 ratio (tpa_trans / fga). |
| `pct_rima_trans` | Float64 | Share of all the player's field-goal attempts that were transition rim attempts, as a 0-1 ratio (rima_trans / fga). |
| `pct_fgm_trans` | Float64 | Share of the player's field-goal makes that came in transition. |
| `pct_tpm_trans` | Float64 | Share of all the player's made field goals that were transition three-pointers, as a 0-1 ratio (tpm_trans / fgm). |
| `pct_rimm_trans` | Float64 | Share of all the player's made field goals that were transition rim makes, as a 0-1 ratio (rimm_trans / fgm). |
| `pct_fgm_ast` | Float64 | Share of the player's made field goals that were assisted. |
| `pct_tpm_ast` | Float64 | Share of the player's made threes that were assisted. |
| `pct_rimm_ast` | Float64 | Share of the player's made rim shots that were assisted. |
| `pts_trans` | Float64 | Points scored in transition possessions. |
| `orb_trans` | Float64 | Offensive rebounds in transition possessions. |
| `drb_trans` | Float64 | Defensive rebounds in transition possessions. |
| `ast_trans` | Float64 | Assists in transition possessions. |
| `stl_trans` | Float64 | Steals in transition possessions. |
| `blk_trans` | Float64 | Blocks in transition possessions. |
| `tov_trans` | Float64 | Turnovers in transition possessions. |
| `ts_pct_trans` | Float64 | True-shooting percentage in transition possessions. |
| `efg_pct_trans` | Float64 | Effective field-goal percentage in transition possessions. |
| `fgm_trans` | Float64 | Field goals made in transition possessions. |
| `fga_trans` | Float64 | Field goals attempted in transition possessions. |
| `fg_pct_trans` | Float64 | Field-goal percentage in transition possessions. |
| `tpm_trans` | Float64 | Three-pointers made in transition possessions. |
| `tpa_trans` | Float64 | Three-pointers attempted in transition possessions. |
| `tp_pct_trans` | Float64 | Three-point percentage in transition possessions. |
| `ftm_trans` | Float64 | Free throws made in transition possessions. |
| `fta_trans` | Float64 | Free throws attempted in transition possessions. |
| `ft_pct_trans` | Float64 | Free-throw percentage in transition possessions. |
| `rimm_trans` | Float64 | Rim shots made in transition possessions. |
| `rima_trans` | Float64 | Rim shots attempted in transition possessions. |
| `rim_pct_trans` | Float64 | Rim field-goal percentage in transition possessions. |
| `midm_trans` | Float64 | Mid-range shots made in transition possessions. |
| `mida_trans` | Float64 | Mid-range shots attempted in transition possessions. |
| `mid_pct_trans` | Float64 | Mid-range field-goal percentage in transition possessions. |
| `pts_half` | Float64 | Points scored in halfcourt possessions. |
| `orb_half` | Float64 | Offensive rebounds in halfcourt possessions. |
| `drb_half` | Float64 | Defensive rebounds in halfcourt possessions. |
| `ast_half` | Float64 | Assists in halfcourt possessions. |
| `stl_half` | Float64 | Steals in halfcourt possessions. |
| `blk_half` | Float64 | Blocks in halfcourt possessions. |
| `tov_half` | Float64 | Turnovers in halfcourt possessions. |
| `ts_pct_half` | Float64 | True-shooting percentage in halfcourt possessions. |
| `efg_pct_half` | Float64 | Effective field-goal percentage in halfcourt possessions. |
| `fgm_half` | Float64 | Field goals made in halfcourt possessions. |
| `fga_half` | Float64 | Field goals attempted in halfcourt possessions. |
| `fg_pct_half` | Float64 | Field-goal percentage in halfcourt possessions. |
| `tpm_half` | Float64 | Three-pointers made in halfcourt possessions. |
| `tpa_half` | Float64 | Three-pointers attempted in halfcourt possessions. |
| `tp_pct_half` | Float64 | Three-point percentage in halfcourt possessions. |
| `ftm_half` | Float64 | Free throws made in halfcourt possessions. |
| `fta_half` | Float64 | Free throws attempted in halfcourt possessions. |
| `ft_pct_half` | Float64 | Free-throw percentage in halfcourt possessions. |
| `rimm_half` | Float64 | Rim shots made in halfcourt possessions. |
| `rima_half` | Float64 | Rim shots attempted in halfcourt possessions. |
| `rim_pct_half` | Float64 | Rim field-goal percentage in halfcourt possessions. |
| `midm_half` | Float64 | Mid-range shots made in halfcourt possessions. |
| `mida_half` | Float64 | Mid-range shots attempted in halfcourt possessions. |
| `mid_pct_half` | Float64 | Mid-range field-goal percentage in halfcourt possessions. |
| `pts_ast` | Float64 | Points from the player's assisted field-goal makes. |
| `fgm_ast` | Float64 | Assisted field-goal makes. |
| `tpm_ast` | Float64 | Assisted three-point makes. |
| `rimm_ast` | Float64 | Assisted rim makes. |
| `midm_ast` | Float64 | Assisted mid-range makes. |
| `pts_unast` | Float64 | Points from the player's unassisted field-goal makes. |
| `efg_pct_unast` | Float64 | Effective field-goal percentage in the unassisted split (makes for which no assist was credited). |
| `fgm_unast` | Float64 | Field goals made in the unassisted split (makes for which no assist was credited). |
| `fga_unast` | Float64 | Field goals attempted in the unassisted split (makes for which no assist was credited). |
| `fg_pct_unast` | Float64 | Field-goal percentage in the unassisted split (makes for which no assist was credited). |
| `tpm_unast` | Float64 | Three-pointers made in the unassisted split (makes for which no assist was credited). |
| `tpa_unast` | Float64 | Three-pointers attempted in the unassisted split (makes for which no assist was credited). |
| `tp_pct_unast` | Float64 | Three-point percentage in the unassisted split (makes for which no assist was credited). |
| `rimm_unast` | Float64 | Rim shots made in the unassisted split (makes for which no assist was credited). |
| `rima_unast` | Float64 | Rim shots attempted in the unassisted split (makes for which no assist was credited). |
| `rim_pct_unast` | Float64 | Rim field-goal percentage in the unassisted split (makes for which no assist was credited). |
| `midm_unast` | Float64 | Mid-range shots made in the unassisted split (makes for which no assist was credited). |
| `mida_unast` | Float64 | Mid-range shots attempted in the unassisted split (makes for which no assist was credited). |
| `mid_pct_unast` | Float64 | Mid-range field-goal percentage in the unassisted split (makes for which no assist was credited). |
| `contest_id` | String | stats.ncaa.org contest (game) identifier for the game the box-score row belongs to, stored as a numeric string (e.g., "3728200"). |
| `home_ncaa_team_id` | String | stats.ncaa.org team identifier for the home team. |
| `home_espn_team_id` | Int32 | ESPN home team id (NA for bart-only rows). |
| `away_ncaa_team_id` | String | stats.ncaa.org team identifier for the away team. |
| `away_espn_team_id` | Int32 | ESPN away team id (NA for bart-only rows). |
| `team_ncaa_team_id` | String | stats.ncaa.org team identifier of the player's team. |
| `team_espn_team_id` | Int32 | ESPN team identifier of the player's team, via the NCAA-to-ESPN crosswalk. |
| `player_id` | String | Unique player identifier. |
| `clean_name` | String | Normalized (diacritics- and punctuation-cleaned) player name used to join across the NCAA datasets. |
| `espn_game_id` | Int32 | ESPN game id (NA for bart-only rows). |
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |

```python
load_ncaa_wbb_player_box(seasons=2024)
```

## load_ncaa_wbb_team_box

Release: [ncaa_wbb_team_box](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_team_box) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_team_box/ncaa_wbb_team_box_{season}.parquet`
### Returns {#load_ncaa_wbb_team_box-returns}

| col_name | type | description |
|---|---|---|
| `home` | String | Home. |
| `away` | String | Away record. |
| `team` | String | Team-side label or team identifier. |
| `mins` | Float64 | Minutes covered by the team's tracked lineups in the game. |
| `o_mins` | Float64 | Minutes spent on tracked offensive possessions. |
| `d_mins` | Float64 | Minutes spent on tracked defensive possessions. |
| `o_poss` | Float64 | Offensive possessions. |
| `d_poss` | Float64 | Defensive possessions. |
| `ortg` | Float64 | Offensive rating — points scored per 100 possessions. |
| `drtg` | Float64 | Defensive rating — points allowed per 100 possessions. |
| `netrtg` | Float64 | Net rating — offensive rating minus defensive rating. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points allowed. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Opponent field-goal attempts. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Opponent field goals made. |
| `tpa` | Float64 | Three-point attempts. |
| `d_tpa` | Float64 | Opponent three-point attempts. |
| `tpm` | Float64 | Three-pointers made. |
| `d_tpm` | Float64 | Opponent three-pointers made. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Opponent free-throw attempts. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Opponent free throws made. |
| `rima` | Float64 | Rim shots (dunks, layups, hooks, tip-ins) attempted. |
| `d_rima` | Float64 | Opponent rim shots attempted. |
| `rimm` | Float64 | Rim shots made. |
| `d_rimm` | Float64 | Opponent rim shots made. |
| `orb` | Float64 | Offensive rebounds. |
| `d_orb` | Float64 | Opponent offensive rebounds. |
| `drb` | Float64 | Defensive rebounds. |
| `d_drb` | Float64 | Opponent defensive rebounds. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Opponent blocks (own shots blocked). |
| `to` | Float64 | To. |
| `d_to` | Float64 | Opponent turnovers forced. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Opponent assists allowed. |
| `e_poss` | Float64 | Estimated possessions — the average of the team's and the opponent's raw possession counts. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field-goal percentage. |
| `tpp` | Float64 | Three-point percentage. |
| `d_tpp` | Float64 | Opponent three-point percentage. |
| `ftp` | Float64 | Free-throw percentage. |
| `d_ftp` | Float64 | Opponent free-throw percentage. |
| `efg_pct` | Float64 | Effective field-goal percentage, weighting made threes at 1.5. |
| `d_efg_pct` | Float64 | Opponent effective field-goal percentage. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true-shooting percentage. |
| `rim_pct` | Float64 | Field-goal percentage on rim attempts. |
| `d_rim_pct` | Float64 | Opponent field-goal percentage on rim attempts. |
| `mid_pct` | Float64 | Field-goal percentage on mid-range attempts. |
| `d_mid_pct` | Float64 | Opponent field-goal percentage on mid-range attempts. |
| `tp_rate` | Float64 | Three-point attempts as a share of field-goal attempts. |
| `d_tp_rate` | Float64 | Opponent three-point attempts as a share of their field-goal attempts. |
| `rim_rate` | Float64 | Rim attempts as a share of field-goal attempts. |
| `d_rim_rate` | Float64 | Opponent rim attempts as a share of their field-goal attempts. |
| `mid_rate` | Float64 | Mid-range attempts as a share of field-goal attempts. |
| `d_mid_rate` | Float64 | Opponent mid-range attempts as a share of their field-goal attempts. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free-throw attempts relative to their field-goal attempts. |
| `ast_rate` | Float64 | Share of the team's made field goals that were assisted. |
| `d_ast_rate` | Float64 | Share of opponent made field goals that were assisted. |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers as a share of their possessions (forced-turnover rate). |
| `blk_rate` | Float64 | Share of opponent two-point attempts the team blocked. |
| `o_blk_rate` | Float64 | Share of the team's own two-point attempts blocked by the opponent. |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average seconds per offensive possession. |
| `d_time_per_poss` | Float64 | Average seconds per defensive possession. |
| `contest_id` | String | stats.ncaa.org contest (game) identifier for the game, stored as a numeric string (e.g., "3728200"). |
| `home_ncaa_team_id` | String | stats.ncaa.org team identifier for the home team. |
| `home_espn_team_id` | Int32 | ESPN home team id (NA for bart-only rows). |
| `away_ncaa_team_id` | String | stats.ncaa.org team identifier for the away team. |
| `away_espn_team_id` | Int32 | ESPN away team id (NA for bart-only rows). |
| `team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team the row belongs to. |
| `team_espn_team_id` | Int32 | ESPN team identifier of the team, via the NCAA-to-ESPN crosswalk. |
| `espn_game_id` | Int32 | ESPN game id (NA for bart-only rows). |
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |

```python
load_ncaa_wbb_team_box(seasons=2024)
```

## load_ncaa_wbb_rosters

Release: [ncaa_wbb_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_rosters/ncaa_wbb_rosters_{season}.parquet`
### Returns {#load_ncaa_wbb_rosters-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |
| `games` | Int64 | Games played. |

```python
load_ncaa_wbb_rosters(seasons=2024)
```

## load_ncaa_wbb_team_rosters

Release: [ncaa_wbb_team_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_team_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_team_rosters/ncaa_wbb_team_rosters_{season}.parquet`
### Returns {#load_ncaa_wbb_team_rosters-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |
| `team_id` | String | Unique team identifier. |
| `team` | String | Team-side label or team identifier. |
| `player_id` | String | Unique player identifier. |
| `player` | String | Player name. |
| `clean_name` | String | Normalized (diacritics- and punctuation-cleaned) player name used to join across the NCAA datasets. |
| `name` | String | Display name. |
| `jersey` | String | Jersey number worn by the player. |
| `class` | String | College class / draft eligibility note. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `height` | String | Player height (string e.g. '6-2' or inches). |
| `ht_inches` | Int64 | Player height converted to total inches from the stats.ncaa.org roster listing. |
| `hometown` | String | Player hometown. |
| `high_school` | String | Name of the high school or secondary school the player attended, as listed on the roster. For international players this can be a foreign school. |
| `gp` | String | Games played. |
| `gs` | String | Games started. |

```python
load_ncaa_wbb_team_rosters(seasons=2024)
```

## load_ncaa_wbb_team_ids

Release: [ncaa_wbb_team_ids](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_team_ids) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_team_ids/ncaa_wbb_team_ids_{season}.parquet`
### Returns {#load_ncaa_wbb_team_ids-returns}

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `conference` | String | Filter players or teams by conference. |
| `id` | String | Unique play identification number |
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |

```python
load_ncaa_wbb_team_ids(seasons=2024)
```

## load_ncaa_wbb_possessions

Release: [ncaa_wbb_possessions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_possessions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_possessions/ncaa_wbb_possessions_{season}.parquet`
### Returns {#load_ncaa_wbb_possessions-returns}

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `poss_num` | Int64 | Sequential possession number within the game. |
| `poss_team` | String | Name of the team in possession. |
| `home_1` | String | Name of the home team's on-floor player in lineup slot 1 for the possession, from the substitution walk-forward. |
| `home_2` | String | Name of the home team's on-floor player in lineup slot 2 for the possession, from the substitution walk-forward. |
| `home_3` | String | Name of the home team's on-floor player in lineup slot 3 for the possession, from the substitution walk-forward. |
| `home_4` | String | Name of the home team's on-floor player in lineup slot 4 for the possession, from the substitution walk-forward. |
| `home_5` | String | Name of the home team's on-floor player in lineup slot 5 for the possession, from the substitution walk-forward. |
| `away_1` | String | Name of the away team's on-floor player in lineup slot 1 for the possession, from the substitution walk-forward. |
| `away_2` | String | Name of the away team's on-floor player in lineup slot 2 for the possession, from the substitution walk-forward. |
| `away_3` | String | Name of the away team's on-floor player in lineup slot 3 for the possession, from the substitution walk-forward. |
| `away_4` | String | Name of the away team's on-floor player in lineup slot 4 for the possession, from the substitution walk-forward. |
| `away_5` | String | Name of the away team's on-floor player in lineup slot 5 for the possession, from the substitution walk-forward. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `pts` | Int64 | Points scored. |
| `is_assisted` | Int64 | Count of the possession's events that carry an assisting second player (0, 1, rarely 2) -- a count, not a flag, kept from the R source for parity. |
| `is_transition` | Int64 | 1 for transition possessions, else 0. |
| `is_garbage_time` | Int64 | 1 for possessions in garbage time under the score-margin and clock rule, else 0. |
| `start_event_type` | String | Event type of the play immediately before the possession's first event (what started it, e.g. a defensive rebound or a made basket), not the possession's own first event. |
| `first_shot_time` | Int64 | Seconds into the possession (poss_length) at its first field-goal attempt; null when the possession had no shot. |
| `first_shot_type` | String | stats.ncaa.org event name of the possession's first field-goal attempt ("Layup", "Three Point Jumper", "Two Point Jumper", "Hook", "Dunk", "Tip In"); null when the possession had no shot. |
| `last_event_time` | Int64 | Seconds into the possession (poss_length) at its final event. |
| `last_event_type` | String | Event type that ended the possession (e.g., a made shot, turnover, or defensive rebound). |
| `contest_id` | String | stats.ncaa.org contest (game) identifier for the game the possession belongs to, stored as a numeric string (e.g., "3728200"). |
| `home_ncaa_team_id` | String | stats.ncaa.org team identifier for the home team. |
| `home_espn_team_id` | Int32 | ESPN home team id (NA for bart-only rows). |
| `away_ncaa_team_id` | String | stats.ncaa.org team identifier for the away team. |
| `away_espn_team_id` | Int32 | ESPN away team id (NA for bart-only rows). |
| `poss_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team in possession. |
| `poss_team_espn_team_id` | Int32 | ESPN team identifier of the team in possession, via the NCAA-to-ESPN crosswalk. |
| `home_1_player_id` | String | stats.ncaa.org player identifier for the home slot-1 on-floor player. |
| `home_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-1 on-floor player. |
| `home_2_player_id` | String | stats.ncaa.org player identifier for the home slot-2 on-floor player. |
| `home_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-2 on-floor player. |
| `home_3_player_id` | String | stats.ncaa.org player identifier for the home slot-3 on-floor player. |
| `home_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-3 on-floor player. |
| `home_4_player_id` | String | stats.ncaa.org player identifier for the home slot-4 on-floor player. |
| `home_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-4 on-floor player. |
| `home_5_player_id` | String | stats.ncaa.org player identifier for the home slot-5 on-floor player. |
| `home_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-5 on-floor player. |
| `away_1_player_id` | String | stats.ncaa.org player identifier for the away slot-1 on-floor player. |
| `away_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-1 on-floor player. |
| `away_2_player_id` | String | stats.ncaa.org player identifier for the away slot-2 on-floor player. |
| `away_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-2 on-floor player. |
| `away_3_player_id` | String | stats.ncaa.org player identifier for the away slot-3 on-floor player. |
| `away_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-3 on-floor player. |
| `away_4_player_id` | String | stats.ncaa.org player identifier for the away slot-4 on-floor player. |
| `away_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-4 on-floor player. |
| `away_5_player_id` | String | stats.ncaa.org player identifier for the away slot-5 on-floor player. |
| `away_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-5 on-floor player. |
| `espn_game_id` | Int32 | ESPN game id (NA for bart-only rows). |
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |

```python
load_ncaa_wbb_possessions(seasons=2024)
```

## load_ncaa_wbb_blended_rating

Release: [ncaa_wbb_blended_rating](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_blended_rating) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_blended_rating/ncaa_wbb_blended_rating_{season}.parquet`

:::caution[Coverage]
One blended rating for every women's college basketball player by season: points per 100 possessions against an average Division I player, from the box score and on-court results together, for offense, defense and both (higher is better in all three). One row per person per season, with or without a rating: has_rating is true from 1,000 possessions. person_id follows a player from season to season, with about 2 in 100 links missed; player_id and team_id are stats.ncaa.org ids, kept as text, and new every season. load_ncaa_wbb_rapm is a different rating that reads on-court results only, so don't rank the two together. Season is the ending year, so 2026 is 2025-26. The 2027 file is a snapshot of games through December 23, 2026 and is not updated daily.
:::

### Returns {#load_ncaa_wbb_blended_rating-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season as its 4-digit ending year (2026 = 2025-26). |
| `person_id` | String | Id that follows a player from season to season and team to team, linked by name, height and class on the rosters of consecutive seasons. A few links are missed (a skipped season, a namesake, a changed name), so about 2 in 100 returning players have a new id. A player no roster lists has an id made from the season, team and name instead ('name:2013:Brown:...'), good for that season only. |
| `player_id` | String | stats.ncaa.org player id. The site gives a player a new one every season; null when there is no roster entry for the player. |
| `player` | String | Player name, from the season's roster where it lists the player. |
| `team_id` | String | stats.ncaa.org team id, which is new every season. It is not an ESPN team id. |
| `team` | String | Team name on stats.ncaa.org. |
| `class` | String | Class that season as the roster lists it, for example 'Fr.' or 'Sr.'; '---' where the roster leaves it out, null when there is no roster entry. |
| `position` | String | Position that season as the roster lists it, for example 'G' or 'F'; empty text where the roster leaves it out, null when there is no roster entry. |
| `minutes` | Float64 | Minutes played in the season. |
| `off_poss` | Int64 | Offensive possessions the player was on the court for. |
| `def_poss` | Int64 | Defensive possessions the player was on the court for. |
| `has_rating` | Boolean | True when the player has a rating: at least 1,000 possessions, offense and defense together. |
| `offense` | Float64 | Points per 100 possessions the player adds on offense, against an average Division I player; higher is better. Null when has_rating is false. |
| `defense` | Float64 | Points per 100 possessions the player prevents on defense, against an average Division I player; higher is better here too. Null when has_rating is false. |
| `rating` | Float64 | offense plus defense: points per 100 possessions against an average Division I player, from the box score and on-court results together. A different rating from rapm_net in load_ncaa_wbb_rapm, which reads on-court results only. Null when has_rating is false. |
| `low_80` | Float64 | Low end of the 80 percent range for where the rating will stand at the end of the season in progress. Filled only in files built from February 1 to the end of March of that season; null in every file published in December 2026. |
| `high_80` | Float64 | High end of the same 80 percent range as low_80, null whenever low_80 is. |
| `team_rating` | Float64 | The team's own rating that season, in points per 100 possessions on the same scale; the same for every player on the team. |

```python
load_ncaa_wbb_blended_rating(seasons=2026)
```

## load_ncaa_wbb_lineups

Release: [ncaa_wbb_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_lineups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_lineups/ncaa_wbb_lineups_{season}.parquet`
### Returns {#load_ncaa_wbb_lineups-returns}

| col_name | type | description |
|---|---|---|
| `lineup_key` | String | Sorted player-code key identifying the five-player unit on the floor (hoop-explorer convention). |
| `date` | String | Date in YYYY-MM-DD format. |
| `location_type` | String | Whether the lineup's team was the Home or Away side in the game. |
| `team` | String | Team-side label or team identifier. |
| `team_year` | Int64 | Season year of the team-season the lineup row belongs to. |
| `opponent` | String | Opponent. |
| `lineup_id` | String | Sorted-name identifier of the five-player lineup, joined from the on-floor player names. |
| `start_min` | Float64 | Game minute at which the stint began. |
| `end_min` | Float64 | Game minute at which the stint ended. |
| `duration_mins` | Float64 | Length of the stint in minutes. |
| `player_1` | String | Name of the first player (in sorted order) of the five-player lineup. |
| `player_2` | String | Name of the second player (in sorted order) of the five-player lineup. |
| `player_3` | String | Name of the third player (in sorted order) of the five-player lineup. |
| `player_4` | String | Name of the fourth player (in sorted order) of the five-player lineup. |
| `player_5` | String | Name of the fifth player (in sorted order) of the five-player lineup. |
| `players_in` | String | Delimited names of the players substituted in at the start of the stint. |
| `players_out` | String | Delimited names of the players substituted out at the end of the stint. |
| `start_scored` | Int64 | Team points scored at the moment the stint began. |
| `start_allowed` | Int64 | Points allowed at the moment the stint began. |
| `end_scored` | Int64 | Team points scored at the moment the stint ended. |
| `end_allowed` | Int64 | Points allowed at the moment the stint ended. |
| `start_diff` | Int64 | Score margin (scored minus allowed) when the stint began. |
| `end_diff` | Int64 | Score margin (scored minus allowed) when the stint ended. |
| `player_count_error` | Null | Flag marking stints where the reconciled on-floor count was not exactly five players (all-null when clean). |
| `poss` | Int64 | Poss. |
| `pts` | Int64 | Points scored. |
| `plus_minus` | Int64 | Plus/minus point differential while on court. |
| `fga` | Int64 | Field goal attempts. |
| `fgm` | Int64 | Field goals made. |
| `rima` | Int64 | Rim shots (dunks, layups, hooks, tip-ins) attempted by the lineup during the stint. |
| `rimm` | Int64 | Rim shots made by the lineup during the stint. |
| `rim_ast` | Int64 | Assisted rim makes by the lineup during the stint. |
| `mida` | Int64 | Mid-range shots attempted by the lineup during the stint. |
| `midm` | Int64 | Mid-range shots made by the lineup during the stint. |
| `mid_ast` | Int64 | Assisted mid-range makes by the lineup during the stint. |
| `fg2a` | Int64 | Two-point field goals attempted by the lineup during the stint. |
| `fg2m` | Int64 | Two-point field goals made by the lineup during the stint. |
| `tpa` | Int64 | Three-pointers attempted by the lineup during the stint. |
| `tpm` | Int64 | Three-pointers made by the lineup during the stint. |
| `tp_ast` | Int64 | Assisted three-point makes by the lineup during the stint. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `orb` | Int64 | Offensive rebounds by the lineup during the stint. |
| `drb` | Int64 | Defensive rebounds by the lineup during the stint. |
| `to` | Int64 | To. |
| `stl` | Int64 | Steals. |
| `blk` | Int64 | Blocks. |
| `ast` | Int64 | Assists. |
| `foul` | Int64 | Fouls committed by the lineup during the stint. |
| `opp_poss` | Int64 | Opponent possessions while the lineup was on the floor during the stint. |
| `opp_pts` | Int64 | Opponent points. |
| `opp_plus_minus` | Int64 | Opponent scoring margin while the lineup was on the floor during the stint. |
| `opp_fga` | Int64 | Opponent field-goal attempts while the lineup was on the floor during the stint. |
| `opp_fgm` | Int64 | Opponent field goals made while the lineup was on the floor during the stint. |
| `opp_rima` | Int64 | Opponent rim shots attempted while the lineup was on the floor during the stint. |
| `opp_rimm` | Int64 | Opponent rim shots made while the lineup was on the floor during the stint. |
| `opp_rim_ast` | Int64 | Opponent assisted rim makes while the lineup was on the floor during the stint. |
| `opp_mida` | Int64 | Opponent mid-range shots attempted while the lineup was on the floor during the stint. |
| `opp_midm` | Int64 | Opponent mid-range shots made while the lineup was on the floor during the stint. |
| `opp_mid_ast` | Int64 | Opponent assisted mid-range makes while the lineup was on the floor during the stint. |
| `opp_fg2a` | Int64 | Opponent two-point attempts while the lineup was on the floor during the stint. |
| `opp_fg2m` | Int64 | Opponent two-point makes while the lineup was on the floor during the stint. |
| `opp_tpa` | Int64 | Opponent three-point attempts while the lineup was on the floor during the stint. |
| `opp_tpm` | Int64 | Opponent three-point makes while the lineup was on the floor during the stint. |
| `opp_tp_ast` | Int64 | Opponent assisted three-point makes while the lineup was on the floor during the stint. |
| `opp_fta` | Int64 | Opponent free-throw attempts while the lineup was on the floor during the stint. |
| `opp_ftm` | Int64 | Opponent free throws made while the lineup was on the floor during the stint. |
| `opp_orb` | Int64 | Opponent offensive rebounds while the lineup was on the floor during the stint. |
| `opp_drb` | Int64 | Opponent defensive rebounds while the lineup was on the floor during the stint. |
| `opp_to` | Int64 | Opponent turnovers while the lineup was on the floor during the stint. |
| `opp_stl` | Int64 | Opponent steals while the lineup was on the floor during the stint. |
| `opp_blk` | Int64 | Opponent blocks while the lineup was on the floor during the stint. |
| `opp_ast` | Int64 | Opponent assists while the lineup was on the floor during the stint. |
| `opp_foul` | Int64 | Opponent fouls committed while the lineup was on the floor during the stint. |
| `stint_num` | Int64 | Sequential on-floor stint number for the lineup within the game. |
| `contest_id` | String | Identifier of the game (contest) the lineup stint belongs to, stored as a numeric string (e.g., "3728200"). |
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |

```python
load_ncaa_wbb_lineups(seasons=2024)
```

## load_ncaa_wbb_matchup_stints

Release: [ncaa_wbb_matchup_stints](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_matchup_stints) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_matchup_stints/ncaa_wbb_matchup_stints_{season}.parquet`
### Returns {#load_ncaa_wbb_matchup_stints-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA contest identifier for the game the stint belongs to, stored as a numeric string (e.g., "3728200"). |
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `game_stint_num` | Int64 | Sequential stint number within the game, incremented at every substitution by either team. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `start_seconds` | Int64 | Elapsed game seconds at which the stint began. |
| `end_seconds` | Int64 | Elapsed game seconds at which the stint ended. |
| `duration_seconds` | Int64 | Duration of the lineup stint in seconds. |
| `matchup_key` | String | Combined home-plus-away lineup key identifying the ten-player matchup on the floor. |
| `home_lineup_key` | String | Sorted player-code key for the home five on the floor. |
| `away_lineup_key` | String | Sorted player-code key for the away five on the floor. |
| `home_lineup` | String | Delimited names of the home five on the floor during the stint. |
| `away_lineup` | String | Delimited names of the away five on the floor during the stint. |
| `end_home_score` | Int64 | Home team score when the stint ended. |
| `end_away_score` | Int64 | Away team score when the stint ended. |
| `n_events` | Int64 | Number of play-by-play events falling within the stint. |
| `n_possessions` | Int64 | Number of possessions falling within the stint. |
| `start_home_score` | Int64 | Home team score when the stint began. |
| `start_away_score` | Int64 | Away team score when the stint began. |
| `home_pts` | Int64 | Points scored by the home team during the stint. |
| `away_pts` | Int64 | Points scored by the away team during the stint. |
| `home_1` | String | Name of the home team's on-floor player in lineup slot 1 for the stint. |
| `home_2` | String | Name of the home team's on-floor player in lineup slot 2 for the stint. |
| `home_3` | String | Name of the home team's on-floor player in lineup slot 3 for the stint. |
| `home_4` | String | Name of the home team's on-floor player in lineup slot 4 for the stint. |
| `home_5` | String | Name of the home team's on-floor player in lineup slot 5 for the stint. |
| `away_1` | String | Name of the away team's on-floor player in lineup slot 1 for the stint. |
| `away_2` | String | Name of the away team's on-floor player in lineup slot 2 for the stint. |
| `away_3` | String | Name of the away team's on-floor player in lineup slot 3 for the stint. |
| `away_4` | String | Name of the away team's on-floor player in lineup slot 4 for the stint. |
| `away_5` | String | Name of the away team's on-floor player in lineup slot 5 for the stint. |

```python
load_ncaa_wbb_matchup_stints(seasons=2024)
```

## load_ncaa_wbb_metric_curves

Release: [ncaa_wbb_metric_curves](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_metric_curves) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_metric_curves/metric_curves_{season}.parquet`

:::caution[Coverage]
Field-goal percentage by shot distance in women's college basketball: one row per (league, team or player; distance bucket), built by sportsdataverse.analytics.metric_curves.metric_curves from the stats.ncaa.org shot charts (load_ncaa_wbb_shots). A team row's entity_id and a player row's team_id are ESPN team ids. A player row's entity_id is the stats.ncaa.org player id, which is new every season: ncaa_player_id in load_wbb_player_crosswalk maps it to ESPN. All ids are cast to Int64. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_ncaa_wbb_metric_curves-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the shot charts, as the year it ends in (2026 = 2025-26). |
| `entity_type` | String | Which aggregate the row is: "league", "team" or "player". |
| `entity_id` | Int64 | ESPN team id on a team row, the stats.ncaa.org player id on a player row (a new one every season), both Int64; null on the league row. |
| `entity_name` | String | NCAA team name on a team row, the shooter's name on a player row, null on the league row. |
| `team_id` | Int64 | ESPN team id (Int64) of the player's team; null on league and team rows (a team row's id is entity_id). |
| `id_source` | String | Whose player ids entity_id holds: always "ncaa" (stats.ncaa.org). |
| `metric` | String | Always "fg_pct_by_shot_distance". |
| `down` | Int64 | Null on every row; only the football curves of the shared contract use it. |
| `x_lo` | Float64 | Lower edge of the shot-distance bucket in feet, inclusive. |
| `x_hi` | Float64 | Upper edge of the shot-distance bucket in feet, exclusive. |
| `attempts` | Int64 | Field-goal attempts in the bucket. An empty bucket has no row. |
| `successes` | Int64 | Made field goals in the bucket. |
| `rate` | Float64 | Field-goal percentage in the bucket as a fraction, successes / attempts, with no smoothing. |
| `epa_per_att` | Float64 | Null on every row; only the football curves of the shared contract use it. |

```python
load_ncaa_wbb_metric_curves(seasons=2026)
```
