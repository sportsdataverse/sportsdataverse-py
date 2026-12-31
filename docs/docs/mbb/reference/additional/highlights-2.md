---
title: "Men's college basketball — additional Python functions — Highlights: ncaa_mbb"
sidebar_label: "Highlights: ncaa_mbb"
sidebar_position: 2
description: "Men's college basketball — additional Python functions — Highlights: ncaa_mbb — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — Highlights: ncaa_mbb

### ncaa_mbb_play_by_play {#ncaa_mbb_play_by_play}

`ncaa_mbb_play_by_play(game_ids: 'Sequence[object]', *, fetcher: '_SupportsFetchGamePbp | None' = None, return_as_pandas: 'bool' = False, errors: "Literal['raise', 'skip']" = 'raise') -> 'pl.DataFrame | Any'`

Scrape many MBB games' play-by-play (bigballR `get_play_by_play`).

Ports `bigballR/R/all_functions.R:1857-1897`: drops missing ids, shares
one fetcher session across games, retries each empty/failed game once
(except a page the format guard rejected: its layout cannot change on a
re-fetch), row-binds the survivors, and logs the removed ids.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_ids` | `Sequence[object]` |  | NCAA contest ids; `None`/NaN entries and non-integral floats (`6470186.5`) are dropped, an integral float (`6470186.0`) is read as `"6470186"`. |
| `fetcher` | `_SupportsFetchGamePbp \| None` | `None` | Optional injected fetcher exposing `fetch_game_pbp`. Defaults to one shared `NcaaFetcher.with_browser()` context. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |
| `errors` | `Literal['raise', 'skip']` | `'raise'` | `"raise"` (default): a failed fetch (a ban, an exhausted proxy pool, an uncleared challenge) raises `AssetFetchError`. `"skip"`: it is dropped like a missing game, and the frame gains a `scrape_status` column -- `"ok"` on every play row, plus one row per dropped game (`game_id` and why: `fetch_failed: ...`, `no_data: ...`, `request_error: ...`, `parse_failed: ...`, `unsupported_layout: <format>` for a page in a layout the parser does not read, or `empty`). |

**Returns**

Row-bound play-by-play for every game that scraped successfully (zero-row contract frame when none did). A missing game or a page the parser cannot read is dropped and logged (bigballR parity).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `game_time` | String | Game start time. |
| `game_seconds` | Int64 | Seconds elapsed since the start of the game at the time of the event. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `event_team` | String | Name of the team the event is credited to, matching the home or away team name. |
| `event_description` | String | Play text from the stats.ncaa.org page, with the assist's text appended after a hyphen when an assist is merged into the shot row. |
| `player_1` | String | Primary player credited with the event, such as the shooter on a shot or the player entering or leaving on a substitution; team events carry a team label instead. |
| `player_2` | String | Player credited with the assist on the shot; null when no assist is attached to the event. |
| `event_type` | String | Event / play type code (V2 PBP). |
| `event_result` | String | Outcome of a shot attempt, `made` or `missed`. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `event_length` | Int64 | Seconds elapsed since the previous event, or since the start of the game for the first event. |
| `poss_num` | Int64 | Sequential number of the possession the event belongs to, counted across the whole game. |
| `poss_team` | String | Name of the team in possession of the ball for the event's possession. |
| `poss_length` | Int64 | Seconds elapsed in the possession through this event, a running total of `event_length` within `poss_num`. |
| `is_transition` | Boolean | True when the row belongs to a transition possession: its first event is a shot, a steal or a foul by the defense within 10 seconds of the previous event, and the possession before it ended normally. Adapted from bigballR. |
| `home_1` | String | Player in the first slot of the home team's five-player on-court lineup for the event. |
| `home_2` | String | Player in the second slot of the home team's five-player on-court lineup for the event. |
| `home_3` | String | Player in the third slot of the home team's five-player on-court lineup for the event. |
| `home_4` | String | Player in the fourth slot of the home team's five-player on-court lineup for the event. |
| `home_5` | String | Player in the fifth slot of the home team's five-player on-court lineup for the event. |
| `away_1` | String | Player in the first slot of the away team's five-player on-court lineup for the event. |
| `away_2` | String | Player in the second slot of the away team's five-player on-court lineup for the event. |
| `away_3` | String | Player in the third slot of the away team's five-player on-court lineup for the event. |
| `away_4` | String | Player in the fourth slot of the away team's five-player on-court lineup for the event. |
| `away_5` | String | Fifth listed of the five away team players on the court at the time of the play. |
| `status` | String | Status label. |
| `is_garbage_time` | Boolean | True from the first play that meets the garbage-time condition through the rest of the game. |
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
from sportsdataverse.mbb.mbb_ncaa_game_pbp import ncaa_mbb_play_by_play
df = ncaa_mbb_play_by_play(["6470186", "6479639"])
print(df.shape)

# Pipeline next step (one line)

df.group_by("game_id").len()
```

### ncaa_mbb_team_roster {#ncaa_mbb_team_roster}

`ncaa_mbb_team_roster(team_id: 'int | None' = None, *, team: 'str | None' = None, season: 'str | None' = None, fetcher: 'NcaaFetcher | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Scrape a men's team roster from stats.ncaa.org.

Port of bigballR `get_team_roster`. The `player` column is the
normalized `FIRST.LAST` key that byte-matches the play-by-play name
normalization, so roster<->pbp joins line up.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| None` | `None` | stats.ncaa.org team id (changes every season). |
| `team` | `str \| None` | `None` | School name, e.g. `"Illinois"`. |
| `season` | `str \| None` | `None` | Season string, e.g. `"2025-26"`; required with `team`. |
| `fetcher` | `NcaaFetcher \| None` | `None` | Injectable `~sportsdataverse.mbb.mbb_ncaa_fetch. NcaaFetcher`; defaults to a fresh browser-transport fetcher. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per player -- see `parse_ncaa_bb_team_roster` for the column contract.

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
| `high_school` | String | High school the player attended, as listed in the High School column of the stats.ncaa.org roster page (whitespace-collapsed cell text). |
| `player` | String | Player name. |
| `clean_name` | String | Raw player display name copied unchanged from the roster's Name column, kept alongside the normalized FIRST.LAST player key. |
| `ht_inches` | Int64 | Player height converted to total inches, derived from the roster's height text. |
| `player_id` | String | Unique player identifier. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Neither `team_id` nor a resolvable `team`/`season` pair was given. |

**Example**

```python
from sportsdataverse.mbb import ncaa_mbb_team_roster
df = ncaa_mbb_team_roster(team="Illinois", season="2025-26")
print(df.select("jersey", "player", "ht_inches").head())
```

### ncaa_mbb_team_schedule {#ncaa_mbb_team_schedule}

`ncaa_mbb_team_schedule(team_id: 'int | None' = None, *, team: 'str | None' = None, season: 'str | None' = None, fetcher: 'NcaaFetcher | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Scrape a men's team's season schedule from stats.ncaa.org.

Port of bigballR `get_team_schedule`. Give either the season-specific
`team_id` or a `team` + `season` pair (resolved through the bundled
men's crosswalk).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| None` | `None` | stats.ncaa.org team id (changes every season) -- the number in the team page URL. |
| `team` | `str \| None` | `None` | School name, e.g. `"Illinois"` (not the mascot form). |
| `season` | `str \| None` | `None` | Season string, e.g. `"2025-26"`; required with `team`. |
| `fetcher` | `NcaaFetcher \| None` | `None` | Injectable `~sportsdataverse.mbb.mbb_ncaa_fetch. NcaaFetcher`; defaults to a fresh browser-transport fetcher (stats.ncaa.org blocks plain HTTP clients). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per scheduled game -- see `parse_ncaa_bb_team_schedule` for the column contract.

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away` | String | Away record. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `box_id` | String | Game identifier from stats.ncaa.org, always the same value as `game_id`. |
| `game_id` | String | Unique game identifier. |
| `is_neutral` | Boolean | True when the schedule lists the game as played at a neutral site. |
| `detail` | String | Detail. |
| `attendance` | Int64 | Reported attendance. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Neither `team_id` nor a resolvable `team`/`season` pair was given. |

**Example**

```python
import polars as pl
from sportsdataverse.mbb import ncaa_mbb_team_schedule
df = ncaa_mbb_team_schedule(team="Illinois", season="2025-26")
print(df.shape)

# Pipeline next step (one line)

df.filter(pl.col("is_neutral") == True).head()
```
