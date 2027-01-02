---
title: "WBB dataset loaders — Schedule"
sidebar_label: "Schedule"
sidebar_position: 5
description: "WBB dataset loaders — Schedule — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WBB dataset loaders — Schedule

## load_wbb_schedule

Release: [espn_womens_college_basketball_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_womens_college_basketball_schedules) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_womens_college_basketball_schedules/wbb_schedule_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/wehoop-wbb-data/blob/main/docs/datasets/schedules.md)
### Returns {#load_wbb_schedule-returns}

| col_name | type | description |
|---|---|---|
| `id` | Int32 | ESPN game id, the same value as game_id. |
| `uid` | String | ESPN UID string. |
| `date` | String | Date in YYYY-MM-DD format. |
| `attendance` | Float64 | Reported attendance. |
| `time_valid` | Boolean | True when ESPN lists a confirmed start time; false when the time is still to be announced. |
| `neutral_site` | Boolean | Neutral site. |
| `conference_competition` | Boolean | Conference competition. |
| `play_by_play_available` | Boolean | ESPN's flag indicating whether play-by-play data is available for the game, passed through from the schedule feed. |
| `recent` | Boolean | ESPN's flag for a recently played game. |
| `start_date` | String | Start date (YYYY-MM-DD). |
| `broadcast` | String | Networks and streams showing the game, separated by slashes. |
| `highlights` | String | ESPN highlight clips for the game, stored as a stringified list of dictionaries with fields such as `id` and `source`; `[]` when the list is empty. |
| `notes_type` | String | Type of ESPN's note on the game ("event" for a named event or round); empty when there is none. |
| `notes_headline` | String | ESPN's headline for the game, such as the tournament and round; empty when there is none. |
| `broadcast_market` | String | Market of the listed broadcast ("national", "home" or "away"); empty when none is listed. |
| `broadcast_name` | String | Network or stream of the listed broadcast; empty when none is listed. |
| `type_id` | Int32 | ESPN code for the kind of game; type_abbreviation spells it out. |
| `type_abbreviation` | String | ESPN's kind of game, for example "STD" (standard), "TRNMNT" (tournament) or "EXH" (exhibition). Often missing or "N/A" in older seasons, and a conference tournament game can also be marked "STD". |
| `venue_id` | Int32 | Unique venue identifier. |
| `venue_full_name` | String | Venue full name. |
| `venue_address_city` | String | Venue address city. |
| `venue_address_state` | String | Venue address state / region. |
| `venue_indoor` | Boolean | TRUE if the venue is indoors. |
| `status_clock` | Float64 | Seconds left on the game clock when the schedule was read. |
| `status_display_clock` | String | Game clock as text when the schedule was read, for example "0:00". |
| `status_period` | Float64 | Period the game had reached when the schedule was read; for a finished game, the last period played. |
| `status_type_id` | Int32 | ESPN's numeric game-status code, passed through unchanged. ESPN publishes no reference for these codes, so read status_type_name rather than hard-coding numbers. |
| `status_type_name` | String | ESPN's game-status enum (STATUS_FINAL, STATUS_SCHEDULED, STATUS_POSTPONED, STATUS_CANCELED, ...), passed through unchanged. ESPN does not document the full set, and no value certifies an ordinary final as distinct from a forfeit or an awarded result. |
| `status_type_state` | String | ESPN's coarse game state, passed through unchanged: pre, in or post. post covers every game that is over, whatever the reason. |
| `status_type_completed` | Boolean | ESPN's completed flag, passed through unchanged: true once ESPN considers the game over. It does not separate an ordinary final from a forfeited, protested, replayed or awarded result; ESPN documents no such distinction. |
| `status_type_description` | String | ESPN's display text for the game status (for example "Final" or "Postponed"), passed through unchanged. |
| `status_type_detail` | String | ESPN's longer status text, passed through unchanged; an overtime final reads like "Final/OT". |
| `status_type_short_detail` | String | ESPN's short status text for scoreboards, passed through unchanged. |
| `format_regulation_periods` | Float64 | Periods in regulation: 2 for halves, 4 for quarters. |
| `home_id` | Int32 | ESPN team id of the home team. |
| `home_uid` | String | ESPN universal id string of the home team. |
| `home_location` | String | Home team's location. |
| `home_name` | String | Nickname of the home team, for example "Blue Devils". |
| `home_abbreviation` | String | Home team's abbreviation. |
| `home_display_name` | String | Full name of the home team, for example "Duke Blue Devils". |
| `home_short_display_name` | String | Short name of the home team, for example "Duke". |
| `home_color` | String | Primary color of the home team as a hex string without the leading "#". |
| `home_alternate_color` | String | Secondary color of the home team as a hex string without the leading "#". |
| `home_is_active` | Boolean | ESPN's flag for whether the home team is an active program or franchise. |
| `home_venue_id` | Int32 | ESPN venue id of the home team's usual arena, not always where this game was played. |
| `home_logo` | String | Home team logo URL. |
| `home_conference_id` | Int32 | ESPN conference id of the home team. |
| `home_score` | Int32 | Home team's points as ESPN reports them: once the game is final, the full-game total including every overtime period. ESPN corrects a score in place, so this is the value ESPN showed when the release was last built. Not a final score until status_type_completed is true. |
| `home_winner` | Boolean | True when the home team won. |
| `home_current_rank` | Float64 | Poll ranking ESPN listed for the home team at game time (unranked teams carry a sentinel value). |
| `home_linescores` | String | Period-by-period scores for the home team as a delimited string from ESPN's schedule feed. |
| `home_records` | String | Record strings (overall and split records) for the home team from ESPN's schedule feed. |
| `away_id` | Int32 | ESPN team id of the away team. |
| `away_uid` | String | ESPN universal id string of the away team. |
| `away_location` | String | Away team's location. |
| `away_name` | String | Nickname of the away team, for example "Tar Heels". |
| `away_abbreviation` | String | Away team's abbreviation. |
| `away_display_name` | String | Full name of the away team, for example "North Carolina Tar Heels". |
| `away_short_display_name` | String | Short name of the away team, for example "North Carolina". |
| `away_color` | String | Primary color of the away team as a hex string without the leading "#". |
| `away_alternate_color` | String | Secondary color of the away team as a hex string without the leading "#". |
| `away_is_active` | Boolean | ESPN's flag for whether the away team is an active program or franchise. |
| `away_venue_id` | Int32 | ESPN venue id of the away team's usual arena. |
| `away_logo` | String | Away team logo URL. |
| `away_conference_id` | Int32 | ESPN conference id of the away team. |
| `away_score` | Int32 | Away team's points as ESPN reports them: once the game is final, the full-game total including every overtime period. ESPN corrects a score in place, so this is the value ESPN showed when the release was last built. Not a final score until status_type_completed is true. |
| `away_winner` | Boolean | True when the away team won. |
| `away_current_rank` | Float64 | Poll ranking ESPN listed for the away team at game time (unranked teams carry a sentinel value). |
| `away_linescores` | String | Period-by-period scores for the away team as a delimited string from ESPN's schedule feed. |
| `away_records` | String | Record strings (overall and split records) for the away team from ESPN's schedule feed. |
| `game_id` | Int32 | Unique game identifier. |
| `season` | Int32 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |
| `season_type` | Int32 | ESPN season phase: 2 for the regular season, 3 for the postseason. |
| `home_logo_dark` | String | URL of the home team's logo image in the variant made for dark backgrounds. |
| `away_logo_dark` | String | URL of the away team's logo image in the variant made for dark backgrounds. |
| `status_type_alt_detail` | String | Overtime label for a game that went past regulation ("OT", "2OT"); null otherwise. |
| `tournament_id` | Int32 | ESPN tournament identifier. |
| `groups_id` | Int32 | ESPN conference id for a conference game; null for other games. |
| `groups_name` | String | Conference name for a conference game; null for other games. |
| `groups_short_name` | String | Conference abbreviation or short name for a conference game; null for other games. |
| `groups_is_conference` | Boolean | True when the group is a conference; null for non-conference games. |
| `game_json` | Boolean | True when the processed game file is available. |
| `game_json_url` | String | raw.githubusercontent.com URL of the game's JSON payload in the wehoop-wbb raw repository; null for games without one. |
| `has_game_json` | Boolean | Whether the raw game JSON payload exists in the raw store for this game. |
| `game_json_raw_url` | String | raw.githubusercontent.com URL of the game's raw JSON payload in wehoop-wbb-raw. |
| `game_rosters_json_url` | String | raw.githubusercontent.com URL of the game's rosters JSON payload in wehoop-wbb-raw. |
| `has_game_rosters_json` | Boolean | Whether the rosters JSON payload exists in the raw store for this game. |
| `officials_json_url` | String | raw.githubusercontent.com URL of the game's officials JSON payload in wehoop-wbb-raw. |
| `has_officials_json` | Boolean | Whether the officials JSON payload exists in the raw store for this game. |
| `game_date_time` | Datetime(time_unit='us', time_zone='America/New_York') | Game start date/time (ISO 8601). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `PBP` | Boolean | True when play-by-play is available for the game. |
| `team_box` | Boolean | True when a team box score is available for the game. |
| `player_box` | Boolean | True when a player box score is available for the game. |
| `in_shots` | Boolean | Whether the game is represented in the built shots dataset. |
| `in_game_rosters` | Boolean | Whether the game is represented in the built game-rosters dataset. |
| `in_officials` | Boolean | Whether the game is represented in the built officials dataset. |

```python
load_wbb_schedule(seasons=2024)
```

## load_wbb_schedule_crosswalk

Release: [wbb_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wbb_crosswalk) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wbb_crosswalk/wbb_schedule_crosswalk_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/wehoop-wbb-data/blob/main/docs/datasets/schedule_crosswalk.md)
### Returns {#load_wbb_schedule_crosswalk-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season as its 4-digit ending year (integer; 2026 = 2025-26), the year in the asset name. |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `home_espn_team_id` | Int32 | ESPN home team id (NA for bart-only rows). |
| `away_espn_team_id` | Int32 | ESPN away team id (NA for bart-only rows). |
| `espn_game_id` | Int32 | ESPN game id (NA for bart-only rows). |
| `bart_muid` | String | Torvik game id (muid); null on espn_only rows, so on every row before 2021, Torvik's first women's season. |
| `bart_team1` | String | Torvik team1 name (NA for espn-only rows). |
| `bart_team2` | String | Torvik team2 name (NA for espn-only rows). |
| `bart_winner` | String | Torvik winner name (NA for espn-only rows). |
| `fox_game_id` | String | Fox Sports game id (string), matched on the US-Eastern date and the two teams in either home/away order. Null where no Fox game matches, which does not mean Fox lacks the game (the usual cause is a non-Division-I opponent with no Fox team match), and on every row before 2019, the first season with Fox ids. |
| `yahoo_game_id` | String | Yahoo Sports game id, ncaaw.g.<YYYYMMDD US-Eastern date><home Yahoo team id, 4 digits>, checked against the ids Yahoo lists, so a neutral-site game carries the side Yahoo calls home. Null where no Yahoo game matches, which does not mean Yahoo lacks the game (the usual cause is a non-Division-I opponent with no Yahoo team match). |
| `ncaa_contest_id` | String | stats.ncaa.org contest id (string, the contest_id of the load_ncaa_wbb_* releases), matched on the game date and the two teams' ESPN ids through the NCAA team crosswalk, then on one team's only game that day; null when no stats.ncaa.org game matches uniquely, and on every row of a season before 2010 (2009-10, the first stats.ncaa.org season; season is the ending year). |
| `match_method` | String | How the row was matched - both (ESPN and Torvik joined), espn_only or bart_only. Unmatched records are retained as espn_only or bart_only rows when present in the builder's inputs; a team-name or date mismatch does not guarantee that both rows appear. Every row before 2021 is espn_only. |
| `match_confidence` | Float64 | 1 on both rows; null on espn_only and bart_only rows, so on every row before 2021. |

```python
load_wbb_schedule_crosswalk(seasons=2026)
```
