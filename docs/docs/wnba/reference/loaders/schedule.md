---
title: "WNBA dataset loaders — Schedule"
sidebar_label: "Schedule"
sidebar_position: 3
description: "WNBA dataset loaders — Schedule — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WNBA dataset loaders — Schedule

## load_wnba_schedule

Release: [espn_wnba_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_schedules) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_schedules/wnba_schedule_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/wehoop-wnba-data/blob/main/docs/datasets/schedules.md)

:::caution[Coverage]
type_abbreviation and type_id differ from the release for the 2001 and 2002 All-Star games, which ESPN files as STD: the loader types them ALLSTAR (type_id 4); sportsdataverse._common.schedule_types.STD_TYPED_EXHIBITIONS lists them.
:::

### Returns {#load_wnba_schedule-returns}

| col_name | type | description |
|---|---|---|
| `id` | Int32 | ESPN game id, the same value as game_id. |
| `uid` | String | ESPN UID string. |
| `date` | String | Date in YYYY-MM-DD format. |
| `attendance` | Float64 | Reported attendance. |
| `time_valid` | Boolean | True when ESPN lists a confirmed start time; false when the time is still to be announced. |
| `neutral_site` | Boolean | Neutral site. |
| `conference_competition` | Boolean | Conference competition. |
| `play_by_play_available` | Boolean | ESPN's flag for whether play-by-play data is available for the game, passed through from the schedule feed. |
| `recent` | Boolean | ESPN's flag for a recently played game. |
| `start_date` | String | Start date (YYYY-MM-DD). |
| `broadcast` | String | Networks and streams showing the game, separated by slashes. |
| `highlights` | String | JSON-encoded list of the game's video highlight entries from the ESPN schedule feed; an empty list reads "[]". |
| `notes_type` | String | Type of ESPN's note on the game ("event" for a named event or round); empty when there is none. |
| `notes_headline` | String | ESPN's headline for the game, such as the tournament and round; empty when there is none. |
| `broadcast_market` | String | Market of the listed broadcast ("national", "home" or "away"); empty when none is listed. |
| `broadcast_name` | String | Network or stream of the listed broadcast; empty when none is listed. |
| `type_id` | Int32 | ESPN code for the kind of game; type_abbreviation spells it out. |
| `type_abbreviation` | String | ESPN's kind of game, for example "STD" (standard), "ALLSTAR", "SEMI" or "FINAL" (a playoff round). |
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
| `home_score` | Int32 | Home team's points as ESPN reports them: once the game is final, the full-game total including every overtime period. ESPN corrects a score in place, so this is the value ESPN showed when the release was last built. Not a final score until status_type_completed is true. |
| `home_winner` | Boolean | True when the home team won. |
| `home_linescores` | String | Stringified list of the home team's period-by-period scores from the ESPN schedule feed. |
| `home_records` | String | Stringified list of the home team's record summaries (overall/home/away) from the ESPN schedule feed. |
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
| `away_score` | Int32 | Away team's points as ESPN reports them: once the game is final, the full-game total including every overtime period. ESPN corrects a score in place, so this is the value ESPN showed when the release was last built. Not a final score until status_type_completed is true. |
| `away_winner` | Boolean | True when the away team won. |
| `away_linescores` | String | Stringified list of the away team's period-by-period scores from the ESPN schedule feed. |
| `away_records` | String | Stringified list of the away team's record summaries (overall/home/away) from the ESPN schedule feed. |
| `game_id` | Int32 | Unique game identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `season_type` | Int32 | ESPN season phase: 2 for the regular season, 3 for the postseason. |
| `home_logo_dark` | String | URL of the home team's ESPN logo image in its dark version. |
| `away_logo_dark` | String | URL of the away team's ESPN logo image in its dark version. |
| `status_type_alt_detail` | String | Overtime label for a game that went past regulation ("OT", "2OT"); null otherwise. |
| `game_json` | Boolean | True when the wehoop-wnba-raw repository holds the processed (final) game JSON file for this game, the file game_json_url points to. |
| `game_json_url` | String | URL of the game's processed JSON file in the wehoop-wnba-raw GitHub repository (a raw.githubusercontent.com link); null for games without one. |
| `game_date_time` | Datetime(time_unit='us', time_zone='America/New_York') | Game start date/time (ISO 8601). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `PBP` | Boolean | True when processed play-by-play data for the game is present in the sportsdataverse data release. |
| `team_box` | Boolean | True when a team box score is available for the game. |
| `player_box` | Boolean | True when a player box score is available for the game. |

```python
load_wnba_schedule(seasons=2024)
```

## load_wnba_schedule_crosswalk

Release: [wnba_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_crosswalk) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_crosswalk/wnba_schedule_crosswalk_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/wehoop-wnba-data/blob/main/docs/datasets/schedule_crosswalk.md)

:::caution[Coverage]
wnba_game_id stays String, the WNBA Stats game id's dtype; the wnba_*_team_id bridge ids are Int64, as WNBA Stats ships team_id.
:::

### Returns {#load_wnba_schedule_crosswalk-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `home_espn_team_id` | Int32 | ESPN home team id (NA for bart-only rows). |
| `away_espn_team_id` | Int32 | ESPN away team id (NA for bart-only rows). |
| `espn_game_id` | Int32 | ESPN game id (NA for bart-only rows). |
| `wnba_game_id` | String | Game identifier on stats.wnba.com matched to the ESPN game. |
| `wnba_game_code` | String | stats.wnba.com game code (date/matchup slug) for the matched game. |
| `wnba_home_team_id` | Int64 | Home team identifier on stats.wnba.com for the matched game. |
| `wnba_away_team_id` | Int64 | Away team identifier on stats.wnba.com for the matched game. |
| `fox_game_id` | String | Fox Sports game id (string), filled when the crosswalk is built with fox=True from Fox's per-date scoreboard, matched on the US-Eastern date and the two teams in either home/away order; null otherwise and where Fox lists no matching game. |
| `fox_home_team_id` | String | Fox Sports team id of the side Fox calls home in fox_game_id, filled with fox=True; at a neutral site it can be the reverse of home_espn_team_id. Null when fox_game_id is. |
| `fox_away_team_id` | String | Fox Sports team id of the side Fox calls away in fox_game_id, filled with fox=True; at a neutral site it can be the reverse of away_espn_team_id. Null when fox_game_id is. |
| `yahoo_game_id` | String | Yahoo Sports game id, wnba.g.<YYYYMMDD US-Eastern date><home Yahoo team id, 3 digits>, filled when built with yahoo=True and checked against the ids Yahoo lists, so a neutral-site game carries the side Yahoo calls home; null otherwise and where Yahoo lists no such game (a non-Division-I home team). |
| `match_method` | String | Combination of matched sources, e.g. "fox+bart" / "fox_only" / "bart_only" / "espn_only". |
| `match_confidence` | Float64 | Jaro-Winkler score or 1 for exact (NA if none). |

```python
load_wnba_schedule_crosswalk(seasons=2026)
```
