---
title: "Soccer (all) — ESPN site API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 2
description: "Soccer (all) — ESPN site API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Soccer (all) — ESPN site API (v2) — Other

## espn_soccer_scoreboard

Scoreboard.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/scoreboard`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/scoreboard?dates=20240115&limit=500](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/scoreboard?dates=20240115&limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `dates` | `dates` |  |  | `Y` | One day (YYYYMMDD) or one calendar year (YYYY). A range (YYYYMMDD-YYYYMMDD) is rejected with HTTP 400; request each day, or use the Core v2 ``events`` wrapper. |
| `week` | `week` |  |  | `Y` | Week number within the season. |
| `seasontype` | `season_type` |  |  | `Y` | Season phase: 1=preseason, 2=regular season, 3=postseason. |
| `groups` | `groups` |  |  | `Y` | Conference or group id filter (e.g. an ESPN conference id). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_soccer_scoreboard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | ESPN event id for the match. |
| `date` | String | Match start timestamp (ISO 8601, UTC). |
| `name` | String | Full event name (e.g. 'Team A at Team B'). |
| `short_name` | String | Abbreviated event name (e.g. 'TA @ TB'). |
| `season_type` | Int64 | ESPN season-type id of the event's season: 1 preseason, 2 regular season, 3 postseason, 4 offseason for the US leagues; soccer competitions carry their own competition-specific ids (e.g. 13481). |
| `season_slug` | String | ESPN slug of the event's season type (e.g. 'regular-season', 'post-season'; soccer competitions use their own, such as 'final' or 'torneo-apertura'). |
| `tournament` | String | Short tournament the match belongs to, derived from the season-type slug: 'apertura' (July-December) or 'clausura' (January-May) for split-season leagues such as Liga MX, null for single-tournament leagues. |
| `home_team` | String | Home team display name. |
| `home_team_id` | String | Home team ESPN id. |
| `home_score` | String | Home team's score. For cricket, the innings string (e.g. '161/5 (18/20 ov, target 156)'). |
| `away_team` | String | Away team display name. |
| `away_team_id` | String | Away team ESPN id. |
| `away_score` | String | Away team's score. For cricket, the innings string. |
| `status` | String | Status type name (e.g. STATUS_FINAL, STATUS_SCHEDULED, STATUS_IN_PROGRESS). |
| `venue` | String | Full name of the venue where the match was played. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_scoreboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_scoreboard-example}

```python
espn_soccer_scoreboard(league='eng.1', dates='20240115')
```

## espn_soccer_summary

Summary.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/summary`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/summary](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/summary)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `event` | `event_id` |  |  | `Y` | event query parameter. |

### Returns {#espn_soccer_summary-returns}

**`return_parsed=True`** (default) — a dict of `polars.DataFrame`s keyed by summary section (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**header**

| col_name | type | description |
|---|---|---|
| `id` | String | ESPN event identifier for the game. |
| `uid` | String | ESPN universal identifier for the game event, composed of sport, league and event ids (e.g., "s:20~l:23~e:401677192"). |
| `time_valid` | Boolean | Whether ESPN considers the game's scheduled time valid (true) or still tentative (false). |
| `season_year` | Int64 | Calendar year in which the season starts (e.g., 2024). |
| `season_type` | Int64 | ESPN season-phase numeric code (1=pre-season, 2=regular season, 3=postseason, 4=off-season). |
| `season_slug` | String |  |
| `tournament` | String | Short tournament the match belongs to, derived from the header season-type name: 'apertura' (July-December) or 'clausura' (January-May) for split-season leagues such as Liga MX, null for single-tournament leagues; soccer summaries only. |
| `league_id` | String | ESPN numeric identifier for the league or competition. |
| `league_name` | String | Full name of the league or competition the game belongs to. |
| `league_abbreviation` | String | Abbreviation for the league or competition the game belongs to. |
| `competition_id` | String | ESPN numeric identifier for the primary competition (game) in the header. |
| `competition_date` | String | Date and time of the competition as recorded in the game header. |
| `neutral_site` | Boolean | Whether the game was played at a neutral site rather than a team's home venue. |
| `status_name` | String | ESPN status code for the game's current state (e.g., "STATUS_FINAL"). |
| `status_description` | String | Short human-readable description of the game status (e.g., "Final"). |
| `status_state` | String | ESPN's phase of the match, 'pre', 'in' or 'post'. 'post' means it is over. |
| `status_completed` | Boolean | Whether the match has been played to a finish. |
| `is_final` | Boolean | Whether this match is the final of its competition (ESPN's isFinal). It does not say whether the match is over; see status_state. |

**lineups**

| col_name | type | description |
|---|---|---|
| `team_id` | String | ESPN identifier of the team the row belongs to. |
| `home_away` | String | Whether the team was the home or away side, as "home" or "away". |
| `athlete` | String | Reference or identifier string for the athlete associated with this row in the box score. |
| `athlete_id` | String | ESPN identifier of the athlete; null on a soccer commentary row that names no player or whose player's id ESPN does not give. |
| `position` | String | Abbreviation of the athlete's playing position (e.g., "G" for a soccer goalkeeper, "WK" for a cricket wicketkeeper); "SUB" for soccer substitutes. |
| `starter` | Boolean | True when the athlete was in the team's starting lineup for the match. |
| `jersey` | String | Athlete's jersey number, stored as text. |
| `formation_place` | String | Starting formation position or role assigned to the player within the team lineup for the match. |
| `subbed_in` | Boolean | Indicates whether the player entered the game as a substitute, or the minute of substitution. |
| `subbed_out` | Boolean | Indicates whether the player was substituted out of the game, or the minute of substitution. |
| `appearances` | Int64 | ESPN's appearance count for the match. 1 when the player took part, 0 when not; a few old rows say 2. |
| `sub_ins` | Int64 | 1 when the player came on as a substitute. |
| `total_goals` | Int64 | Goals the player scored, own goals not included. |
| `goal_assists` | Int64 | Goals the player assisted. |
| `own_goals` | Int64 | Own goals by the player. |
| `total_shots` | Int64 | Shots by the player. |
| `shots_on_target` | Int64 | Shots on target by the player. |
| `offsides` | Int64 | Times the player was caught offside; null for goalkeepers. |
| `fouls_committed` | Int64 | Fouls the player committed. |
| `fouls_suffered` | Int64 | Fouls the player drew. |
| `yellow_cards` | Int64 | Yellow cards shown to the player. |
| `red_cards` | Int64 | Red cards shown to the player, a second yellow included. |
| `saves` | Int64 | Saves by the goalkeeper; null for other players. |
| `shots_faced` | Int64 | Shots the goalkeeper faced. ESPN often sends 0 for keepers with saves (all of 2014 to 2019), so 0 can mean not recorded. |
| `goals_conceded` | Int64 | Goals conceded, as ESPN lists it. Most matches give outfield players their side's total too, so read it for goalkeepers. |

**key_events**

| col_name | type | description |
|---|---|---|
| `id` | String | ESPN identifier of the key event, as text. |
| `type` | String | Display name of the event type, such as Yellow Card or Substitution. |
| `type_id` | String | ESPN identifier of the event type, as text (e.g., "70" for a goal, "76" for a substitution). |
| `type_slug` | String | Lowercase, hyphenated form of the event type name in `type`, such as yellow-card. |
| `text` | String | Full narrative text describing the play. |
| `short_text` | String | Short label giving the athlete's name and the event type, sometimes cut off mid-word; null on events with no athlete, such as kickoff. |
| `clock` | String | Match minute of the event as display text, with stoppage time after a plus sign, such as 90'+3'; an empty string at kickoff. |
| `clock_value` | Float64 | Match clock at the event in elapsed seconds, continuing across halves and held at 2700 or 5400 during stoppage time; 0 at kickoff. |
| `period` | Int64 | Period of the match in which the event occurred, where 1 is the first half and 2 is the second half. |
| `team_id` | String | ESPN identifier of the team the row belongs to. |
| `team_name` | String | Team of the event. On an own goal, the team that gains it. |
| `scoring_play` | Boolean | Whether the event was a scoring play, i.e. a goal or a converted penalty; null on commentary rows. |
| `field_position_x` | Float64 | Distance of the event from the goal line the event's team attacks, as a fraction of half the pitch (penalty spot = 0.23); 0 together with a 0 y means ESPN recorded no location. |
| `field_position_y` | Float64 | Position of the event across the pitch from 0 to 1, where values below 0.5 are the attacking team's left; 0 together with a 0 x means ESPN recorded no location. |
| `field_position2_x` | Float64 | Distance of the event's end location from the goal line the team attacks, as a fraction of half the pitch, in the same frame as field_position_x; 0 when not recorded. |
| `field_position2_y` | Float64 | Position of the event's end location across the pitch from 0 to 1, in the same frame as field_position_y; 0 when not recorded. |
| `goal_position_x` | Float64 | Horizontal position at which a shot crossed the goal frame; 0 when not recorded. |
| `goal_position_y` | Float64 | Vertical position at which a shot crossed the goal frame; 0 when not recorded. |
| `source_id` | String | ESPN identifier of the event's listed source, as text, paired with the label in `source_description`. |
| `source_description` | String | ESPN's text label for the event's listed source, paired with `source_id`, such as SA.ENVOY. |
| `athlete_id` | String | ESPN identifier of the athlete; null on a soccer commentary row that names no player or whose player's id ESPN does not give. |
| `athlete_name` | String | Display name of the athlete. |
| `athlete2_id` | String | ESPN id of the second player of the event. |
| `athlete2_name` | String | Second player of the event. On a goal the player who assisted, on a substitution the player who went off. |
| `wallclock` | String | Real-world UTC timestamp of the event, as an ISO 8601 string (e.g., "2026-05-24T15:04:31Z"). |

**team_stats**

| col_name | type | description |
|---|---|---|
| `team_id` | String | ESPN identifier of the team the row belongs to. |
| `team_name` | String | Full display name of the team. |
| `team_abbreviation` | String | Short abbreviation of the team (e.g., "ARS"). |
| `home_away` | String | Whether the team was the home or away side, as "home" or "away". |
| `fouls_committed` | String | Total number of fouls committed by the team during the match. |
| `yellow_cards` | String | Total number of yellow cards received by the team during the match. |
| `red_cards` | String | Total number of red cards received by the team during the match. |
| `offsides` | String | Total number of offside calls against the team during the match. |
| `won_corners` | String | Total number of corner kicks earned by the team during the match. |
| `saves` | String | Number of saves made by the team's goalkeeper during the match. |
| `possession_pct` | String | Percentage of total ball possession time held by the team during the match. |
| `total_shots` | String | Total number of shot attempts taken by the team during the match. |
| `shots_on_target` | String | Number of the team's shot attempts that were on target, requiring a save or resulting in a goal. |
| `shot_pct` | String | Percentage of the team's shot attempts that were on target during the match. |
| `penalty_kick_goals` | String | Number of goals scored by the team from penalty kicks during the match. |
| `penalty_kick_shots` | String | Number of penalty kick attempts taken by the team during the match. |
| `accurate_passes` | String | Number of passes completed successfully by the team during the match. |
| `total_passes` | String | Total number of passes attempted by the team during the match. |
| `pass_pct` | String | Percentage of passes attempted by the team that were completed successfully. |
| `accurate_crosses` | String | Number of crosses into the opponent's area completed successfully by the team. |
| `total_crosses` | String | Total number of crossing attempts made by the team during the match. |
| `cross_pct` | String | Percentage of the team's crossing attempts that were accurate during the match. |
| `total_long_balls` | String | Total number of long-ball passes attempted by the team during the match. |
| `accurate_long_balls` | String | Number of long-ball passes completed successfully by the team during the match. |
| `longball_pct` | String | Percentage of long-ball attempts by the team that were accurate during the match. |
| `blocked_shots` | String | Number of the team's own shot attempts that were blocked by the opponent during the match. |
| `effective_tackles` | String | Number of tackles by the team that successfully dispossessed the opposing player. |
| `total_tackles` | String | Total tackles recorded by the player, including both solo and assisted tackles. |
| `tackle_pct` | String | Percentage of the team's tackle attempts that were effective in winning possession. |
| `interceptions` | String | Number of opponent passes intercepted by the team during the match. |
| `effective_clearance` | String | Number of defensive clearances that successfully removed the ball from the danger area for the team. |
| `total_clearance` | String | Total number of defensive clearances made by the team during the match. |

**commentary**

| col_name | type | description |
|---|---|---|
| `sequence` | Int64 | Zero-based order of the commentary item within the match, starting at 0 for the first item. |
| `time_display` | String | Human-readable game clock time at which a match event occurred. |
| `time_value` | Float64 | Numeric game clock value at which a match event occurred. |
| `text` | String | Full narrative text describing the play. |
| `play_id` | String | ESPN identifier of the play the row refers to. |
| `play_type` | String | Text label of the play type (e.g., "Kickoff"). |
| `play_type_id` | String | ESPN identifier of the play type, as text (e.g., "70"). |
| `play_type_slug` | String | ESPN's lowercase slug for the play type of the linked play, e.g. foul or goal. |
| `play_text` | String | Full narrative text describing the play. |
| `play_short_text` | String | ESPN's short label for the play linked to this commentary item, e.g. a player name followed by the event type. |
| `period` | Int64 | Number of the match period in which the linked play occurred, where 1 is the first half and 2 is the second half. |
| `clock` | String | Match clock of the linked play as display text in minutes, with stoppage time shown after a plus sign. |
| `clock_value` | Float64 | Match clock of the linked play in seconds elapsed, held at 2700 for first-half stoppage time and 5400 for second-half stoppage time. |
| `scoring_play` | Boolean | Whether the event was a scoring play, i.e. a goal or a converted penalty; null on commentary rows. |
| `event_slug` | String | What happened, from the row's text or, when we do not know the wording, from ESPN's play, in ESPN's play-type slugs. Unlike play_type_slug it is filled from the text where ESPN sends no play (many rows before 2013), and it is 'free-kick-won' on the row for the player who was fouled, which shares its play_id with the foul. |
| `team_id` | String | ESPN id of the team in team_name. |
| `team_name` | String | Team the row is about. The side awarded the corner, the side given the free kick, and on an own goal the side that gains it. |
| `athlete_id` | String | ESPN id of the player in athlete_name; null when ESPN's play and lineups do not settle who that is. |
| `athlete_name` | String | Player the text names. The player fouled on a 'free-kick-won' row, the player caught on an offside, the player who conceded a corner. |
| `athlete2_id` | String | ESPN id of the player in athlete2_name. |
| `athlete2_name` | String | Second player the text names. The player who assisted the goal or shot, went off in a substitution, or played the pass on an offside. On a foul, the player fouled; on a free kick won, the player who fouled. |
| `field_position_x` | Float64 | Distance of the event from the goal line the event's team attacks, as a fraction of half the pitch (penalty spot = 0.23); 0 together with a 0 y means ESPN recorded no location. |
| `field_position_y` | Float64 | Position of the event across the pitch from 0 to 1, where values below 0.5 are the attacking team's left; 0 together with a 0 x means ESPN recorded no location. |
| `field_position2_x` | Float64 | Distance of the event's end location from the goal line the team attacks, as a fraction of half the pitch, in the same frame as field_position_x; 0 when not recorded. |
| `field_position2_y` | Float64 | Position of the event's end location across the pitch from 0 to 1, in the same frame as field_position_y; 0 when not recorded. |
| `goal_position_x` | Float64 | Horizontal position at which a shot crossed the goal frame; 0 when not recorded. |
| `goal_position_y` | Float64 | Vertical position at which a shot crossed the goal frame; 0 when not recorded. |
| `wallclock` | String | Real-world UTC timestamp of the event, as an ISO 8601 string (e.g., "2026-05-24T15:04:31Z"). |

**leaders**

| col_name | type | description |
|---|---|---|
| `team_id` | String | ESPN team identifier of the team the stat leader plays for (e.g., "87"). |
| `team_name` | String | Full display name of the team. |
| `category` | String | Stat category the leader ranks in, as ESPN's camelCase key. |
| `category_slug` | String | Machine-readable slug identifying the statistical category the player entry belongs to in the box score. |
| `athlete_id` | String | ESPN athlete identifier of the stat leader. |
| `athlete` | String | Reference or identifier string for the athlete associated with this row in the box score. |
| `athlete_position` | String | Position abbreviation of the stat leader. |
| `value` | String | Numeric value of the leader's stat in the category. |
| `main_stat_label` | String | Human-readable label for the primary statistic displayed for the player in the box score. |
| `main_stat_value` | String | Value of the primary statistic displayed for the player in the box score. |
| `summary` | String | Condensed stat line for the leader, as ESPN displays it. |

**standings**

| col_name | type | description |
|---|---|---|
| `group` | String | Name of the standings group or table the team's entry is listed under. |
| `team` | String | Display name of the team in the standings entry (e.g., "Indiana"). |
| `team_id` | String | ESPN team identifier for the standings entry (e.g., "84"). |
| `team_uid` | String | ESPN universal identifier for the team in the standings entry (e.g., "s:20~l:23~t:84"). |
| `games_played` | Float64 | Number of games the team has played in the standings period. |
| `losses` | Float64 | Number of losses in the team's record. |
| `point_differential` | Float64 | Scoring margin over the standings period: points scored minus allowed, or goal difference in soccer. |
| `points` | Float64 | Standings points the team has earned from its results, not points or goals scored in games. |
| `ties` | Float64 | Number of tied games in the team's record. |
| `wins` | Float64 | Number of wins in the team's record. |
| `rank` | Float64 | Team's position in its standings group, where 1 is first place. |
| `overall` | String | Team's overall record as a display string: wins-losses, or wins-draws-losses in soccer (e.g., "26-7-5"). |

**head_to_head**

| col_name | type | description |
|---|---|---|
| `event_id` | String | ESPN identifier of the game (event). |
| `game_date` | String | Scheduled start of the match, as an ISO 8601 UTC string at minute precision (e.g., "2026-01-11T16:30Z"). |
| `at_vs` | String | Home/away marker for the game, "vs" when the team was at home and "@" when it was on the road. |
| `score` | String | Final score of the match as display text with the higher score first (e.g., "2-1"), whichever team was at home. Use home_team_score and away_team_score for the sides. |
| `home_team_id` | String | ESPN identifier of the home team. |
| `away_team_id` | String | ESPN identifier of the away team. |
| `home_team_score` | String | Goals scored by the home team in the match, stored as text. |
| `away_team_score` | String | Goals scored by the away team in the match, stored as text. |
| `home_aggregate_score` | String | Aggregate score for the home team across both legs of the two-legged tie. |
| `away_aggregate_score` | String | Aggregate score for the away team across both legs of the two-legged tie. |
| `home_shootout_score` | String | Number of penalties scored by the home team in a shootout to decide the tie. |
| `away_shootout_score` | String | Number of penalties scored by the away team in a shootout to decide the tie. |
| `game_result` | String | Result of the match for the team: "W", "L" or "D". |
| `match_note` | String | Optional editorial note or special circumstance annotation attached to this match in the series. |
| `competition_name` | String | Full name of the competition or tournament to which this series match belongs. |
| `round_name` | String | Name or label for the round or stage of the competition in which this series match is played. |
| `league_name` | String | Full name of the league the game belongs to. |
| `league_abbreviation` | String | Abbreviation for the league or competition the game belongs to. |
| `opponent` | Struct | The other team in the game, relative to perspective_team_id (head_to_head) or team_id (last_five): ESPN's nested team object (id, uid, displayName, abbreviation, links, logo, logos). |
| `perspective_team_id` | String | ESPN identifier for the team whose perspective is used to orient the series or match result display. |

**last_five**

| col_name | type | description |
|---|---|---|
| `team_id` | String | ESPN identifier of the team the row belongs to. |
| `team_name` | String | Full display name of the team. |
| `display_order` | Int64 | Numeric order in which the team or entry is displayed within the box score table. |
| `event_id` | String | ESPN identifier of the game (event). |
| `game_date` | String | Scheduled start of the match, as an ISO 8601 UTC string at minute precision (e.g., "2026-01-11T16:30Z"). |
| `at_vs` | String | Home/away marker for the game, "vs" when the team was at home and "@" when it was on the road. |
| `score` | String | Final score of the match as display text with the higher score first (e.g., "2-1"), whichever team was at home. Use home_team_score and away_team_score for the sides. |
| `home_team_id` | String | ESPN identifier of the home team. |
| `away_team_id` | String | ESPN identifier of the away team. |
| `home_team_score` | String | Goals scored by the home team in the match, stored as text. |
| `away_team_score` | String | Goals scored by the away team in the match, stored as text. |
| `game_result` | String | Result of the match for the team: "W", "L" or "D". |
| `competition_name` | String | Full name of the competition or tournament to which this series match belongs. |
| `league_name` | String | Full name of the league the game belongs to. |
| `league_abbreviation` | String | Abbreviation for the league or competition the game belongs to. |
| `opponent` | Struct | The other team in the game, relative to perspective_team_id (head_to_head) or team_id (last_five): ESPN's nested team object (id, uid, displayName, abbreviation, links, logo, logos). |

**game_info**

| col_name | type | description |
|---|---|---|
| `venue_id` | String | ESPN identifier for the venue where the game was played (e.g., "5348"). |
| `venue_full_name` | String | Full name of the venue where the game was played. |
| `venue_short_name` | String | Abbreviated or shortened display name for the venue where the game was played. |
| `venue_city` | String | City where the venue is located (e.g., "Atlanta"). |
| `venue_country` | String | Country name for the venue where the game was played. |
| `attendance` | Int64 | Reported attendance at the game, as a head count. |
| `officials` | String | Match officials assigned to the game, stored as text holding a list of records with each official's full name, display name and position. |

**shootout**

| col_name | type | description |
|---|---|---|
| `team_entry_id` | String | ESPN identifier for the team entry associated with this shootout or penalty record. |
| `team_name` | String | Full display name of the team. |
| `shot_id` | String | ESPN identifier for an individual shootout or penalty kick attempt. |
| `player_id` | String | ESPN identifier of the player. |
| `player` | String | Full name of the player who took the penalty kick in the shootout. |
| `shot_number` | Int64 | Sequential number of the penalty kick or shootout attempt within the series. |
| `did_score` | Boolean | Boolean flag indicating whether the penalty kick or shootout attempt resulted in a goal. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_summary-example}

```python
espn_soccer_summary(league='eng.1')
```

## espn_soccer_calendar

Deprecated, removed in 0.4.0; use `espn_soccer_league_calendar` instead. ESPN answers this league route with HTTP 404.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/calendar`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/calendar](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/calendar)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |

### Returns {#espn_soccer_calendar-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated (replaced by league_calendar): Site v2 calendar answers HTTP 404 in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl (2026-12-15).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_calendar-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_calendar-example}

```python
espn_soccer_calendar(league='eng.1')
```

### See Also {#espn_soccer_calendar-see-also}

- [`espn_soccer_league_calendar`](../core/league.md#espn_soccer_league_calendar) — its replacement; this wrapper is deprecated.

## espn_soccer_news

News.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/news?limit=50](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/news?limit=50)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `team` | `team` |  |  | `Y` | ESPN team id; only that team's articles. Omitted, the whole league's feed. |

### Returns {#espn_soccer_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the article. |
| `now_id` | String | ESPN 'now' feed id. |
| `content_key` | String | Internal content key. |
| `data_source_identifier` | String | Source-system identifier. |
| `type` | String | Article type (Story, Media, HeadlineNews, etc.). |
| `headline` | String | Article headline. |
| `description` | String | Article summary/description. |
| `last_modified` | String | Last-modified timestamp (ISO 8601). |
| `published` | String | Publish timestamp (ISO 8601). |
| `images` | String | Article images (list, stringified). |
| `categories` | String | Article categories (list, stringified). |
| `premium` | Boolean | Whether the article is premium/paywalled. |
| `byline` | String | Author byline string as published by ESPN. |
| `links_web_href` | String | Web article URL. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_news-example}

```python
espn_soccer_news(league='eng.1')
```

## espn_soccer_injuries

Injuries.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/injuries`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/injuries](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/injuries)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |

### Returns {#espn_soccer_injuries-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the team. |
| `display_name` | String | Team's full display name as shown on ESPN (e.g., "Atlanta Hawks"); each row is one team. |
| `injuries` | String | Injury entries for the team's athletes (list of dicts, stringified): each names the athlete and carries status, type, details, dates and ESPN's comments. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_injuries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_injuries-example}

```python
espn_soccer_injuries(league='eng.1')
```

### See Also {#espn_soccer_injuries-see-also}

- [`espn_soccer_player_injuries`](../core/player.md#espn_soccer_player_injuries) — one player's current injury report (Core v2).

## espn_soccer_transactions

Transactions.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/transactions`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/transactions?limit=500](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/transactions?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_soccer_transactions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `date` | String | Timestamp of the transaction in UTC ISO 8601 form (e.g., "2026-10-06T07:00Z"). |
| `description` | String | Text summary of the roster move, including the action, player position and player name (e.g., "Waived G Terrell Brown Jr."). |
| `team_abbreviation` | String | Short abbreviation of the team involved in the transaction (e.g., "UTAH"). |
| `team_alternate_color` | String | Secondary brand color of the team as a hex RGB string without the leading hash (e.g., "79a3dc"). |
| `team_color` | String | Primary brand color of the team as a hex RGB string without the leading hash (e.g., "4e008e"). |
| `team_display_name` | String | Full display name of the team involved in the transaction, including location and nickname (e.g., "Utah Jazz"). |
| `team_id` | Int64 | ESPN numeric identifier of the team involved in the transaction (e.g., 26). |
| `team_links` | String | JSON-encoded list of ESPN web link nodes for the team, such as its clubhouse page, each with href, text, language and rel. |
| `team_location` | String | Location portion of the team's name, usually the city or state (e.g., "Utah"). |
| `team_logos` | String | JSON-encoded list of logo image nodes for the team, each with href, width, height, rel and last-updated timestamp. |
| `team_name` | String | Nickname of the team without the location (e.g., "Jazz"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_transactions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_transactions-example}

```python
espn_soccer_transactions(league='eng.1')
```

## espn_soccer_conferences

Conferences.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/groups`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/groups](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/groups)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |

### Returns {#espn_soccer_conferences-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group_id` | Int64 |  |
| `name` | String | Name of the conference or division group. |
| `abbreviation` | String | Short abbreviation of the conference or division group. |
| `short_name` | String | ESPN's short name for the conference or division. |
| `is_conference` | Boolean | True when the group is a conference, false when it is a division within one. |
| `parent_group_id` | Int64 |  |
| `depth` | Int64 | Level of the group in the conference hierarchy, with 0 for a top-level conference and 1 for a division beneath it. |
| `children_count` | Int64 | Number of groups directly beneath this one in the hierarchy, with 0 when there are none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_conferences-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_conferences-example}

```python
espn_soccer_conferences(league='eng.1')
```

## espn_soccer_statistics_league

Statistics league.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/statistics`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/statistics](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |

### Returns {#espn_soccer_statistics_league-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the leaderboard (payload season.year; the NBA 2026-27 season is 2027). |
| `season_type` | Int64 | Season type of the leaderboard (payload season.type; 2 regular season, 3 postseason, 4 off season; soccer gives its competition-season id instead, e.g., 14308 for the 2026-27 Premier League). |
| `split_name` | String | Name of the stats split the leaderboard covers (e.g., "TOTAL", "Season"); null for soccer, which sends no split. |
| `category_name` | String | ESPN stat key of the leaderboard (e.g., "passingYards", "goals"). |
| `category_display_name` | String | Full name of the leaderboard (e.g., "Passing Yards"). |
| `category_short_display_name` | String | Short name of the leaderboard (e.g., "PYDS"). |
| `category_abbreviation` | String | Abbreviation of the leaderboard's stat (e.g., "YDS"). |
| `sort_order` | Int64 | Place of the leader in the category's list, from 1 (up to 50 a category); a position, not a rank, so tied values still count up. |
| `athlete_id` | Int64 | ESPN athlete id of the leader. |
| `athlete_display_name` | String | Full name of the leader (e.g., "Lamar Jackson"). |
| `athlete_short_name` | String | Short name of the leader (e.g., "L. Jackson"). |
| `athlete_jersey` | String | Jersey number of the leader as text; null where ESPN gives none. |
| `team_id` | Int64 | ESPN team id of the leader's team; null where ESPN lists no team on the leader or the athlete (WNBA free agents in the off season). |
| `team_abbreviation` | String | Abbreviation of the leader's team (e.g., "BAL"). |
| `team_display_name` | String | Full name of the leader's team (e.g., "Baltimore Ravens"). |
| `value` | Float64 | The leader's value of the category's stat. |
| `display_value` | String | The value as ESPN displays it (e.g., "509"; MLB batting lines read like "2-2, HR, 3 RBI, R"). |
| `short_display_value` | String | Short form of the soccer summary (e.g., "M: 15, G: 13: A: 0"); soccer only, null elsewhere. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_statistics_league-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_statistics_league-example}

```python
espn_soccer_statistics_league(league='eng.1')
```

## espn_soccer_draft

Draft.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/draft`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/draft?season=2024](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/draft?season=2024)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#espn_soccer_draft-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `year` | Int64 | Year of the draft (e.g., 2024). |
| `round` | Int64 | Round of the pick. |
| `pick` | Int64 | Pick number within the round. |
| `overall` | Int64 | Overall pick number across every round. |
| `team_id` | Int64 | ESPN team id of the team holding the pick. |
| `team_abbreviation` | String | Abbreviation of the team holding the pick (e.g., "ATL"), looked up from the payload's teams list. |
| `team_display_name` | String | Full name of the team holding the pick (e.g., "Atlanta Hawks"). |
| `traded` | Boolean | Whether the pick changed hands before it was made. |
| `trade_note` | String | ESPN's note on a traded pick (e.g., "From CAR"); null when the pick was not traded. |
| `pick_status` | String | State of the pick (e.g., "SELECTION_MADE", "ON_THE_CLOCK"). |
| `athlete_id` | Int64 | ESPN athlete id of the drafted player (the athlete's alternativeId, else read from its uid), the id every other ESPN route takes; null before the pick is made, and on every NHL pick (ESPN lists NHL picks without the athlete). |
| `prospect_id` | Int64 | ESPN's id for the draft-prospect record, which differs from athlete_id. |
| `athlete_display_name` | String | Full name of the drafted player. |
| `position_id` | Int64 | ESPN position id of the drafted player. |
| `position_abbreviation` | String | Abbreviation of the drafted player's position (e.g., "PG", "QB"), looked up from the payload's positions list. |
| `athlete_height` | String | Height of the drafted player as ESPN displays it (e.g., 6'9"). |
| `athlete_weight` | String | Weight of the drafted player as ESPN displays it (e.g., "195 lbs"); null where ESPN gives none. |
| `prior_team_abbreviation` | String | Abbreviation of the player's team before the draft (a college, club or country, e.g., "USC"). |
| `prior_team_location` | String | Location name of the player's pre-draft team (e.g., "Iowa"). |
| `prior_team_name` | String | Name of the player's pre-draft team (e.g., "Hawkeyes"). |
| `league_affiliation` | String | League or country the player came from when not a US college (e.g., "France", "G League Ignite"). |
| `position_rank` | Int64 | ESPN's pre-draft rank of the player among prospects at the position. |
| `overall_rank` | Int64 | ESPN's pre-draft overall rank of the player among prospects. |
| `grade` | Int64 | ESPN's pre-draft scouting grade of the player (NFL; rare elsewhere). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_draft-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_draft-example}

```python
espn_soccer_draft(league='eng.1', season=2024)
```

## espn_soccer_player_info

Deprecated, removed in 0.4.0; use `espn_soccer_player_core` instead. ESPN answers this athlete route with HTTP 404.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/athletes/{athlete_id}`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/athletes/4239](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/athletes/4239)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_soccer_player_info-returns}

**`return_parsed=True`** (default) — the output of `parse_single_entity`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated (replaced by athlete_core): Site v2 athlete route answers HTTP 404 for active athletes in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl (2026-12-15); no capture is possible.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_player_info-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_player_info-example}

```python
espn_soccer_player_info(league='eng.1', athlete_id='4239')
```

### See Also {#espn_soccer_player_info-see-also}

- [`espn_soccer_player_core`](../core/player.md#espn_soccer_player_core) — its replacement; this wrapper is deprecated.

## espn_soccer_player_news

Deprecated, removed in 0.4.0; use `espn_soccer_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame has no news either: call the overview with `return_parsed=False` and read the payload's `news` list.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/athletes/{athlete_id}/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/athletes/4239/news](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/athletes/4239/news)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_soccer_player_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the article. |
| `now_id` | String | ESPN 'now' feed id. |
| `content_key` | String | Internal content key. |
| `data_source_identifier` | String | Source-system identifier. |
| `type` | String | Article type (Story, Media, HeadlineNews, etc.). |
| `headline` | String | Article headline. |
| `description` | String | Article summary/description. |
| `last_modified` | String | Last-modified timestamp (ISO 8601). |
| `published` | String | Publish timestamp (ISO 8601). |
| `images` | String | Article images (list, stringified). |
| `categories` | String | Article categories (list, stringified). |
| `premium` | Boolean | Whether the article is premium/paywalled. |
| `byline` | String | Author byline string as published by ESPN. |
| `links_web_href` | String | Web article URL. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_player_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_player_news-example}

```python
espn_soccer_player_news(league='eng.1', athlete_id='4239')
```

### See Also {#espn_soccer_player_news-see-also}

- [`espn_soccer_player_overview`](../web.md#espn_soccer_player_overview) — its replacement; this wrapper is deprecated.

## espn_soccer_standings

Standings.

**Endpoint URL:** `GET https://site.api.espn.com/apis/v2/sports/soccer/eng.1/standings`

**Valid URL:** [https://site.api.espn.com/apis/v2/sports/soccer/eng.1/standings](https://site.api.espn.com/apis/v2/sports/soccer/eng.1/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `group` | `group` |  |  | `Y` | Conference or group id filter (e.g. an ESPN conference id). |
| `type` | `standings_type` |  |  | `Y` | Standings variant (e.g. 'by-division' or 'by-conference'). |

### Returns {#espn_soccer_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group` | String | Conference/group/table the row belongs to, flattened from the standings children hierarchy. |
| `team` | String | Display name of the team in this standings row. |
| `team_id` | String | ESPN numeric identifier for the team. |
| `team_abbreviation` | String | Team abbreviation. |
| `note` | String | Standings note (e.g. qualification/relegation marker). |
| `games_played` | Float64 | Matches played. |
| `losses` | Float64 | Number of matches the team has lost. |
| `point_differential` | Float64 | Goal difference (for minus against). |
| `points` | Float64 | Competition points. |
| `points_against` | Float64 | Goals conceded. |
| `points_for` | Float64 | Goals (or runs) scored by the team. |
| `ties` | Float64 | Number of matches the team has drawn. |
| `wins` | Float64 | Number of matches the team has won. |
| `advanced` | Float64 | Whether the team has advanced/qualified. |
| `deductions` | Float64 | Points deducted. |
| `ppg` | Float64 | Points per game. |
| `rank` | Float64 | Position within the group/table. |
| `rank_change` | Float64 | Change in rank versus the previous update. |
| `overall` | String | Overall record summary as published by ESPN. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_standings-example}

```python
espn_soccer_standings(league='eng.1')
```

### See Also {#espn_soccer_standings-see-also}

- [`espn_soccer_standings_core`](../core/other.md#espn_soccer_standings_core) — the Core v2 `$ref` pointer to the current standings.
