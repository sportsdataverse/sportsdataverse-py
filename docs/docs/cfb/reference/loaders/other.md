---
title: "CFB dataset loaders — Other: ratings–model_pbp"
sidebar_label: "Other: ratings–model_pbp"
sidebar_position: 19
description: "CFB dataset loaders — Other: ratings–model_pbp — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# CFB dataset loaders — Other: ratings–model_pbp

## load_cfb_ratings

Release: [cfb_ratings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_ratings) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_ratings/cfb_ratings_{season}.parquet`
### Returns {#load_cfb_ratings-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (4-digit year). |
| `team_id` | Int64 | ESPN team id. |
| `adj_off_epa` | Float64 | Opponent-adjusted offensive EPA per play: the team's raw per-game EPA on pass and rush plays net of each opponent's ridge-fitted defensive strength, averaged over its games. |
| `adj_def_epa` | Float64 | Opponent-adjusted EPA per play allowed, netted the same way as the offensive rating, so lower is better because it measures EPA surrendered. |
| `adj_st_epa` | Float64 | Special-teams composite in EPA units: per-play mean EPA on field goals, punts, and kick returns, each centered on that unit's league mean and summed across the three units. |
| `adj_net` | Float64 | adj_off_epa minus adj_def_epa, the team's overall efficiency rating in EPA per play; special teams is deliberately excluded. |
| `fei_off` | Float64 | Drive-level offensive rating from a ridge fit on per-drive EPA, the Fremeau-style drive-efficiency counterpart to adj_off_epa; EPA per drive over the average offense, so the average team sits at 0 (releases built before the league-relative fix measure from a reference team instead). |
| `fei_def` | Float64 | Drive-level defensive rating from the same per-drive ridge fit, on the same scale as fei_off; EPA per drive allowed over the average defense, so lower is better (releases built before the league-relative fix measure from a reference team instead). |
| `fei_net` | Float64 | fei_off minus fei_def, the team's overall drive-efficiency rating; the average team sits at 0 (in releases built before the league-relative fix, a reference team does). |
| `games` | Int64 | Number of games counted. |
| `off_pace` | Float64 | Tempo measure: scrimmage plays (pass plus rush) per game, centering near 65 and used as the pace input to the totals model. |
| `off_rank` | Int64 | Dense rank of adj_off_epa in descending order, so rank 1 is the season's most efficient offense. |
| `def_rank` | Int64 | Dense rank of adj_def_epa in ascending order, so rank 1 is the season's stingiest defense. |
| `net_rank` | Int64 | Dense rank of adj_net in descending order, so rank 1 is the season's strongest overall team. |
| `net_z` | Float64 | adj_net restated as a z-score against the mean and standard deviation of adj_net across the rated teams that season. |
| `fei_off_rank` | Int64 | Dense rank of fei_off in descending order, so rank 1 is the season's most efficient drive offense. |
| `fei_def_rank` | Int64 | Dense rank of fei_def in ascending order, so rank 1 is the season's stingiest drive defense. |
| `fei_net_rank` | Int64 | Dense rank of fei_net in descending order, so rank 1 is the season's strongest overall drive-efficiency team. |
| `ratings_engine` | String | Identifier of the efficiency model used for this snapshot. Older releases may omit this column. |

```python
load_cfb_ratings(seasons=2024)
```

## load_cfb_recruiting_proj

Release: [cfb_recruiting_proj](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_recruiting_proj) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_recruiting_proj/cfb_recruiting_proj_{season}.parquet`
### Returns {#load_cfb_recruiting_proj-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (4-digit year). |
| `team_id` | Int64 | ESPN team id. |
| `pred_wins` | Float64 | Ridge projection of the team's season win total, fit strictly on prior seasons from talent composite, blue-chip ratio, offensive and defensive returning production, and prior wins. |
| `pred_margin` | Float64 | Ridge projection of the team's average per-game scoring margin, from the same preseason-known feature set as pred_wins. |
| `pred_net_epa` | Float64 | Reserved slot for a projected adjusted net EPA; it ships all-null because the adjusted-EPA training target is not currently loadable. |

```python
load_cfb_recruiting_proj(seasons=2024)
```

## load_cfb_injuries

Release: [espn_cfb_injuries](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_injuries) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_injuries/injuries_{season}.parquet`

:::caution[Coverage]
ESPN's college football injury list as captured daily (a few days missed): one row per listed injury per as_of_date, so an injury that stays listed repeats on every snapshot. Filter to one as_of_date for the list on that day. ESPN lists few college injuries (3 teams in 2026). Capture began 2026-09-03; ESPN serves only the current list, so earlier dates cannot be backfilled.
:::

### Returns {#load_cfb_injuries-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | UTC date the snapshot was taken. ESPN reports current state only, so the file stacks one snapshot per day (a rerun replaces that day's rows). |
| `league` | String | League slug of the ESPN injuries endpoint (always cfb here). |
| `season` | Int64 | Season year ESPN's injuries payload reports. |
| `team_id` | Int64 | ESPN team id (Int64; joins to the ESPN roster and schedule assets). |
| `team_display_name` | String | Team's full display name on ESPN (e.g. Florida Gators). |
| `injury_id` | Int64 | ESPN identifier of the injury record. |
| `athlete_id` | Int64 | ESPN athlete id (Int64), recovered from the player-card link (or the headshot URL) because ESPN omits athlete.id on this endpoint. |
| `athlete_display_name` | String | Athlete's full name on ESPN. |
| `athlete_short_name` | String | Athlete's short name on ESPN (e.g. K. Jackson). |
| `athlete_position` | String | Position abbreviation (e.g. WR, PK). |
| `athlete_position_name` | String | Position name (e.g. Wide Receiver). |
| `status` | String | Injury status as displayed (e.g. Out, Active). |
| `injury_date` | String | Date and time ESPN gives the injury record, ISO 8601 in UTC (e.g. 2020-11-21T18:31Z); can be seasons older than as_of_date. |
| `type_id` | Int64 | ESPN identifier of the injury status type. |
| `type_name` | String | ESPN constant naming the injury status (e.g. INJURY_STATUS_OUT). |
| `type_abbreviation` | String | Injury status abbreviation (e.g. O, A). |
| `type_description` | String | Injury status in lower case (e.g. out, active). |
| `detail_type` | String | Body part or kind of injury from ESPN's details object; null in every CFB row published so far (ESPN sends no details for these records). |
| `detail_location` | String | Body region of the injury; null in every CFB row published so far. |
| `detail_detail` | String | Finer detail of the injury; null in every CFB row published so far. |
| `detail_side` | String | Side of the body injured; null in every CFB row published so far. |
| `detail_return_date` | String | Expected return date; null in every CFB row published so far. |
| `detail_fantasy_status` | String | Fantasy-game status description; null in every CFB row published so far. |
| `short_comment` | String | Short news note on the injury. |
| `long_comment` | String | Longer news note on the injury. |
| `source_id` | Int64 | ESPN identifier of the injury record's source. |
| `source_description` | String | Where ESPN's injury record came from (e.g. basic/manual). |

```python
load_cfb_injuries(seasons=2026)
```

## load_cfb_recruits

Release: [cfb_recruits](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_recruits) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_recruits/cfb_recruits_{season}.parquet`

:::caution[Coverage]
Stars and grades are from when the player signed, not from a later transfer, except where rating_source is 247_moved or 247_shared. A player who signed twice (junior college or a prep year) has a row in each class, both with the later school. To count each player once, drop a row whose later_class is among the seasons you loaded.
:::

### Returns {#load_cfb_recruits-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (4-digit year). |
| `team_id` | Int64 | ESPN team id. |
| `team_id_247` | String | 247Sports' own team key for the recruit's committed or signed school; not interchangeable with the ESPN/CFBD team id. |
| `team` | String | Team name. |
| `recruit_id` | String | 247Sports key of the recruit. |
| `player_name` | String | Full name of the recruit, including suffixes such as "Jr." when present (e.g., "Chris Durr Jr."). |
| `stars` | Int64 | Stars of the recruit at signing, 2 to 5; null when unrated. See rating_source. |
| `grade` | Float64 | 247Sports rating of the recruit at signing, on a scale of up to about 100; null when unrated. See rating_source. |
| `position` | String | Position the recruit is listed at. |
| `later_class` | Int64 | The next recruiting class that lists the same player, usually after junior college or a prep year; null when this is the last one. To count each player once, drop a row whose later_class is among the seasons you loaded. |
| `rating_source` | String | Where stars and grade come from: "247" for the 247Sports class page, "cfbd" for CollegeFootballData's copy from signing (players who changed schools or are in two classes), "247_moved" and "247_shared" for the class page where CollegeFootballData has no copy, so the rating can be from a later transfer or from the player's other class; null when unrated. |

```python
load_cfb_recruits(seasons=2024)
```

## load_cfb_returning_production

Release: [cfb_returning_production](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_returning_production) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_returning_production/cfb_returning_production_{season}.parquet`
### Returns {#load_cfb_returning_production-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (4-digit year). |
| `team_id` | Int64 | ESPN team id. |
| `off_returning` | Float64 | Share of the team's prior-season offensive production returning for the season. |
| `def_returning` | Float64 | Share of the team's prior-season defensive production returning for the season. |
| `overall_returning` | Float64 | Usage-weighted blend of the offensive and defensive returning-production shares. |
| `n_returning` | Int64 | Number of returning players counted in the returning-production calculation. |
| `def_basis` | String | Defensive measure behind def_returning: "participants" when the production season is 2014+ (tackle volume -- tackles, assists, tackles for loss, shared sacks, passes defended -- from load_cfb_play_participants), "pbp_splash" for 2004-2013 (sacks, interceptions, pass breakups and forced fumbles from play-by-play ids; no tackle volume, so not on the same scale), "box" when that source's release is missing and the ESPN player box stood in; null when def_returning is null. |
| `overall_basis` | String | "offense+defense" when overall_returning is the usage-weighted blend of off_returning and def_returning; "offense" when the team has no defensive value (e.g. production season 2003), so overall_returning equals off_returning. |
| `is_estimated` | Boolean | Whether the returning-production figures for the row were estimated rather than derived from complete data. |

```python
load_cfb_returning_production(seasons=2024)
```

## load_cfb_drives

Release: [espn_cfb_drives](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_drives) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_drives/drives_{season}.parquet`

:::caution[Coverage]
ESPN restarts the week number at 1 for the postseason, so week <= N alone pulls bowl and playoff games into a through-week-N cut. Lower-division playoff rounds also run as postseason weeks that overlap the regular-season numbers (2025: D-II and D-III rounds in postseason weeks 13-14, from November 22), while FBS conference championships are regular-season week 15. FCS playoff caveat: ESPN labels the FCS playoff rounds before the semifinals as regular season in most seasons since at least 2014 (all 20 such games in 2024 and 2025; 2025: weeks 14-16), so season_type == 'regular' keeps them; is_postseason marks them where the schedule's notes name the round, which they do not in 2016-2018 (blank notes) or for a few games in 2008, 2013 and 2014. For a through-week-N cut, filter season_type in ('regular', 'spring_regular') (spring_regular is 2020's spring season) and is_postseason == False first. The drives table carries no week column; join the schedule's week. season_type and season_type_id are load_cfb_schedule's columns, joined on game_id at load (for a game the schedule lacks: a pair the release already ships, else the play-by-play's own seasonType where the frame has it, else null). is_postseason is True for a postseason season type or a game whose schedule notes name the FCS, Division II or Division III championship bracket.
:::

### Returns {#load_cfb_drives-returns}

| col_name | type | description |
|---|---|---|
| `drive_id` | String | ESPN drive id, unique within the season. |
| `team_id` | Int64 | ESPN team id. |
| `result` | String | Drive result code (e.g. `PUNT`, `TD`). |
| `display_result` | String | Drive-result label (e.g. `Punt`, `Touchdown`). |
| `short_display_result` | String | Short drive-result label. |
| `description` | String | Summary of the drive, for example "8 plays, 75 yards, 3:28". |
| `yards` | Int64 | Total yards gained on the drive. |
| `offensive_plays` | Int64 | Number of offensive plays on the drive. |
| `is_score` | Boolean | `TRUE` if the drive resulted in a score. |
| `start_period` | Int64 | Period (quarter) in which the drive starts. |
| `start_yard_line` | Int64 | Yard line where the drive started, measured from the home team's goal line (0-100). |
| `start_clock` | String | Game clock display value at the start of the drive. |
| `start_text` | String | Field-position text at the start of the drive. |
| `end_period` | Int64 | Period (quarter) in which the drive ends. |
| `end_yard_line` | Int64 | Yard line where the drive ended, measured from the home team's goal line (0-100). |
| `end_clock` | String | Game clock display value at the end of the drive. |
| `time_elapsed` | String | Elapsed game time for the drive (`MM:SS`). |
| `n_plays` | Int64 | Number of entries in ESPN's raw plays array for the drive, which is generally at least offensive_plays because it also counts penalties and other non-offensive snaps. |
| `game_id` | Int64 | ESPN game identifier. |
| `season` | Int64 | Season (4-digit year). |
| `season_type` | String | The game's season-type label from load_cfb_schedule, joined on game_id at load: "regular", "postseason", "offseason" (all-star games), and 2020's "spring_regular" / "spring_postseason". A game the schedule lacks keeps a pair the release already ships, else takes the play-by-play seasonType where the frame has one, else is null. The table has no week column; join the schedule's week and filter season_type in ("regular", "spring_regular") before a through-week cut. FCS caveat: ESPN labels the FCS playoff rounds before the semifinals "regular" in most seasons since at least 2014 (all 20 such games in 2024 and 2025), so pair it with is_postseason == False. |
| `season_type_id` | Int64 | load_cfb_schedule's season-type integer for the game (1 preseason, 2 regular, 3 postseason, 4 offseason, 5 and 6 for 2020's spring regular season and postseason), joined on game_id at load. A game the schedule lacks keeps a pair the release already ships, else takes the play-by-play seasonType where the frame has one, else is null. |
| `is_postseason` | Boolean | True for a postseason game: a postseason season type (season_type_id 3, or 6 for 2020's spring postseason), or a game whose load_cfb_schedule notes name the FCS (I-AA), Division II or Division III championship bracket. That catches the FCS playoff rounds before the semifinals that ESPN labels season_type "regular" (20 of the 23 FCS bracket games in both 2024 and 2025). Conference title games are False. For a game the schedule lacks it follows season_type_id (null when that is null). Before 2019 ESPN's notes leave some FCS rounds unnamed (every round in 2016-2018), so those read False. |

```python
load_cfb_drives(seasons=2024)
```

## load_cfb_play_participants

Release: [espn_cfb_play_participants](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_play_participants) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_play_participants/play_participants_{season}.parquet`
### Returns {#load_cfb_play_participants-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game identifier. |
| `play_id` | Int64 | ESPN play id. |
| `kicker_player_name` | String | Display name of the kicker -- the FIRST participant in that role on the play. |
| `returner_player_name` | String | Display name of the player returning the kick or punt -- the FIRST participant in that role on the play. |
| `tackler_player_name` | String | Display name of a defender credited with the tackle -- the FIRST participant in that role on the play. |
| `rusher_player_name` | String | Display name of the ball carrier on a rush -- the FIRST participant in that role on the play. |
| `passer_player_name` | String | Display name of the passer -- the FIRST participant in that role on the play. |
| `receiver_player_name` | String | Display name of the targeted receiver -- the FIRST participant in that role on the play. |
| `assisted_by_player_name` | String | Display name of a defender credited with an assisted tackle -- the FIRST participant in that role on the play. |
| `scorer_player_name` | String | Display name of the player credited with the score -- the FIRST participant in that role on the play. |
| `pat_scorer_player_name` | String | Display name of the player credited with the point-after score -- the FIRST participant in that role on the play. |
| `punter_player_name` | String | Display name of the punter -- the FIRST participant in that role on the play. |
| `pass_defender_player_name` | String | Display name of the defender credited with defending the pass -- the FIRST participant in that role on the play. |
| `sacked_by_player_name` | String | Display name of a defender credited with the sack -- the FIRST participant in that role on the play. |
| `penalized_player_name` | String | Display name of the penalized player -- the FIRST participant in that role on the play. |
| `pat_passer_player_name` | String | Display name of the passer on the point-after attempt -- the FIRST participant in that role on the play. |
| `kicker_player_id` | String | ESPN athlete id of the kicker -- the FIRST participant in that role on the play. |
| `returner_player_id` | String | ESPN athlete id of the player returning the kick or punt -- the FIRST participant in that role on the play. |
| `tackler_player_id` | String | ESPN athlete id of a defender credited with the tackle -- the FIRST participant in that role on the play. |
| `rusher_player_id` | String | ESPN athlete id of the ball carrier on a rush -- the FIRST participant in that role on the play. |
| `passer_player_id` | String | ESPN athlete id of the passer -- the FIRST participant in that role on the play. |
| `receiver_player_id` | String | ESPN athlete id of the targeted receiver -- the FIRST participant in that role on the play. |
| `assisted_by_player_id` | String | ESPN athlete id of a defender credited with an assisted tackle -- the FIRST participant in that role on the play. |
| `scorer_player_id` | String | ESPN athlete id of the player credited with the score -- the FIRST participant in that role on the play. |
| `pat_scorer_player_id` | String | ESPN athlete id of the player credited with the point-after score -- the FIRST participant in that role on the play. |
| `punter_player_id` | String | ESPN athlete id of the punter -- the FIRST participant in that role on the play. |
| `pass_defender_player_id` | String | ESPN athlete id of the defender credited with defending the pass -- the FIRST participant in that role on the play. |
| `sacked_by_player_id` | String | ESPN athlete id of a defender credited with the sack -- the FIRST participant in that role on the play. |
| `penalized_player_id` | String | ESPN athlete id of the penalized player -- the FIRST participant in that role on the play. |
| `pat_passer_player_id` | String | ESPN athlete id of the passer on the point-after attempt -- the FIRST participant in that role on the play. |
| `kicker_player_names` | String | List of the display names of EVERY participant credited as the kicker on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `returner_player_names` | String | List of the display names of EVERY participant credited as the player returning the kick or punt on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `tackler_player_names` | String | List of the display names of EVERY participant credited as a defender credited with the tackle on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `rusher_player_names` | String | List of the display names of EVERY participant credited as the ball carrier on a rush on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `passer_player_names` | String | List of the display names of EVERY participant credited as the passer on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `receiver_player_names` | String | List of the display names of EVERY participant credited as the targeted receiver on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `assisted_by_player_names` | String | List of the display names of EVERY participant credited as a defender credited with an assisted tackle on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `scorer_player_names` | String | List of the display names of EVERY participant credited as the player credited with the score on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `pat_scorer_player_names` | String | List of the display names of EVERY participant credited as the player credited with the point-after score on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `punter_player_names` | String | List of the display names of EVERY participant credited as the punter on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `pass_defender_player_names` | String | List of the display names of EVERY participant credited as the defender credited with defending the pass on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `sacked_by_player_names` | String | List of the display names of EVERY participant credited as a defender credited with the sack on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `penalized_player_names` | String | List of the display names of EVERY participant credited as the penalized player on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `pat_passer_player_names` | String | List of the display names of EVERY participant credited as the passer on the point-after attempt on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `kicker_player_ids` | String | List of the athlete ids of EVERY participant credited as the kicker on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `returner_player_ids` | String | List of the athlete ids of EVERY participant credited as the player returning the kick or punt on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `tackler_player_ids` | String | List of the athlete ids of EVERY participant credited as a defender credited with the tackle on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `rusher_player_ids` | String | List of the athlete ids of EVERY participant credited as the ball carrier on a rush on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `passer_player_ids` | String | List of the athlete ids of EVERY participant credited as the passer on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `receiver_player_ids` | String | List of the athlete ids of EVERY participant credited as the targeted receiver on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `assisted_by_player_ids` | String | List of the athlete ids of EVERY participant credited as a defender credited with an assisted tackle on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `scorer_player_ids` | String | List of the athlete ids of EVERY participant credited as the player credited with the score on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `pat_scorer_player_ids` | String | List of the athlete ids of EVERY participant credited as the player credited with the point-after score on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `punter_player_ids` | String | List of the athlete ids of EVERY participant credited as the punter on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `pass_defender_player_ids` | String | List of the athlete ids of EVERY participant credited as the defender credited with defending the pass on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `sacked_by_player_ids` | String | List of the athlete ids of EVERY participant credited as a defender credited with the sack on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `penalized_player_ids` | String | List of the athlete ids of EVERY participant credited as the penalized player on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `pat_passer_player_ids` | String | List of the athlete ids of EVERY participant credited as the passer on the point-after attempt on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `season` | Int64 | Season (4-digit year). |
| `week` | Int64 | Game week of the season. |
| `recoverer_player_name` | String | Display name of the player who recovered the fumble -- the FIRST participant in that role on the play. |
| `fumbler_player_name` | String | Display name of the first (primary) player who fumbled on the play, from ESPN's per-play participants. |
| `forced_by_player_name` | String | Display name of the defender who forced the fumble -- the FIRST participant in that role on the play. |
| `recoverer_player_id` | String | ESPN athlete id of the player who recovered the fumble -- the FIRST participant in that role on the play. |
| `fumbler_player_id` | String | ESPN athlete id of the first (primary) player who fumbled on the play. |
| `forced_by_player_id` | String | ESPN athlete id of the defender who forced the fumble -- the FIRST participant in that role on the play. |
| `recoverer_player_names` | String | List of the display names of EVERY participant credited as the player who recovered the fumble on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `fumbler_player_names` | String | Display names of every player who fumbled on the play, as a list. |
| `forced_by_player_names` | String | List of the display names of EVERY participant credited as the defender who forced the fumble on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `recoverer_player_ids` | String | List of the athlete ids of EVERY participant credited as the player who recovered the fumble on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `fumbler_player_ids` | String | ESPN athlete ids of every player who fumbled on the play, as a list. |
| `forced_by_player_ids` | String | List of the athlete ids of EVERY participant credited as the defender who forced the fumble on the play, so multi-entry roles such as split sacks or gang tackles are not collapsed to one. |
| `blocker_player_name` | String | Display name of the player ESPN credits as the blocker -- the FIRST participant in that role on the play. ESPN almost never credits one: 2 plays in the whole 2026 file. |
| `blocker_player_id` | Int64 | ESPN athlete id of the player ESPN credits as the blocker -- the FIRST participant in that role on the play. ESPN almost never credits one: 2 plays in the whole 2026 file. |
| `blocker_position_id` | String | ESPN position id of the player ESPN credits as the blocker -- the FIRST participant in that role on the play, as listed in the game's participants. ESPN almost never credits one: 2 plays in the whole 2026 file. |
| `blocker_player_names` | String | List of the display names of EVERY participant ESPN credits as the blocker on the play. ESPN almost never credits one: 2 plays in the whole 2026 file. |
| `blocker_player_ids` | String | List of the athlete ids of EVERY participant ESPN credits as the blocker on the play. ESPN almost never credits one: 2 plays in the whole 2026 file. |
| `kicker_position_id` | String | ESPN position id of the kicker -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `returner_position_id` | String | ESPN position id of the player returning the kick or punt -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `penalized_position_id` | String | ESPN position id of the penalized player -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `passer_position_id` | String | ESPN position id of the passer -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `receiver_position_id` | String | ESPN position id of the targeted receiver -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `assisted_by_position_id` | String | ESPN position id of a defender credited with an assisted tackle -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `tackler_position_id` | String | ESPN position id of a defender credited with the tackle -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `punter_position_id` | String | ESPN position id of the punter -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `rusher_position_id` | String | ESPN position id of the ball carrier on a rush -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `pass_defender_position_id` | String | ESPN position id of the defender credited with defending the pass -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `scorer_position_id` | String | ESPN position id of the player credited with the score -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `pat_scorer_position_id` | String | ESPN position id of the player credited with the point-after score -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `sacked_by_position_id` | String | ESPN position id of a defender credited with the sack -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `recoverer_position_id` | String | ESPN position id of the player who recovered the fumble -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `fumbler_position_id` | String | ESPN position id of the fumbler -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `forced_by_position_id` | String | ESPN position id of the defender who forced the fumble -- the FIRST participant in that role on the play, as listed in the game's participants. |
| `pat_passer_position_id` | String | ESPN position id of the passer on the point-after attempt -- the FIRST participant in that role on the play, as listed in the game's participants. |

```python
load_cfb_play_participants(seasons=2024)
```

## load_cfb_game_rosters

Release: [espn_cfb_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_game_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_game_rosters/game_rosters_{season}.parquet`
### Returns {#load_cfb_game_rosters-returns}

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id. |
| `athlete_uid` | String | ESPN universal identifier for the athlete, a tilde-delimited string encoding sport, league and athlete id (e.g., "s:20~l:23~a:4427461"). |
| `athlete_guid` | String | ESPN globally unique identifier for the athlete, as a hyphenated UUID-style string. |
| `athlete_type` | String | Sport type ESPN assigns to the athlete record (e.g., "football"). |
| `first_name` | String | Athlete first name. |
| `last_name` | String | Athlete last name. |
| `full_name` | String | Athlete's full name as ESPN lists it on the game roster. |
| `athlete_display_name` | String | Player display name. |
| `short_name` | String | Athlete short name, such as "J. Williams". |
| `weight` | Float64 | Listed weight (lbs). |
| `display_weight` | String | Human-readable weight (e.g. `205 lbs`). |
| `height` | Float64 | Listed height (inches). |
| `display_height` | String | Human-readable height (e.g. `6' 1"`). |
| `slug` | String | URL slug of the player. |
| `jersey` | String | Jersey number. |
| `linked` | Boolean | Boolean flag ESPN carries on the athlete record; true on every row of the 2024 file. |
| `active` | Boolean | `TRUE` if the player was active for the game. |
| `alternate_ids_sdr` | String | ESPN's alternate SDR identifier for the athlete, from the athlete resource's alternateIds node, as a string (e.g., "4427461"). In the 2024 file it is the same number as the athlete id. |
| `birth_place_city` | String | City where the athlete was born (e.g., "Delray Beach"). |
| `birth_place_state` | String | State abbreviation of the athlete's birthplace (e.g., "FL"); null on about 1% of rows (2,226 of 231,077) in the 2024 release. |
| `birth_place_country` | String | Country of the athlete's birthplace (e.g., "USA", "Canada"). |
| `birth_country_alternate_id` | String | ESPN's internal alternate identifier for the athlete's birth country, paired with birth_place_country and the flag fields. |
| `birth_country_abbreviation` | String | Abbreviation of the athlete's birth country (e.g., "USA", "CAN"). |
| `headshot_href` | String | URL of the athlete headshot image. |
| `headshot_alt` | String | Alt text attached to the athlete's headshot image, typically the player's name; null when no headshot is available. |
| `flag_href` | String | URL of the birth-country flag image hosted on ESPN's CDN under teamlogos/countries. |
| `flag_alt` | String | Alt text ESPN attaches to the birth-country flag image, which is the country's name spelled out. |
| `flag_rel` | String | Stringified relationship list ESPN ships with the flag image; the only non-null value observed is a single country-flag entry. |
| `experience_years` | Float64 | Class year of the athlete as a number, starting at 1 for a freshman. |
| `experience_display_value` | String | Class-year label for the athlete's eligibility (e.g., "Senior", "Freshman"). |
| `experience_abbreviation` | String | Abbreviated class year of the athlete (e.g., "SR", "FR"). |
| `status_id` | String | ESPN athlete status id: 1 = active, 2 = inactive. |
| `status_name` | String | Athlete status: "Active" or "Inactive". |
| `status_type` | String | Athlete status in lower case: "active" or "inactive". |
| `status_abbreviation` | String | Status label ESPN ships in the abbreviation slot; despite the name it holds the full word (e.g., "Active", "Inactive"). |
| `position_id` | Int64 | ESPN position id. |
| `position_name` | String | Position name (e.g. `Quarterback`). |
| `position_display_name` | String | Human-readable position name. |
| `position_abbreviation` | String | Position abbreviation (e.g. `QB`). |
| `position_leaf` | Boolean | `TRUE` for a most-specific (leaf) position. |
| `position_parent_href` | String | ESPN API URL of the broader position group above a leaf position; null for a grouping position. |
| `hand_type` | String | Uppercase handedness code for the athlete (e.g., "LEFT", "RIGHT", "BOTH"); null for most players. |
| `hand_abbreviation` | String | One-letter handedness abbreviation (e.g., "L", "R", "B"); null for most players. |
| `hand_display_value` | String | Display label for the athlete's handedness (e.g., "Left", "Both"); null for most players. |
| `starter` | Boolean | `TRUE` if the athlete started the game. |
| `jersey_right` | String | Secondary or alternate jersey number display string from ESPN's roster record, distinct from the primary jersey number. |
| `valid` | Boolean | `TRUE` if the roster entry is flagged valid by ESPN. |
| `did_not_play` | Boolean | `TRUE` if the athlete did not play. |
| `display_name` | String | Display name of the athlete. |
| `athlete_href` | String | ESPN Core v2 API reference URL for the athlete's season record, ending in the athlete id. |
| `position_href` | String | ESPN Core v2 API reference URL for the position resource ESPN lists the athlete at. |
| `statistics_href` | String | ESPN Core v2 API reference URL for this athlete's stat line in this game, null for the roughly 71 percent of listed players who recorded no stats. |
| `team_id` | Int64 | ESPN team id. |
| `order` | Int64 | ESPN's order of the two teams in the game, 0 or 1. |
| `home_away` | String | `home` or `away`. |
| `winner` | Boolean | `TRUE` if this team won the game. |
| `team_guid` | String | ESPN globally unique identifier for the athlete's team, as a hyphenated UUID-style string. |
| `team_uid` | String | ESPN universal identifier for the team, a tilde-delimited string encoding sport, league and team id (e.g., "s:20~l:23~t:48"). |
| `team_slug` | String | URL slug of the team, such as "army-black-knights". |
| `team_location` | String | Team location / school name. |
| `team_name` | String | Team nickname. |
| `team_nickname` | String | Short name of the team, usually the school. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name. |
| `team_color` | String | Primary team color as a hex code without the leading #. |
| `team_alternate_color` | String | Alternate team color as a hex code without the leading #. |
| `is_active` | Boolean | ESPN's active flag for the team. |
| `is_all_star` | Boolean | Whether the team is an all-star team. |
| `team_alternate_ids_sdr` | String | The team's Sportradar alternate identifier, which maps one-to-one with team_id. |
| `logo_href` | String | URL of the default team logo. |
| `logo_dark_href` | String | URL of the dark-variant team logo. |
| `game_id` | Int64 | ESPN game identifier. |
| `season` | Int64 | Season (4-digit year). |
| `week` | Int64 | Game week of the season. |
| `citizenship` | String | Country of the athlete's citizenship (e.g., "USA"); null for nearly all rows. |
| `middle_name` | String | Athlete's middle name or initial (e.g., "J."); null for nearly all rows. |
| `age` | Float64 | Athlete's age in years as listed by ESPN; null for most rows. |
| `date_of_birth` | String | Player date of birth (if published). |
| `draft_display_text` | String | ESPN's summary of the player's NFL draft pick, for example "Year 2021 Round 6 Pick 203"; null when there is none. |
| `draft_round` | Float64 | NFL draft round; null for nearly every row. |
| `draft_year` | Float64 | NFL draft year; null for nearly every row. |
| `draft_selection` | Float64 | Overall NFL draft pick number; null for nearly every row. |
| `nickname` | String | Short name of the team, usually the school. |

```python
load_cfb_game_rosters(seasons=2024)
```

## load_cfb_linescores

Release: [espn_cfb_linescores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_linescores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_linescores/linescores_{season}.parquet`
### Returns {#load_cfb_linescores-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | ESPN team id. |
| `period` | Int64 | Period (quarter) number; 5 and up are overtime. |
| `value` | String | Points the team scored in the period. |
| `game_id` | Int64 | ESPN game identifier. |
| `season` | Int64 | Season (4-digit year). |

```python
load_cfb_linescores(seasons=2024)
```

## load_cfb_betting

Release: [espn_cfb_betting](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_betting) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_betting/betting_{season}.parquet`
### Returns {#load_cfb_betting-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game identifier. |
| `season` | Int64 | Season (4-digit year). |
| `week` | Int64 | Game week of the season. |
| `game_spread` | Float64 | Point spread for the game in points, signed from the home team's side, so a positive value means the home team is the underdog. |
| `over_under` | Float64 | Pregame over/under total. |
| `home_favorite` | Boolean | `TRUE` if the home team is the favorite. |
| `home_team_spread` | Float64 | Point spread for the game expressed from the home team's side, in points (e.g., -13.5). |
| `game_spread_available` | Boolean | True when a point spread was available for the game from an odds source. |
| `over_under_available` | Boolean | True for a market total and false for a defaulted or missing total. |
| `odds_source` | String | Provenance of the spread and over/under used for the game: summary_pickcenter when ESPN's own pickcenter carried them, core_odds_api when they came from the live odds endpoint, default when neither resolved, injected when supplied by an offline rebuild. |
| `odds_provider` | String | Pregame book selected from ESPN core odds. Older releases may omit this column. |
| `odds_line_type` | String | Selected core quote period (close, current or open). Older releases may omit this column. |

```python
load_cfb_betting(seasons=2024)
```

## load_cfb_fpi_weekly

Release: [cfb_fpi_weekly](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_fpi_weekly) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_fpi_weekly/cfb_fpi_weekly_{season}.parquet`
### Returns {#load_cfb_fpi_weekly-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (4-digit year). |
| `season_type` | Int64 | ESPN season type (2 = regular, 3 = postseason). |
| `week` | Int64 | Game week of the season. |
| `team_id` | Int64 | ESPN team id. |
| `last_updated` | String | Timestamp ESPN last refreshed the power index. |
| `run_date_time_key` | Int64 | ESPN's run key for the snapshot, as an integer timestamp (e.g. 20241021040000). This is the AS-OF date the snapshot represents, which is not the same as last_updated (when ESPN computed it); the gap between the two is what snapshot_is_contemporaneous flags. |
| `snapshot_out_of_sequence` | Boolean | True when this snapshot was computed AFTER one belonging to a later week of the same season type -- so it cannot be read as an as-of-that-week rating. Almost always the week-1 slot, which ESPN overwrites with a late-season computation (2024 week 1 is stamped 2024-12-15). Filter these out for any point-in-time or backtest use. |
| `fpi` | Float64 | Football Power Index that measures team's true strength on net points scale; expected point margin vs average opponent on neutral field. |
| `fpirank` | Float64 | ESPN's FPI rank field. Agrees with rank on 99.4% of rows; on the ~0.6% where they differ it is stale -- it never matches the rank implied by the published fpi, while rank always does. Prefer rank. |
| `projectedw` | Float64 | Projected overall W-L, accounting for results to date and FPI-based projections for remaining scheduled games (and potential conference championship games). May not sum to a whole number because of differing number of games played in each simulation. |
| `projectedl` | Float64 | Projected overall Losses, accounting for results to date and FPI-based projections for remaining scheduled games (including potential conference championship games). May not sum to a whole number because of differing number of games played in each simulation. |
| `projectedt` | Null | Projected ties. Always null -- college football abolished ties in 1996, and ESPN emits the key beside projectedw/projectedl without ever populating it. Retained so the column set matches the upstream payload. |
| `projectedwpctrank` | Float64 | Rank among FBS teams by projected win percentage. ESPN publishes the rank without the underlying percentage; derive it from projectedw and projectedl. |
| `probwinout` | Float64 | Percent of season simulations in which team won all remaining scheduled games as well as conference championship game (if applicable). |
| `probwinconf` | Float64 | Percent of season simulations in which team won its conference, incorporating chance of getting to and winning conference championship game (if applicable). Accounts for shared conference titles in conferences that allow them. |
| `sosremainingrank` | Float64 | Rank among all FBS teams of remaining schedule strength, from perspective of an average FBS team. |
| `accomplishment` | Float64 | Reflects chance that an average Top 25 team would have team's record or better, given the schedule. On a 0 to 100 scale, where 100 is best. |
| `accomplishmentrank` | Float64 | Strength of Record rank. Reflects chance that an average Top 25 team would have team's record or better, given the schedule. |
| `adjwins` | Float64 | Team's Wins adjusted for chance an average FBS team would have team's record or better, given the schedule. |
| `adjlosses` | Float64 | Team's Losses adjusted for chance an average FBS team would have team's record or better, given the schedule. |
| `adjwinpctrank` | Float64 | Rank among FBS teams by adjusted win percentage. ESPN publishes the rank without the underlying percentage; derive it from adjwins and adjlosses. 0 is an unranked placeholder, not a rank -- it appears where the underlying value is null. |
| `gamecontrol` | Float64 | Reflects chance that an average Top 25 team would control games from start to end the way this team did, given the schedule. On a 0 to 100 scale, where 100 is best. |
| `gamecontrolrank` | Float64 | Game Control rank. Reflects chance that an average Top 25 team would control games from start to end the way this team did, given the schedule. |
| `adjavgingamewp` | Float64 | Team's average in-game win probability adjusted for chance that an average FBS team would control games from start to end the way this team did, given the schedule. |
| `adjavgingamewprank` | Float64 | Rank among FBS teams by adjavgingamewp (average in-game win probability adjusted for opponent). Null for most pre-2019 snapshots. 0 is an unranked placeholder, not a rank. |
| `avgingamewp` | Float64 | Team's average in-game win probability across all plays of all games played, not adjusted for site or opponent. |
| `avgingamewprank` | Float64 | Team's average in-game win probability rank adjusted for chance that an average FBS team would control games from start to end the way this team did, given the schedule. |
| `avgsosrank` | Float64 | Rank among all FBS teams of games already played schedule strength, from perspective of an average Top 25 team. |
| `topsosrank` | Float64 | Rank among all FBS teams of games already played schedule strength, from perspective of an top FBS team. |
| `epaoffense` | Float64 | Offensive component of FPI. Offensive contribution to expected point margin vs average opponent on neutral field. |
| `epadefense` | Float64 | Defensive component of FPI. Defensive contribution to expected point margin vs average opponent on neutral field. |
| `epaspecialteams` | Float64 | Special teams component of FPI. Special teams contribution to expected point margin vs average opponent on neutral field. |
| `probwindiv` | Float64 | Percent of season simulations in which team won its conference division, for those conferences that have divisions. |
| `probmakeplayoffs` | Float64 | Chance to make the CFB Playoff, according to the Playoff Predictor. |
| `probmaketitlegame` | Float64 | Chance to make the CFB Playoff National Championship game, according to the Playoff Predictor. |
| `numwins` | Float64 | Actual wins to date at the time of the snapshot. Distinct from projectedw (full-season projection) and adjwins (opponent-adjusted). |
| `numlosses` | Float64 | Actual losses to date at the time of the snapshot. Distinct from projectedl (full-season projection) and adjlosses (opponent-adjusted). |
| `numties` | Float64 | Actual ties to date. Never nonzero -- college football abolished ties in 1996; the column is null or 0 in every published row. |
| `probwintitle` | Float64 | Chance to win the CFB Playoff National Championship, according to the Playoff Predictor. |
| `rankchange7days` | Float64 | FPI Rank change from previous week. |
| `prob6wins` | Float64 | Percent of season simulations in which a team won at least 6 games (typically bowl-eligible). |
| `rank` | Float64 | FPI rank among FBS teams for this snapshot (1 = best). Prefer this over fpirank: the two agree on 99.4% of rows, and on the ~0.6% where they differ, rank is always the one consistent with the published fpi value. |
| `offefficiency` | Float64 | Offensive efficiency on 0-100 scale; based on offense's contribution to scoring margin on per-play basis, adjusted for strength of opposing defenses faced. |
| `offefficiencyrank` | Float64 | Team's offensive efficiency rank among all FBS teams. |
| `defefficiency` | Float64 | Defensive efficiency on 0-100 scale; based on defense's contribution to scoring margin on per-play basis, adjusted for strength of opposing offenses faced. |
| `defefficiencyrank` | Float64 | Team's defensive efficiency rank among all FBS teams. |
| `stefficiency` | Float64 | Special teams efficiency on 0-100 scale; based on special teams' contribution to scoring margin on per-play basis, adjusted for strength of opposing special teams faced. |
| `stefficiencyrank` | Float64 | Team's special teams efficiency rank among all FBS teams. |
| `totefficiency` | Float64 | Net efficiency on 0-100 scale; incorporates offense, defense and special teams efficiencies into a single schedule-adjusted measure of per-play efficiency. |
| `totefficiencyrank` | Float64 | Team's overall efficiency rank among all FBS teams. |
| `snapshot_is_contemporaneous` | Boolean | True when the snapshot was computed inside its own season's window (August of the season year through February of the next), i.e. it is a live weekly run rather than a retrospective backfill. False for every row before 2015, which ESPN computed in one pass afterwards. A retrospective row is a reconstruction, not an as-of-week rating. |

```python
load_cfb_fpi_weekly(seasons=2024)
```

## load_cfb_power_index

Release: [espn_cfb_power_index](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_power_index) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_power_index/power_index_{season}.parquet`
### Returns {#load_cfb_power_index-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (4-digit year). |
| `game_id` | Int64 | ESPN game identifier. |
| `team_id` | Int64 | ESPN team id. |
| `teampredptdiff` | Float64 | Expected margin of victory for the FPI favorite. |
| `gameprojection` | Float64 | Team's predicted win percentage in this game at time of given BPI run. |
| `matchupquality` | Float64 | A measure of projected competitiveness and excitement in the game, using a 0 to 100 scale, with 100 as the most exciting. |
| `teamadjgamescore` | Null | A measure of how well a team performed compared to their expected performance and the expected performance of a typical top 25 team. |

```python
load_cfb_power_index(seasons=2024)
```

## load_cfb_model_pbp

Release: [espn_cfb_model_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_model_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_model_pbp/model_pbp_{season}.parquet`

:::caution[Coverage]
ESPN restarts the week number at 1 for the postseason, so week <= N alone pulls bowl and playoff games into a through-week-N cut. Lower-division playoff rounds also run as postseason weeks that overlap the regular-season numbers (2025: D-II and D-III rounds in postseason weeks 13-14, from November 22), while FBS conference championships are regular-season week 15. FCS playoff caveat: ESPN labels the FCS playoff rounds before the semifinals as regular season in most seasons since at least 2014 (all 20 such games in 2024 and 2025; 2025: weeks 14-16), so season_type == 'regular' keeps them; is_postseason marks them where the schedule's notes name the round, which they do not in 2016-2018 (blank notes) or for a few games in 2008, 2013 and 2014. For a through-week-N cut, filter season_type in ('regular', 'spring_regular') (spring_regular is 2020's spring season) and is_postseason == False first. season_type and season_type_id are load_cfb_schedule's columns, joined on game_id at load (for a game the schedule lacks: a pair the release already ships, else the play-by-play's own seasonType where the frame has it, else null). is_postseason is True for a postseason season type or a game whose schedule notes name the FCS, Division II or Division III championship bracket.
:::

### Returns {#load_cfb_model_pbp-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game identifier. |
| `id` | Int64 | ESPN play id, unique to each play. |
| `play_id` | Int64 | ESPN play id, the same value as id as an Int64, under the name the game-story and win-probability frames use; sdv-py adds it at load when the release does not ship it. |
| `sequenceNumber` | Int64 | ESPN's sequence number for the play, a large integer used to order plays within a game. |
| `game_play_number` | Int64 | Sequential play number within the game (excludes timeouts/end markers). |
| `drive.id` | String | ESPN's drive identifier, formed as the game id followed by the drive's sequence number within that game. |
| `season` | Int64 | Season (4-digit year). |
| `week` | Int64 | Game week of the season. |
| `period` | Int64 | Period (quarter) number. |
| `pos_team` | Int64 | ESPN team id of the team in possession at the start of the play. |
| `def_pos_team` | Int64 | ESPN team id of the team on defense at the start of the play. |
| `start.pos_team.name` | String | School name of the team with possession at the snap, taken from ESPN's team location field so it carries no mascot. |
| `homeTeamId` | Int64 | ESPN team id of the home team, read off the game header and stamped on every play. |
| `awayTeamId` | Int64 | ESPN team id of the away team, read off the game header and stamped on every play. |
| `homeTeamName` | String | Home team's school name from ESPN's team location field, without the mascot. |
| `awayTeamName` | String | Away team's school name from ESPN's team location field, without the mascot. |
| `type.text` | String | ESPN's play-type label, for example Rush, Pass Reception, Sack, Punt, Penalty, or Timeout. |
| `text` | String | Full play description. |
| `start.down` | Int64 | Down at the snap as ESPN reports it; 0 marks the small share of rows ESPN leaves without a down, overwhelmingly timeouts and penalty administrations. |
| `start.distance` | Int64 | Yards the offense needs for a first down at the snap, carried through from ESPN without correction. |
| `start.yardsToEndzone` | Int64 | Distance in yards from the offense's spot at the snap to the opponent's end zone, ranging 0 to 100. |
| `pos_score_diff_start` | Int64 | Score differential for the possession team at the start of the play. |
| `start.TimeSecsRem` | Int64 | Seconds remaining in the half from ESPN's clock stamp for this play, which is the end-of-play time in 2005 and 2007+ (the snap time in 2004 and most of 2006); tops out at 1800. |
| `start.is_home` | Boolean | True when the team holding possession at the snap is the home team. |
| `passing_down` | Boolean | True on second and eight or longer, third and five or longer, or fourth and five or longer, the standard obvious-passing-situation flag. |
| `pass` | Boolean | Binary flag for a passing play (includes sacks). |
| `rush` | Boolean | Binary flag for a rushing play. |
| `completion` | Boolean | Binary flag for a completed pass. |
| `scoring_play` | Boolean | `TRUE` if the play resulted in a score. |
| `statYardage` | Int64 | Yards gained on the play as ESPN reports it, negative on plays that lost yardage. |
| `passer_player_name` | String | Display name of the passer -- the FIRST participant in that role on the play. The participant source holds from 2014; earlier seasons have no ESPN participants, so the name is parsed from the play text and the id matched on the game roster (null when unmatched). |
| `passer_player_id` | Int64 | ESPN athlete id of the passer -- the FIRST participant in that role on the play. The participant source holds from 2014; earlier seasons have no ESPN participants, so the name is parsed from the play text and the id matched on the game roster (null when unmatched). |
| `rusher_player_name` | String | Display name of the ball carrier on a rush -- the FIRST participant in that role on the play. The participant source holds from 2014; earlier seasons have no ESPN participants, so the name is parsed from the play text and the id matched on the game roster (null when unmatched). |
| `rusher_player_id` | Int64 | ESPN athlete id of the ball carrier on a rush -- the FIRST participant in that role on the play. The participant source holds from 2014; earlier seasons have no ESPN participants, so the name is parsed from the play text and the id matched on the game roster (null when unmatched). |
| `receiver_player_name` | String | Display name of the targeted receiver -- the FIRST participant in that role on the play. The participant source holds from 2014; earlier seasons have no ESPN participants, so the name is parsed from the play text and the id matched on the game roster (null when unmatched). |
| `receiver_player_id` | Int64 | ESPN athlete id of the targeted receiver -- the FIRST participant in that role on the play. The participant source holds from 2014; earlier seasons have no ESPN participants, so the name is parsed from the play text and the id matched on the game roster (null when unmatched). |
| `ep_before` | Float64 | Expected points value before the play (cfbfastR EPA model). |
| `ep_after` | Float64 | Expected points value after the play (cfbfastR EPA model). |
| `epa` | Float64 | Expected points added on the play, the modeled change in expected points from before the play (ep_before) to after it (ep_after). |
| `wp_before` | Float64 | Win probability for the possession team before the play (0-1). |
| `wp_after` | Float64 | Win probability for the possession team after the play (0-1). |
| `wpa` | Float64 | Win Probability Added on the play (cfbfastR WP model output). |
| `completion_prob` | Float64 | Modeled probability the pass is completed. |
| `cpoe` | Float64 | Completion percentage over expected on the pass, the completion result (1 or 0) minus the modeled completion probability, as a fraction where higher is better. |
| `model_pbp_version` | String | Version of the model-scored play-by-play build. |
| `cp_model_version` | String | Version of the completion-probability model that scored the play. |
| `ep_model_version` | String | Version of the expected-points model that scored the play. |
| `wp_model_version` | String | Version of the win-probability model that scored the play. |
| `scored_date` | String | Date on which the play was scored by the models. |
| `season_type` | String | The game's season-type label from load_cfb_schedule, joined on game_id at load: "regular", "postseason", "offseason" (all-star games), and 2020's "spring_regular" / "spring_postseason". A game the schedule lacks keeps a pair the release already ships, else takes the play-by-play seasonType where the frame has one, else is null. ESPN restarts week at 1 for the postseason, so filter season_type in ("regular", "spring_regular") before a week <= N cut. FCS caveat: ESPN labels the FCS playoff rounds before the semifinals "regular" in most seasons since at least 2014 (all 20 such games in 2024 and 2025), so pair it with is_postseason == False. |
| `season_type_id` | Int64 | load_cfb_schedule's season-type integer for the game (1 preseason, 2 regular, 3 postseason, 4 offseason, 5 and 6 for 2020's spring regular season and postseason), joined on game_id at load. A game the schedule lacks keeps a pair the release already ships, else takes the play-by-play seasonType where the frame has one, else is null. |
| `is_postseason` | Boolean | True for a postseason game: a postseason season type (season_type_id 3, or 6 for 2020's spring postseason), or a game whose load_cfb_schedule notes name the FCS (I-AA), Division II or Division III championship bracket. That catches the FCS playoff rounds before the semifinals that ESPN labels season_type "regular" (20 of the 23 FCS bracket games in both 2024 and 2025). Conference title games are False. For a game the schedule lacks it follows season_type_id (null when that is null). Before 2019 ESPN's notes leave some FCS rounds unnamed (every round in 2016-2018), so those read False. |

```python
load_cfb_model_pbp(seasons=2024)
```
