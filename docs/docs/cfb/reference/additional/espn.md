---
title: "College football — additional Python functions — ESPN"
sidebar_label: "ESPN"
sidebar_position: 2
description: "College football — additional Python functions — ESPN — function reference in sdv-py, the SportsDataverse Python package."
---
# College football — additional Python functions — ESPN

### espn_cfb_calendar {#espn_cfb_calendar}

`espn_cfb_calendar(season: 'int | None' = None, groups: 'str | int | None' = None, ondays: 'bool | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

espn_cfb_calendar - look up the men's college football calendar for a given season

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` | `None` | Used to define different seasons. 2002 is the earliest available season. |
| `groups` | `int` | `None` | Used to define different divisions. 80 is FBS, 81 is FCS. |
| `ondays` | `boolean` | `None` | Used to return dates for calendar ondays |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

One row per calendar week of the requested season (`week`, `week_label`, `week_start_date`, `season_type`, ...); `season` is the `season` argument as passed (null when omitted). With `ondays=True` it is a different frame: one row per date with games (`dates`, `dateURL`, `url`).

| col_name | type | description |
|---|---|---|
| `week_label` | String | Week label as ESPN's calendar names it, e.g. Week 1. |
| `week_alternate_label` | String | Alternate week label ESPN ships next to week_label; usually the same text. |
| `week_detail` | String | Date span of the week as display text, e.g. Aug 22-Sep 7. |
| `week` | String | Game week of the season. |
| `week_start_date` | String | Start of the week window, an ISO 8601 UTC timestamp string (e.g. 2026-08-22T07:00Z). |
| `week_end_date` | String | End of the week window, an ISO 8601 UTC timestamp string (the last minute before the next week). |
| `season_type_label` | String | Name of the season segment the week belongs to, e.g. Regular Season or Postseason. |
| `season_type` | String | ESPN season type (2 = regular, 3 = postseason). |
| `season_type_start_date` | String | Start of that season segment, an ISO 8601 UTC timestamp string. |
| `season_type_end_date` | String | End of that season segment, an ISO 8601 UTC timestamp string. |
| `season` | Int64 | The season argument as passed (null when the call omits it); ondays=True returns a different frame (dates, dateURL, url). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `season` is less than 2002. |

**Example**

```python
from sportsdataverse.cfb import espn_cfb_calendar
cal = espn_cfb_calendar(season=2023)
print(cal.shape)

# Use ondays to get every scheduled date for the season

ondays = espn_cfb_calendar(season=2023, ondays=True)

# Pipeline next step (loop the URLs to scrape day-by-day)

cal = espn_cfb_calendar(season=2023, ondays=True)
urls = cal["url"].to_list()  # feed each into espn_cfb_schedule
```

### espn_cfb_game_rosters {#espn_cfb_game_rosters}

`espn_cfb_game_rosters(game_id: 'int', raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame | dict'`

espn_cfb_game_rosters() - Pull the game by id.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from espn_cfb_schedule(). |
| `raw` | `bool` | `False` | If True, returns the Core v2 competitors payload (dict) as ESPN sent it; its roster, team and athlete `$ref` links are not followed. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

Polars dataframe of game roster data with columns: 'athlete_id', 'athlete_uid', 'athlete_guid', 'athlete_type', 'first_name', 'last_name', 'full_name', 'athlete_display_name', 'short_name', 'weight', 'display_weight', 'height', 'display_height', 'age', 'date_of_birth', 'slug', 'jersey', 'linked', 'active', 'alternate_ids_sdr', 'birth_place_city', 'birth_place_state', 'birth_place_country', 'headshot_href', 'headshot_alt', 'experience_years', 'experience_display_value', 'experience_abbreviation', 'status_id', 'status_name', 'status_type', 'status_abbreviation', 'hand_type', 'hand_abbreviation', 'hand_display_value', 'draft_display_text', 'draft_round', 'draft_year', 'draft_selection', 'player_id', 'starter', 'valid', 'did_not_play', 'display_name', 'ejected', 'athlete_href', 'position_href', 'statistics_href', 'team_id', 'team_guid', 'team_uid', 'team_slug', 'team_location', 'team_name', 'team_nickname', 'team_abbreviation', 'team_display_name', 'team_short_display_name', 'team_color', 'team_alternate_color', 'is_active', 'is_all_star', 'team_alternate_ids_sdr', 'logo_href', 'logo_dark_href', 'game_id' plus the athlete's `position_id`, `position_name`, `position_display_name`, `position_abbreviation` and `position_leaf` (a leaf position also `position_parent_href`). With `raw=True`, the competitors payload (dict).

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id. |
| `athlete_uid` | String | ESPN universal identifier string for the athlete, a composite that encodes sport, league and athlete id. |
| `athlete_guid` | String | ESPN globally unique identifier (GUID) string for the athlete record. |
| `athlete_type` | String | Sport of the ESPN athlete record, from the type field of the Core v2 athlete resource (e.g., "football"). |
| `first_name` | String | Athlete first name. |
| `last_name` | String | Athlete last name. |
| `full_name` | String | Venue full name (e.g. `Tenney Stadium`). |
| `athlete_display_name` | String | Player display name. |
| `short_name` | String | Ranking source short name (e.g. `AP Poll`). |
| `weight` | Float64 | Listed weight (lbs). |
| `display_weight` | String | Human-readable weight (e.g. `205 lbs`). |
| `height` | Float64 | Listed height (inches). |
| `display_height` | String | Human-readable height (e.g. `6' 1"`). |
| `slug` | String | URL slug for the team. |
| `jersey` | String | Jersey number. |
| `linked` | Boolean | Boolean flag ESPN carries on the athlete record; true on every captured row. |
| `active` | Boolean | `TRUE` if the player was active for the game. |
| `alternate_ids_sdr` | String | Athlete's alternate ESPN id, taken from the `sdr` entry of the athlete's alternate ids; it can match `athlete_id`. |
| `birth_place_city` | String | City where the athlete was born, as listed on ESPN's athlete resource. |
| `birth_place_state` | String | State or province where the athlete was born, as listed on ESPN's athlete resource. |
| `birth_place_country` | String | Country where the athlete was born, as listed on ESPN's athlete resource. |
| `birth_country_alternate_id` | Int64 | ESPN's alternate numeric id for the athlete's country of birth, such as 1 for the USA. |
| `birth_country_abbreviation` | String | Three-letter abbreviation of the athlete's country of birth, such as USA. |
| `headshot_href` | String | URL of the athlete headshot image. |
| `headshot_alt` | String | Alt text for the athlete's headshot image. |
| `flag_href` | String | URL of the flag image for the country shown on the athlete's ESPN record. |
| `flag_alt` | String | Alt text for the country flag image in `flag_href`, giving the country's name or abbreviation, such as USA. |
| `flag_rel` | List | List of ESPN relation tags for the flag image in `flag_href`, such as ['country-flag']. |
| `experience_years` | Int64 | Years of experience. |
| `experience_display_value` | String | Display label for the athlete's experience level, as ESPN renders it (for college players, typically the class year). |
| `experience_abbreviation` | String | Abbreviated form of the athlete's experience level or class year. |
| `status_id` | Int64 | ESPN commitment status id. |
| `status_name` | String | Status-type key (e.g. `STATUS_FINAL`). |
| `status_type` | String | Status type. |
| `status_abbreviation` | String | Short code for the athlete's status on ESPN's athlete resource. |
| `position_id` | Int64 | ESPN's numeric identifier of the athlete's listed position (the Core v2 position resource id). |
| `position_name` | String | Name of the athlete's listed position from ESPN's position resource, e.g. Guard or Offensive Lineman. |
| `position_display_name` | String | Display form of the athlete's listed position as ESPN renders it; usually equal to position_name. |
| `position_abbreviation` | String | Short code of the athlete's listed position (e.g. G, F, RW, OL), from ESPN's position resource. |
| `position_leaf` | Boolean | Whether the position is a leaf of ESPN's position tree; False marks a grouping, not a specific role. |
| `position_parent_href` | String | ESPN API URL of the broader position group above a leaf position; null for a grouping position. |
| `hand_type` | String | Type code for the athlete's dominant hand from ESPN's athlete resource. |
| `hand_abbreviation` | String | Abbreviation for the athlete's dominant hand. |
| `hand_display_value` | String | Display label for the athlete's dominant hand. |
| `age` | Int64 | Athlete's age in years, as reported on ESPN's athlete resource. |
| `date_of_birth` | String | Player date of birth (if published). |
| `starter` | Boolean | `TRUE` if the athlete started the game. |
| `jersey_right` | String | Jersey number from the game roster entry, kept alongside the athlete record's `jersey` after the two are joined. |
| `valid` | Boolean | `TRUE` if the roster entry is flagged valid by ESPN. |
| `did_not_play` | Boolean | `TRUE` if the athlete did not play. |
| `display_name` | String | Human-readable metric name. |
| `athlete_href` | String | URL of the athlete's ESPN Core v2 athlete resource, taken from the game roster entry. |
| `position_href` | String | URL of the ESPN Core v2 position resource linked from the athlete's game roster entry. |
| `statistics_href` | String | URL of the ESPN Core v2 statistics resource for the athlete in this game, linked from the roster entry. |
| `team_id` | Int64 | ESPN team id. |
| `order` | Int64 | Team order within the competition (0 = first). |
| `home_away` | String | `home` or `away`. |
| `winner` | Boolean | `TRUE` if this team won the game. |
| `team_guid` | String | ESPN globally unique identifier (GUID) string for the athlete's team. |
| `team_uid` | String | ESPN universal identifier string for the team, a composite that encodes sport, league and team id. |
| `team_slug` | String | Team slug for the stat row. |
| `team_location` | String | Team location / school name. |
| `team_name` | String | Team nickname. |
| `team_nickname` | String | Team nickname label. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name. |
| `team_color` | String | Primary team color. |
| `team_alternate_color` | String | Alternate team color. |
| `is_active` | Boolean | Whether the team is currently active. |
| `is_all_star` | Boolean | Whether the team is an all-star team. |
| `team_alternate_ids_sdr` | String | Team's alternate ESPN id, taken from the `sdr` entry of the team's alternate ids. |
| `logo_href` | String | URL of the default team logo. |
| `logo_dark_href` | String | URL of the dark-variant team logo. |
| `game_id` | Int64 | ESPN game identifier. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN has no competitors, roster or athlete resource for the game (404), or every rostered athlete's `$ref` answered 404. A single 404 athlete is left out with a `UserWarning` and the rest of the roster is returned. |
| `AssetFetchError` | A fetch failed (403, 429, 5xx, a dropped connection); never treated as a missing athlete. |

**Example**

```python
from sportsdataverse.cfb import espn_cfb_game_rosters
rosters = espn_cfb_game_rosters(game_id=401628334)
print(rosters.shape)

# Pandas round-trip

rosters_pd = espn_cfb_game_rosters(game_id=401628334, return_as_pandas=True)
rosters_pd.head()

# Pipeline next step (filter to game starters)

import polars as pl
starters = espn_cfb_game_rosters(game_id=401628334).filter(
    pl.col("starter") == True
)
```

### espn_cfb_play_participants {#espn_cfb_play_participants}

`espn_cfb_play_participants(game_id: 'int', *, raw: 'bool' = False, return_as_pandas: 'bool' = False, resolve_missing: 'bool' = True, resolve_missing_max: 'int' = 50, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Pull ESPN per-play participants for a college-football game.

The college-football entry point of the shared
`sportsdataverse.football.play_participants.espn_play_participants`;
see it for the column contract (`{type}_player_name` / `{type}_player_id`
scalars plus the `{type}_player_names` / `{type}_player_ids` lists per
participant type ESPN ships).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | ESPN game / event identifier. |
| `raw` | `bool` | `False` | If True, returns the raw list of play-items dicts. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas DataFrame; otherwise polars. |
| `resolve_missing` | `bool` | `True` | Fetch athletes the sidecar omits from their `$ref`. |
| `resolve_missing_max` | `int` | `50` | Cap on those per-athlete requests (default 50). |

**Returns**

Polars (or pandas) DataFrame, one row per play with at least one participant (a play whose `participants[]` is empty has no row); the raw play dicts when `raw=True`. The `{type}_*` columns depend on the payload: a game carries only the participant types ESPN shipped for it. The returns table lists the union of the 17 types measured over 11,430 games of the cfbfastR-cfb-raw captures (2014-2026, measured in #999), each with its five columns.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `play_id` | Int64 | ESPN play id, the join key to the play-by-play frame. |
| `kicker_player_name` | String | Display name of the play's first participant ESPN types `kicker`; null when the play has none. |
| `passer_player_name` | String | Display name of the play's first participant ESPN types `passer`; null when the play has none. |
| `receiver_player_name` | String | Display name of the play's first participant ESPN types `receiver`; null when the play has none. |
| `rusher_player_name` | String | Display name of the play's first participant ESPN types `rusher`; null when the play has none. |
| `scorer_player_name` | String | Display name of the play's first participant ESPN types `scorer`; null when the play has none. |
| `returner_player_name` | String | Display name of the play's first participant ESPN types `returner`; null when the play has none. |
| `pass_defender_player_name` | String | Display name of the play's first participant ESPN types `passDefender`; null when the play has none. |
| `penalized_player_name` | String | Display name of the play's first participant ESPN types `penalized`; null when the play has none. |
| `sacked_by_player_name` | String | Display name of the play's first participant ESPN types `sackedBy`; null when the play has none. |
| `pat_scorer_player_name` | String | Display name of the play's first participant ESPN types `patScorer`; null when the play has none. |
| `punter_player_name` | String | Display name of the play's first participant ESPN types `punter`; null when the play has none. |
| `tackler_player_name` | String | Display name of the play's first participant ESPN types `tackler`; null when the play has none. |
| `assisted_by_player_name` | String | Display name of the play's first participant ESPN types `assistedBy`; null when the play has none. |
| `forced_by_player_name` | String | Display name of the play's first participant ESPN types `forcedBy`; null when the play has none. |
| `recoverer_player_name` | String | Display name of the play's first participant ESPN types `recoverer`; null when the play has none. |
| `pat_passer_player_name` | String | Display name of the play's first participant ESPN types `patPasser`; null when the play has none. |
| `fumbler_player_name` | String | Display name of the play's first participant ESPN types `fumbler`; null when the play has none. |
| `kicker_player_id` | String | ESPN athlete id of the play's first participant ESPN types `kicker`; null when the play has none. |
| `passer_player_id` | String | ESPN athlete id of the play's first participant ESPN types `passer`; null when the play has none. |
| `receiver_player_id` | String | ESPN athlete id of the play's first participant ESPN types `receiver`; null when the play has none. |
| `rusher_player_id` | String | ESPN athlete id of the play's first participant ESPN types `rusher`; null when the play has none. |
| `scorer_player_id` | String | ESPN athlete id of the play's first participant ESPN types `scorer`; null when the play has none. |
| `returner_player_id` | String | ESPN athlete id of the play's first participant ESPN types `returner`; null when the play has none. |
| `pass_defender_player_id` | String | ESPN athlete id of the play's first participant ESPN types `passDefender`; null when the play has none. |
| `penalized_player_id` | String | ESPN athlete id of the play's first participant ESPN types `penalized`; null when the play has none. |
| `sacked_by_player_id` | String | ESPN athlete id of the play's first participant ESPN types `sackedBy`; null when the play has none. |
| `pat_scorer_player_id` | String | ESPN athlete id of the play's first participant ESPN types `patScorer`; null when the play has none. |
| `punter_player_id` | String | ESPN athlete id of the play's first participant ESPN types `punter`; null when the play has none. |
| `tackler_player_id` | String | ESPN athlete id of the play's first participant ESPN types `tackler`; null when the play has none. |
| `assisted_by_player_id` | String | ESPN athlete id of the play's first participant ESPN types `assistedBy`; null when the play has none. |
| `forced_by_player_id` | String | ESPN athlete id of the play's first participant ESPN types `forcedBy`; null when the play has none. |
| `recoverer_player_id` | String | ESPN athlete id of the play's first participant ESPN types `recoverer`; null when the play has none. |
| `pat_passer_player_id` | String | ESPN athlete id of the play's first participant ESPN types `patPasser`; null when the play has none. |
| `fumbler_player_id` | String | ESPN athlete id of the play's first participant ESPN types `fumbler`; null when the play has none. |
| `kicker_position_id` | String | ESPN position id of the play's first participant ESPN types `kicker` (see sportsdataverse.football.positions); null when none. |
| `passer_position_id` | String | ESPN position id of the play's first participant ESPN types `passer` (see sportsdataverse.football.positions); null when none. |
| `receiver_position_id` | String | ESPN position id of the play's first participant ESPN types `receiver` (see sportsdataverse.football.positions); null when none. |
| `rusher_position_id` | String | ESPN position id of the play's first participant ESPN types `rusher` (see sportsdataverse.football.positions); null when none. |
| `scorer_position_id` | String | ESPN position id of the play's first participant ESPN types `scorer` (see sportsdataverse.football.positions); null when none. |
| `returner_position_id` | String | ESPN position id of the play's first participant ESPN types `returner` (see sportsdataverse.football.positions); null when none. |
| `pass_defender_position_id` | String | ESPN position id of the play's first participant ESPN types `passDefender` (see sportsdataverse.football.positions); null when none. |
| `penalized_position_id` | String | ESPN position id of the play's first participant ESPN types `penalized` (see sportsdataverse.football.positions); null when none. |
| `sacked_by_position_id` | String | ESPN position id of the play's first participant ESPN types `sackedBy` (see sportsdataverse.football.positions); null when none. |
| `pat_scorer_position_id` | String | ESPN position id of the play's first participant ESPN types `patScorer` (see sportsdataverse.football.positions); null when none. |
| `punter_position_id` | String | ESPN position id of the play's first participant ESPN types `punter` (see sportsdataverse.football.positions); null when none. |
| `tackler_position_id` | String | ESPN position id of the play's first participant ESPN types `tackler` (see sportsdataverse.football.positions); null when none. |
| `assisted_by_position_id` | String | ESPN position id of the play's first participant ESPN types `assistedBy` (see sportsdataverse.football.positions); null when none. |
| `forced_by_position_id` | String | ESPN position id of the play's first participant ESPN types `forcedBy` (see sportsdataverse.football.positions); null when none. |
| `recoverer_position_id` | String | ESPN position id of the play's first participant ESPN types `recoverer` (see sportsdataverse.football.positions); null when none. |
| `pat_passer_position_id` | String | ESPN position id of the play's first participant ESPN types `patPasser` (see sportsdataverse.football.positions); null when none. |
| `fumbler_position_id` | String | ESPN position id of the play's first participant ESPN types `fumbler` (see sportsdataverse.football.positions); null when none. |
| `kicker_player_names` | List | Display names of every participant ESPN types `kicker` on the play, in ESPN's order; [] when none. |
| `passer_player_names` | List | Display names of every participant ESPN types `passer` on the play, in ESPN's order; [] when none. |
| `receiver_player_names` | List | Display names of every participant ESPN types `receiver` on the play, in ESPN's order; [] when none. |
| `rusher_player_names` | List | Display names of every participant ESPN types `rusher` on the play, in ESPN's order; [] when none. |
| `scorer_player_names` | List | Display names of every participant ESPN types `scorer` on the play, in ESPN's order; [] when none. |
| `returner_player_names` | List | Display names of every participant ESPN types `returner` on the play, in ESPN's order; [] when none. |
| `pass_defender_player_names` | List | Display names of every participant ESPN types `passDefender` on the play, in ESPN's order; [] when none. |
| `penalized_player_names` | List | Display names of every participant ESPN types `penalized` on the play, in ESPN's order; [] when none. |
| `sacked_by_player_names` | List | Display names of every participant ESPN types `sackedBy` on the play, in ESPN's order; [] when none. |
| `pat_scorer_player_names` | List | Display names of every participant ESPN types `patScorer` on the play, in ESPN's order; [] when none. |
| `punter_player_names` | List | Display names of every participant ESPN types `punter` on the play, in ESPN's order; [] when none. |
| `tackler_player_names` | List | Display names of every participant ESPN types `tackler` on the play, in ESPN's order; [] when none. |
| `assisted_by_player_names` | List | Display names of every participant ESPN types `assistedBy` on the play, in ESPN's order; [] when none. |
| `forced_by_player_names` | List | Display names of every participant ESPN types `forcedBy` on the play, in ESPN's order; [] when none. |
| `recoverer_player_names` | List | Display names of every participant ESPN types `recoverer` on the play, in ESPN's order; [] when none. |
| `pat_passer_player_names` | List | Display names of every participant ESPN types `patPasser` on the play, in ESPN's order; [] when none. |
| `fumbler_player_names` | List | Display names of every participant ESPN types `fumbler` on the play, in ESPN's order; [] when none. |
| `kicker_player_ids` | List | ESPN athlete ids of every participant ESPN types `kicker` on the play, in ESPN's order; [] when none. |
| `passer_player_ids` | List | ESPN athlete ids of every participant ESPN types `passer` on the play, in ESPN's order; [] when none. |
| `receiver_player_ids` | List | ESPN athlete ids of every participant ESPN types `receiver` on the play, in ESPN's order; [] when none. |
| `rusher_player_ids` | List | ESPN athlete ids of every participant ESPN types `rusher` on the play, in ESPN's order; [] when none. |
| `scorer_player_ids` | List | ESPN athlete ids of every participant ESPN types `scorer` on the play, in ESPN's order; [] when none. |
| `returner_player_ids` | List | ESPN athlete ids of every participant ESPN types `returner` on the play, in ESPN's order; [] when none. |
| `pass_defender_player_ids` | List | ESPN athlete ids of every participant ESPN types `passDefender` on the play, in ESPN's order; [] when none. |
| `penalized_player_ids` | List | ESPN athlete ids of every participant ESPN types `penalized` on the play, in ESPN's order; [] when none. |
| `sacked_by_player_ids` | List | ESPN athlete ids of every participant ESPN types `sackedBy` on the play, in ESPN's order; [] when none. |
| `pat_scorer_player_ids` | List | ESPN athlete ids of every participant ESPN types `patScorer` on the play, in ESPN's order; [] when none. |
| `punter_player_ids` | List | ESPN athlete ids of every participant ESPN types `punter` on the play, in ESPN's order; [] when none. |
| `tackler_player_ids` | List | ESPN athlete ids of every participant ESPN types `tackler` on the play, in ESPN's order; [] when none. |
| `assisted_by_player_ids` | List | ESPN athlete ids of every participant ESPN types `assistedBy` on the play, in ESPN's order; [] when none. |
| `forced_by_player_ids` | List | ESPN athlete ids of every participant ESPN types `forcedBy` on the play, in ESPN's order; [] when none. |
| `recoverer_player_ids` | List | ESPN athlete ids of every participant ESPN types `recoverer` on the play, in ESPN's order; [] when none. |
| `pat_passer_player_ids` | List | ESPN athlete ids of every participant ESPN types `patPasser` on the play, in ESPN's order; [] when none. |
| `fumbler_player_ids` | List | ESPN athlete ids of every participant ESPN types `fumbler` on the play, in ESPN's order; [] when none. |

**Example**

```python
from sportsdataverse.cfb import espn_cfb_play_participants
participants = espn_cfb_play_participants(game_id=401628334)
print(participants.shape)
```

### espn_cfb_teams {#espn_cfb_teams}

`espn_cfb_teams(groups: 'int | str | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

espn_cfb_teams - look up the college football teams

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `groups` | `int` | `None` | Used to define different divisions. 80 is FBS, 81 is FCS. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

pl.DataFrame | pd.DataFrame: One row per team for the college football teams, with the columns in the returns table. A payload without teams returns a zero-row frame with those columns. The result is not cached: every call fetches (through the package's opt-in TTL response cache, `sportsdataverse.cache`, when it is on).

| col_name | type | description |
|---|---|---|
| `team_abbreviation` | String | Team abbreviation. |
| `team_alternate_color` | String | Alternate team color. |
| `team_color` | String | Primary team color. |
| `team_display_name` | String | Full team display name. |
| `team_id` | Int64 | ESPN team id. |
| `team_is_active` | Boolean | Whether ESPN flags the team as currently active. |
| `team_is_all_star` | Boolean | Whether ESPN flags the team as an all-star squad rather than a regular program; false for ordinary teams. |
| `team_location` | String | Team location / school name. |
| `team_logos` | List | List of the team's logo image entries, each with the image URL, width and height in pixels, alt text, and rel tags such as "full". |
| `team_name` | String | Team nickname. |
| `team_nickname` | String | Team nickname label. |
| `team_short_display_name` | String | Short team display name. |
| `team_slug` | String | Team slug for the stat row. |
| `team_uid` | String | ESPN composite unique identifier for the team, combining the sport, league and team ids, for example "s:20~l:23~t:2000". |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | ESPN rejected the request with HTTP 400 or 422. |
| `NoDataError` | ESPN answered 404 for the teams resource. |
| `AssetFetchError` | The fetch failed (403, 429, 5xx, a dropped connection); never returned as an empty frame. |

**Example**

```python
from sportsdataverse.cfb import espn_cfb_teams
teams = espn_cfb_teams()
print(teams.shape)

# Pull FCS teams (group 81)

fcs = espn_cfb_teams(groups=81, return_as_pandas=True)
fcs.head()

# Pipeline next step (build an abbreviation lookup)

teams = espn_cfb_teams()
abbr_map = dict(zip(teams["team_id"], teams["team_abbreviation"]))
```

### scoreboard_event_parsing {#scoreboard_event_parsing}

`scoreboard_event_parsing(event: 'dict') -> 'dict'`

Internal helper that flattens an ESPN scoreboard event dict into a shape

suitable for `pd.json_normalize`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event` | `dict` |  | A single scoreboard `events[*]` entry from the ESPN college-football scoreboard API. |

**Returns**

The same event dict, mutated in place with `home`/`away` copies of the competitors and trimmed of unused link/odds keys.

**Example**

```python
from sportsdataverse.cfb import espn_cfb_schedule
sched = espn_cfb_schedule(dates=2023, week=5)
```
