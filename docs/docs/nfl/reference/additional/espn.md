---
title: "NFL — additional Python functions — ESPN"
sidebar_label: "ESPN"
sidebar_position: 1
description: "NFL — additional Python functions — ESPN — function reference in sdv-py, the SportsDataverse Python package."
---
# NFL — additional Python functions — ESPN

### espn_nfl_calendar {#espn_nfl_calendar}

`espn_nfl_calendar(season: 'int | None' = None, ondays: 'bool | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

espn_nfl_calendar - look up the NFL calendar for a given season

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` | `None` | Used to define different seasons. 2002 is the earliest available season. |
| `ondays` | `boolean` | `None` | Used to return dates for calendar ondays |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

One row per calendar week of the requested season (`week`, `week_label`, `week_start_date`, `season_type`, ...); `season` is the `season` argument as passed (null when omitted). With `ondays=True` it is a different frame: one row per date with games (`dates`, `dateURL`, `url`).

| col_name | type | description |
|---|---|---|
| `week_label` | String | Week label as ESPN's calendar names it, e.g. Week 1. |
| `week_alternate_label` | String | Alternate week label ESPN ships next to week_label; usually the same text. |
| `week_detail` | String | Date span of the week as display text. |
| `week` | String | Season week. |
| `week_start_date` | String | Start of the week window, an ISO 8601 UTC timestamp string. |
| `week_end_date` | String | End of the week window, an ISO 8601 UTC timestamp string (the last minute before the next week). |
| `season_type_label` | String | Name of the season segment the week belongs to, e.g. Regular Season. |
| `season_type` | String | REG or POST indicating if the timeframe belongs to regular or post season. |
| `season_type_start_date` | String | Start of that season segment, an ISO 8601 UTC timestamp string. |
| `season_type_end_date` | String | End of that season segment, an ISO 8601 UTC timestamp string. |
| `season` | Int64 | The season argument as passed (null when the call omits it); ondays=True returns a different frame (dates, dateURL, url). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `season` is less than 2002. |

**Example**

```python
from sportsdataverse.nfl import espn_nfl_calendar
cal = espn_nfl_calendar(season=2024)

# Fetch the ondays-style flattened schedule URLs

on_days = espn_nfl_calendar(season=2024, ondays=True)

# Pandas round-trip

cal_pd = espn_nfl_calendar(season=2024, return_as_pandas=True)
```

### espn_nfl_game_rosters {#espn_nfl_game_rosters}

`espn_nfl_game_rosters(game_id: 'int', raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame | dict'`

espn_nfl_game_rosters() - Pull the game by id.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | Unique game_id, can be obtained from espn_nfl_schedule(). |
| `raw` | `bool` | `False` | If True, returns the Core v2 competitors payload (dict) as ESPN sent it; its roster, team and athlete `$ref` links are not followed. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

pl.DataFrame | pd.DataFrame | dict: Raw payload if requested, otherwise game roster data with columns: 'athlete_id', 'athlete_uid', 'athlete_guid', 'athlete_type', 'first_name', 'last_name', 'full_name', 'athlete_display_name', 'short_name', 'weight', 'display_weight', 'height', 'display_height', 'age', 'date_of_birth', 'slug', 'jersey', 'linked', 'active', 'alternate_ids_sdr', 'birth_place_city', 'birth_place_state', 'birth_place_country', 'headshot_href', 'headshot_alt', 'experience_years', 'experience_display_value', 'experience_abbreviation', 'status_id', 'status_name', 'status_type', 'status_abbreviation', 'hand_type', 'hand_abbreviation', 'hand_display_value', 'draft_display_text', 'draft_round', 'draft_year', 'draft_selection', 'player_id', 'starter', 'valid', 'did_not_play', 'display_name', 'ejected', 'athlete_href', 'position_href', 'statistics_href', 'team_id', 'team_guid', 'team_uid', 'team_slug', 'team_location', 'team_name', 'team_nickname', 'team_abbreviation', 'team_display_name', 'team_short_display_name', 'team_color', 'team_alternate_color', 'is_active', 'is_all_star', 'team_alternate_ids_sdr', 'logo_href', 'logo_dark_href', 'game_id' plus the athlete's `position_id`, `position_name`, `position_display_name`, `position_abbreviation` and `position_leaf` (a leaf position also `position_parent_href`). With `raw=True`, the competitors payload (dict).

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN's numeric identifier of the athlete from the Core v2 athlete resource; the key that joins the athlete to the game roster entry's player id. |
| `athlete_uid` | String | ESPN composite uid string of the athlete, taken from the athlete resource. |
| `athlete_guid` | String | ESPN globally unique identifier (GUID) string of the athlete. |
| `athlete_type` | String | Type tag ESPN's Core v2 athlete resource carries for the athlete. |
| `first_name` | String | First name of player |
| `last_name` | String | Last name of player |
| `full_name` | String | Full name as per NFL.com |
| `athlete_display_name` | String | Athlete's full name as ESPN displays it, from the athlete resource. |
| `short_name` | String | Player short name (i.e. "F.Last") |
| `weight` | Float64 | Official weight, in pounds |
| `display_weight` | String | Athlete's listed weight as a formatted display string with its unit (e.g., "225 lbs"). |
| `height` | Float64 | Official height, in inches |
| `display_height` | String | Athlete's listed height as a formatted feet-and-inches display string (e.g., "6' 2\""). |
| `age` | Int64 | Age as of last pipeline build, rounded to one decimal. Pipeline is built on a weekly basis. |
| `date_of_birth` | String | Athlete's date of birth, stored as a string. |
| `debut_year` | Int64 | Four-digit year of the player's NFL debut. |
| `slug` | String | URL-friendly slug of the athlete's name used in ESPN web paths. |
| `jersey` | String | Athlete's jersey number, stored as a string. |
| `linked` | Boolean | Boolean flag ESPN carries on the athlete record; true on every captured row. |
| `active` | Boolean | Whether ESPN's athlete resource lists the athlete as active; the roster entry's own active flag is dropped. |
| `alternate_ids_sdr` | String | ESPN's alternate SDR identifier for the athlete, from the athlete resource's alternateIds node, stored as a string. |
| `birth_place_city` | String | City where the athlete was born. |
| `birth_place_state` | String | State or province where the athlete was born; empty for many births outside the U.S. |
| `birth_place_country` | String | Country where the athlete was born. |
| `headshot_href` | String | Link to ESPN Headshot of Player |
| `headshot_alt` | String | Alt text for the athlete's headshot image, normally the athlete's name. |
| `projections_href` | String | ESPN API hyperlink reference URL for the player's statistical projection resource. |
| `contracts_href` | String | ESPN API hyperlink reference URL for the full list of the player's historical contract records. |
| `experience_years` | Int64 | Number of professional seasons of experience ESPN credits to the athlete. |
| `college_athlete_href` | String | ESPN API hyperlink reference URL for the athlete's college profile resource. |
| `contract_href` | String | ESPN API hyperlink reference URL for the player's full contract resource. |
| `contract_option_type` | Int64 |  |
| `contract_salary` | Int64 | Player's salary in dollars for the contract's season. |
| `contract_bonus` | Int64 | Signing or roster bonus amount (in dollars) associated with the player's current contract. |
| `contract_years_remaining` | Int64 | Number of years left on the player's contract, per ESPN. |
| `contract_signed_through` | Int64 | Final year of the player's current contract, expressed as a four-digit season year. |
| `contract_season_href` | String | ESPN API hyperlink reference URL for the specific season-level contract detail resource. |
| `contract_team_href` | String | ESPN API hyperlink reference URL for the team associated with the player's contract. |
| `contract_active` | Boolean | Whether ESPN marks the player's contract as active. |
| `status_id` | Int64 | ESPN numeric code for the athlete's roster status. |
| `status_name` | String | Name of the athlete's roster status (e.g., "Active"). |
| `status_type` | String | Type tag ESPN carries for the athlete's roster status. |
| `status_abbreviation` | String | Abbreviated form of the athlete's roster status. |
| `position_id` | Int64 | ESPN's numeric identifier of the athlete's listed position (the Core v2 position resource id). |
| `position_name` | String | Name of the athlete's listed position from ESPN's position resource, e.g. Guard or Offensive Lineman. |
| `position_display_name` | String | Display form of the athlete's listed position as ESPN renders it; usually equal to position_name. |
| `position_abbreviation` | String | Short code of the athlete's listed position (e.g. G, F, RW, OL), from ESPN's position resource. |
| `position_leaf` | Boolean | Whether the position is a leaf of ESPN's position tree; False marks a grouping, not a specific role. |
| `position_parent_href` | String | ESPN API URL of the broader position group above a leaf position; null for a grouping position. |
| `contract_salary_remaining` | Int64 |  |
| `draft_display_text` | String | Display summary of the athlete's draft selection, giving year, round, pick and drafting team. |
| `draft_round` | Int64 | Round that player was drafted in |
| `draft_year` | Int64 | Year that player was drafted |
| `draft_selection` | Int64 | Overall pick number at which the athlete was drafted. |
| `draft_team_href` | String | ESPN API hyperlink reference URL for the team that originally drafted this player. |
| `draft_pick_href` | String | ESPN API hyperlink reference URL for the draft-pick record associated with this player. |
| `hand_type` | String | Type tag ESPN carries for the athlete's handedness. |
| `hand_abbreviation` | String | Abbreviated form of the athlete's handedness. |
| `hand_display_value` | String | Display form of the athlete's handedness as ESPN renders it. |
| `starter` | Boolean | Whether the player is marked as a starter on the team's roster for this game. |
| `jersey_right` | String | Secondary or alternate jersey number display string used by ESPN (e.g., for special-game uniforms). |
| `valid` | Boolean |  |
| `did_not_play` | Boolean | Whether the game roster entry marks the player as not having played in the game. |
| `display_name` | String | Full name of player |
| `athlete_href` | String | ESPN API hyperlink reference URL for the athlete resource. |
| `position_href` | String | ESPN API hyperlink reference URL for the player's positional classification resource. |
| `statistics_href` | String | ESPN API hyperlink reference URL for the player's career statistics resource. |
| `team_id` | Int64 | ESPN's numeric identifier of the player's team in this game. |
| `order` | Int64 | Position of the team in the game's competitors list as ESPN orders it. |
| `home_away` | String | Whether the player's team was the home or away side, as "home" or "away". |
| `winner` | Boolean | Whether the player's team won the game, per the competitors payload. |
| `team_guid` | String | ESPN globally unique identifier (GUID) string of the team. |
| `team_uid` | String | ESPN composite uid string of the team. |
| `team_slug` | String | URL-friendly slug of the team name used in ESPN web paths. |
| `team_location` | String | Team's location or city name, the part before the nickname. |
| `team_name` | String | Team's nickname without the location (e.g., "Chiefs"). |
| `team_nickname` | String | Team's nickname (e.g., "Chiefs"). |
| `team_abbreviation` | String | Short team abbreviation (e.g., "KC"). |
| `team_display_name` | String | Full team name combining location and nickname (e.g., "Kansas City Chiefs"). |
| `team_short_display_name` | String | Shortened display name of the team, usually the nickname. |
| `team_color` | String | Primary brand color of the team, as a hex RGB string without the leading hash. |
| `team_alternate_color` | String | Alternate brand color of the team, as a hex RGB string without the leading hash. |
| `is_active` | Boolean | Active contract |
| `is_all_star` | Boolean | Whether ESPN flags the team as an all-star team rather than a regular franchise. |
| `team_alternate_ids_sdr` | String | SportsDataverse SDR alternate identifier for the team, used for cross-source joins. |
| `logo_href` | String | URL of the team's default logo image. |
| `logo_dark_href` | String | URL of the team's logo variant for dark backgrounds. |
| `game_id` | Int64 | Ten digit identifier for NFL game. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN has no competitors, roster or athlete resource for the game (404), or every rostered athlete's `$ref` answered 404. A single 404 athlete is left out with a `UserWarning` and the rest of the roster is returned. |
| `AssetFetchError` | A fetch failed (403, 429, 5xx, a dropped connection); never treated as a missing athlete. |

**Example**

```python
from sportsdataverse.nfl import espn_nfl_game_rosters
rosters = espn_nfl_game_rosters(game_id=401220403)
rosters.shape

# Pandas round-trip with home/away split

rosters_pd = espn_nfl_game_rosters(game_id=401220403, return_as_pandas=True)
home = rosters_pd[rosters_pd["home_away"] == "home"]
away = rosters_pd[rosters_pd["home_away"] == "away"]
```

### espn_nfl_play_participants {#espn_nfl_play_participants}

`espn_nfl_play_participants(game_id: 'int', *, raw: 'bool' = False, return_as_pandas: 'bool' = False, resolve_missing: 'bool' = True, resolve_missing_max: 'int' = 50, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Pull ESPN per-play participants for an NFL game.

One row per play keyed by `play_id` with `{type}_player_name` /
`{type}_player_id` scalars (first occurrence) and `{type}_player_names`
/ `{type}_player_ids` lists for every participant type ESPN ships
(`passer`, `rusher`, `receiver`, `tackler`, `sacked_by`,
`forced_by`, `pass_defender`, `kicker`, `punter`, `returner`,
`recoverer`, `scorer`, `pat_scorer`, `penalized`, `assisted_by`).
`NFLPlayProcess` runs it on the live path to overwrite the text-extracted
names and ids.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int` |  | ESPN game / event identifier. |
| `raw` | `bool` | `False` | If True, returns the raw list of play-items dicts. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas DataFrame; otherwise polars. |
| `resolve_missing` | `bool` | `True` | Fetch athletes the sidecar omits from their `$ref`. |
| `resolve_missing_max` | `int` | `50` | Cap on those per-athlete requests (default 50). |

**Returns**

Polars (or pandas) DataFrame, one row per play with at least one participant (a play whose `participants[]` is empty has no row); the raw play dicts when `raw=True`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `play_id` | Int64 | ESPN play id, the join key to the play-by-play frame. |
| `kicker_player_name` | String | Display name of the play's first participant ESPN types `kicker`; null when the play has none. |
| `returner_player_name` | String | Display name of the play's first participant ESPN types `returner`; null when the play has none. |
| `assisted_by_player_name` | String | Display name of the play's first participant ESPN types `assistedBy`; null when the play has none. |
| `other_player_name` | String | Display name of the play's first participant ESPN types `other`; null when the play has none. |
| `passer_player_name` | String | Display name of the play's first participant ESPN types `passer`; null when the play has none. |
| `receiver_player_name` | String | Display name of the play's first participant ESPN types `receiver`; null when the play has none. |
| `rusher_player_name` | String | Display name of the play's first participant ESPN types `rusher`; null when the play has none. |
| `tackler_player_name` | String | Display name of the play's first participant ESPN types `tackler`; null when the play has none. |
| `pass_defender_player_name` | String | Display name of the play's first participant ESPN types `passDefender`; null when the play has none. |
| `scorer_player_name` | String | Display name of the play's first participant ESPN types `scorer`; null when the play has none. |
| `pat_scorer_player_name` | String | Display name of the play's first participant ESPN types `patScorer`; null when the play has none. |
| `penalized_player_name` | String | Display name of the play's first participant ESPN types `penalized`; null when the play has none. |
| `punter_player_name` | String | Display name of the play's first participant ESPN types `punter`; null when the play has none. |
| `fumbler_player_name` | String | Display name of the play's first participant ESPN types `fumbler`; null when the play has none. |
| `forced_by_player_name` | String | Display name of the play's first participant ESPN types `forcedBy`; null when the play has none. |
| `recoverer_player_name` | String | Display name of the play's first participant ESPN types `recoverer`; null when the play has none. |
| `sacked_by_player_name` | String | Display name of the play's first participant ESPN types `sackedBy`; null when the play has none. |
| `snapper_player_name` | String | Display name of the play's first participant ESPN types `snapper`; null when the play has none. |
| `holder_player_name` | String | String name for the holder on the kick, the first one listed when ESPN's participants name more than one. |
| `kicker_player_id` | String | ESPN athlete id of the play's first participant ESPN types `kicker`; null when the play has none. |
| `returner_player_id` | String | ESPN athlete id of the play's first participant ESPN types `returner`; null when the play has none. |
| `assisted_by_player_id` | String | ESPN athlete id of the play's first participant ESPN types `assistedBy`; null when the play has none. |
| `other_player_id` | String | ESPN athlete id of the play's first participant ESPN types `other`; null when the play has none. |
| `passer_player_id` | String | ESPN athlete id of the play's first participant ESPN types `passer`; null when the play has none. |
| `receiver_player_id` | String | ESPN athlete id of the play's first participant ESPN types `receiver`; null when the play has none. |
| `rusher_player_id` | String | ESPN athlete id of the play's first participant ESPN types `rusher`; null when the play has none. |
| `tackler_player_id` | String | ESPN athlete id of the play's first participant ESPN types `tackler`; null when the play has none. |
| `pass_defender_player_id` | String | ESPN athlete id of the play's first participant ESPN types `passDefender`; null when the play has none. |
| `scorer_player_id` | String | ESPN athlete id of the play's first participant ESPN types `scorer`; null when the play has none. |
| `pat_scorer_player_id` | String | ESPN athlete id of the play's first participant ESPN types `patScorer`; null when the play has none. |
| `penalized_player_id` | String | ESPN athlete id of the play's first participant ESPN types `penalized`; null when the play has none. |
| `punter_player_id` | String | ESPN athlete id of the play's first participant ESPN types `punter`; null when the play has none. |
| `fumbler_player_id` | String | ESPN athlete id of the play's first participant ESPN types `fumbler`; null when the play has none. |
| `forced_by_player_id` | String | ESPN athlete id of the play's first participant ESPN types `forcedBy`; null when the play has none. |
| `recoverer_player_id` | String | ESPN athlete id of the play's first participant ESPN types `recoverer`; null when the play has none. |
| `sacked_by_player_id` | String | ESPN athlete id of the play's first participant ESPN types `sackedBy`; null when the play has none. |
| `snapper_player_id` | String | ESPN athlete id of the play's first participant ESPN types `snapper`; null when the play has none. |
| `holder_player_id` | String | Unique ESPN identifier for the holder on the kick, the first one listed when ESPN's participants name more than one. |
| `kicker_position_id` | String | ESPN position id of the play's first participant ESPN types `kicker` (see sportsdataverse.football.positions); null when none. |
| `returner_position_id` | String | ESPN position id of the play's first participant ESPN types `returner` (see sportsdataverse.football.positions); null when none. |
| `assisted_by_position_id` | String | ESPN position id of the play's first participant ESPN types `assistedBy` (see sportsdataverse.football.positions); null when none. |
| `other_position_id` | String | ESPN position id of the play's first participant ESPN types `other` (see sportsdataverse.football.positions); null when none. |
| `passer_position_id` | String | ESPN position id of the play's first participant ESPN types `passer` (see sportsdataverse.football.positions); null when none. |
| `receiver_position_id` | String | ESPN position id of the play's first participant ESPN types `receiver` (see sportsdataverse.football.positions); null when none. |
| `rusher_position_id` | String | ESPN position id of the play's first participant ESPN types `rusher` (see sportsdataverse.football.positions); null when none. |
| `tackler_position_id` | String | ESPN position id of the play's first participant ESPN types `tackler` (see sportsdataverse.football.positions); null when none. |
| `pass_defender_position_id` | String | ESPN position id of the play's first participant ESPN types `passDefender` (see sportsdataverse.football.positions); null when none. |
| `scorer_position_id` | String | ESPN position id of the play's first participant ESPN types `scorer` (see sportsdataverse.football.positions); null when none. |
| `pat_scorer_position_id` | String | ESPN position id of the play's first participant ESPN types `patScorer` (see sportsdataverse.football.positions); null when none. |
| `penalized_position_id` | String | ESPN position id of the play's first participant ESPN types `penalized` (see sportsdataverse.football.positions); null when none. |
| `punter_position_id` | String | ESPN position id of the play's first participant ESPN types `punter` (see sportsdataverse.football.positions); null when none. |
| `fumbler_position_id` | String | ESPN position id of the play's first participant ESPN types `fumbler` (see sportsdataverse.football.positions); null when none. |
| `forced_by_position_id` | String | ESPN position id of the play's first participant ESPN types `forcedBy` (see sportsdataverse.football.positions); null when none. |
| `recoverer_position_id` | String | ESPN position id of the play's first participant ESPN types `recoverer` (see sportsdataverse.football.positions); null when none. |
| `sacked_by_position_id` | String | ESPN position id of the play's first participant ESPN types `sackedBy` (see sportsdataverse.football.positions); null when none. |
| `snapper_position_id` | String | ESPN position id of the play's first participant ESPN types `snapper` (see sportsdataverse.football.positions); null when none. |
| `holder_position_id` | String | ESPN position id of the play's first participant ESPN types `holder` (see sportsdataverse.football.positions); null when none. |
| `kicker_player_names` | List | Display names of every participant ESPN types `kicker` on the play, in ESPN's order; [] when none. |
| `returner_player_names` | List | Display names of every participant ESPN types `returner` on the play, in ESPN's order; [] when none. |
| `assisted_by_player_names` | List | Display names of every participant ESPN types `assistedBy` on the play, in ESPN's order; [] when none. |
| `other_player_names` | List | Display names of every participant ESPN types `other` on the play, in ESPN's order; [] when none. |
| `passer_player_names` | List | Display names of every participant ESPN types `passer` on the play, in ESPN's order; [] when none. |
| `receiver_player_names` | List | Display names of every participant ESPN types `receiver` on the play, in ESPN's order; [] when none. |
| `rusher_player_names` | List | Display names of every participant ESPN types `rusher` on the play, in ESPN's order; [] when none. |
| `tackler_player_names` | List | Display names of every participant ESPN types `tackler` on the play, in ESPN's order; [] when none. |
| `pass_defender_player_names` | List | Display names of every participant ESPN types `passDefender` on the play, in ESPN's order; [] when none. |
| `scorer_player_names` | List | Display names of every participant ESPN types `scorer` on the play, in ESPN's order; [] when none. |
| `pat_scorer_player_names` | List | Display names of every participant ESPN types `patScorer` on the play, in ESPN's order; [] when none. |
| `penalized_player_names` | List | Display names of every participant ESPN types `penalized` on the play, in ESPN's order; [] when none. |
| `punter_player_names` | List | Display names of every participant ESPN types `punter` on the play, in ESPN's order; [] when none. |
| `fumbler_player_names` | List | Display names of every participant ESPN types `fumbler` on the play, in ESPN's order; [] when none. |
| `forced_by_player_names` | List | Display names of every participant ESPN types `forcedBy` on the play, in ESPN's order; [] when none. |
| `recoverer_player_names` | List | Display names of every participant ESPN types `recoverer` on the play, in ESPN's order; [] when none. |
| `sacked_by_player_names` | List | Display names of every participant ESPN types `sackedBy` on the play, in ESPN's order; [] when none. |
| `snapper_player_names` | List | Display names of every participant ESPN types `snapper` on the play, in ESPN's order; [] when none. |
| `holder_player_names` | List | Display names of every participant ESPN types `holder` on the play, in ESPN's order; [] when none. |
| `kicker_player_ids` | List | ESPN athlete ids of every participant ESPN types `kicker` on the play, in ESPN's order; [] when none. |
| `returner_player_ids` | List | ESPN athlete ids of every participant ESPN types `returner` on the play, in ESPN's order; [] when none. |
| `assisted_by_player_ids` | List | List of ESPN athlete ids for every player ESPN lists as an `assisted_by` participant on the play. |
| `other_player_ids` | List | ESPN athlete ids of every participant ESPN types `other` on the play, in ESPN's order; [] when none. |
| `passer_player_ids` | List | ESPN athlete ids of every participant ESPN types `passer` on the play, in ESPN's order; [] when none. |
| `receiver_player_ids` | List | ESPN athlete ids of every participant ESPN types `receiver` on the play, in ESPN's order; [] when none. |
| `rusher_player_ids` | List | ESPN athlete ids of every participant ESPN types `rusher` on the play, in ESPN's order; [] when none. |
| `tackler_player_ids` | List | List of ESPN athlete ids for every player ESPN lists as a tackler on the play. |
| `pass_defender_player_ids` | List | ESPN athlete ids of every participant ESPN types `passDefender` on the play, in ESPN's order; [] when none. |
| `scorer_player_ids` | List | ESPN athlete ids of every participant ESPN types `scorer` on the play, in ESPN's order; [] when none. |
| `pat_scorer_player_ids` | List | ESPN athlete ids of every participant ESPN types `patScorer` on the play, in ESPN's order; [] when none. |
| `penalized_player_ids` | List | ESPN athlete ids of every participant ESPN types `penalized` on the play, in ESPN's order; [] when none. |
| `punter_player_ids` | List | ESPN athlete ids of every participant ESPN types `punter` on the play, in ESPN's order; [] when none. |
| `fumbler_player_ids` | List | ESPN athlete ids of every participant ESPN types `fumbler` on the play, in ESPN's order; [] when none. |
| `forced_by_player_ids` | List | ESPN athlete ids of every participant ESPN types `forcedBy` on the play, in ESPN's order; [] when none. |
| `recoverer_player_ids` | List | ESPN athlete ids of every participant ESPN types `recoverer` on the play, in ESPN's order; [] when none. |
| `sacked_by_player_ids` | List | ESPN athlete ids of every participant ESPN types `sackedBy` on the play, in ESPN's order; [] when none. |
| `snapper_player_ids` | List | ESPN athlete ids of every participant ESPN types `snapper` on the play, in ESPN's order; [] when none. |
| `holder_player_ids` | List | ESPN athlete ids of every participant ESPN types `holder` on the play, in ESPN's order; [] when none. |

**Example**

```python
from sportsdataverse.nfl import espn_nfl_play_participants
participants = espn_nfl_play_participants(game_id=401872922)
print(participants.select("play_id", "passer_player_name", "passer_player_id").head())
```

### espn_nfl_player_stats {#espn_nfl_player_stats}

`espn_nfl_player_stats(athlete_id: 'int', season: 'int', *, season_type: 'str' = 'regular', total: 'bool' = False, raw: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Pull an NFL athlete's ESPN **season** stat line as one wide row.

See `sportsdataverse.wbb.espn_wbb_player_stats` for full
documentation of the wide return shape, the `{category}_{stat}` stat
columns (for football: `passing_*`, `rushing_*`, `receiving_*`,
`scoring_*`, ...), the athlete / team metadata blocks, and the
`season_type` / `total` parameters. For the richer multi-category
web-v3 payload use `sportsdataverse.nfl.espn_nfl_player_stats_v3`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `athlete_id` | `int` |  | ESPN NFL athlete identifier (e.g. `3139477` for Patrick Mahomes). |
| `season` | `int` |  | Season year, used in the core-v2 path. |
| `season_type` | `str` | `'regular'` | `"regular"` (type 2) or `"postseason"` (type 3). |
| `total` | `bool` | `False` | Forward-compat totals passthrough. |
| `raw` | `bool` | `False` | If True, returns the raw core-v2 statistics JSON dict. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas DataFrame; else polars. |

**Returns**

A single-row wide DataFrame (polars by default). When `raw=True` returns the raw statistics JSON `dict`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | 4 digit number indicating to which season(s) the specified timeframe belongs to. |
| `season_type` | String | REG or POST indicating if the timeframe belongs to regular or post season. |
| `total` | Boolean | The sum of each team's score in the game. Equals h_score + v_score. Is NA for games which haven't yet been played. Convenient for evaluating over/under total bets. |
| `athlete_id` | Int64 | ESPN athlete identifier; falls back to the requested athlete_id when the athlete node could not be fetched. |
| `athlete_uid` | String | ESPN universal identifier string for the athlete, a composite of sport, league and athlete ids. |
| `athlete_guid` | String | ESPN globally unique identifier (GUID) string for the athlete. |
| `athlete_type` | String | Athlete type label from the ESPN athlete node, typically naming the sport (e.g., "football"). |
| `first_name` | String | First name of player |
| `last_name` | String | Last name of player |
| `full_name` | String | Full name as per NFL.com |
| `display_name` | String | Full name of player |
| `short_name` | String | Player short name (i.e. "F.Last") |
| `weight` | Float64 | Official weight, in pounds |
| `display_weight` | String | Athlete's weight formatted for display, with unit (e.g., "225 lbs"). |
| `height` | Float64 | Official height, in inches |
| `display_height` | String | Athlete's height formatted for display in feet and inches (e.g., "6' 2\""). |
| `age` | Int64 | Age as of last pipeline build, rounded to one decimal. Pipeline is built on a weekly basis. |
| `date_of_birth` | String | Athlete's date of birth as listed by ESPN, stored as text. |
| `jersey` | String | Jersey number ESPN lists for the athlete, stored as text. |
| `slug` | String | URL-friendly slug of the athlete's name used in ESPN web paths. |
| `active` | Boolean | Whether ESPN lists the athlete as active. |
| `position_id` | Int64 | ESPN identifier of the athlete's position. |
| `position_name` | String | Full name of the athlete's position (e.g., "Quarterback"). |
| `position_display_name` | String | Display label of the athlete's position (e.g., "Quarterback"). |
| `position_abbreviation` | String | Short abbreviation of the athlete's position (e.g., "QB"). |
| `college_name` | String | Official college (usually the last one attended) |
| `status_id` | Int64 | ESPN identifier of the athlete's roster status. |
| `status_name` | String | Name of the athlete's roster status (e.g., "Active"), falling back to the status type when no name is given. |
| `general_fumbles` | Float64 | Total number of times the player fumbled the ball regardless of who recovered it. |
| `general_fumbles_lost` | Float64 | Number of fumbles by the player that were subsequently recovered by the opposing team. |
| `general_fumbles_forced` | Float64 | Number of fumbles the player forced from opposing ball carriers. |
| `general_fumbles_forced_primary` | Float64 | Number of fumbles forced where the player was credited as the primary forcer rather than an assist. |
| `general_fumbles_recovered` | Float64 | Number of fumbles (own or opponent's) recovered by the player. |
| `general_fumbles_recovered_yards` | Float64 | Total yards gained on fumble recoveries returned by the player. |
| `general_fumbles_touchdowns` | Float64 | Number of touchdowns scored by the player on fumble recoveries. |
| `general_games_played` | Float64 | Number of games the player appeared in during the season and season type requested. |
| `general_offensive_two_pt_returns` | Float64 | Number of two-point conversion attempts the player's offense returned defensively for a score. |
| `general_offensive_fumbles_touchdowns` | Float64 | Number of touchdowns scored by recovering an offensive team fumble (e.g., a fumble recovered in the end zone). |
| `general_defensive_fumbles_touchdowns` | Float64 | Number of touchdowns scored by recovering or returning an opponent's fumble on the defensive side. |
| `passing_avg_gain` | Float64 | Average yards gained per passing attempt including sacks. |
| `passing_completion_pct` | Float64 | Percentage of pass attempts that resulted in a completed reception (completions divided by attempts). |
| `passing_completions` | Float64 | Total number of pass attempts completed by the player. |
| `passing_espnqb_rating` | Float64 | ESPN's proprietary composite quarterback rating blending efficiency, usage, and situational performance into a single metric. |
| `passing_interception_pct` | Float64 | Percentage of pass attempts that resulted in an interception (interceptions divided by attempts). |
| `passing_interceptions` | Float64 | Total number of passes thrown that were intercepted by the opposing defense. |
| `passing_long_passing` | Float64 | Longest completed pass in yards recorded by the player during the period. |
| `passing_net_passing_yards` | Float64 | Passing yards minus yards lost on sacks, giving a net aerial production figure. |
| `passing_net_passing_yards_per_game` | Float64 | Net passing yards (after sack yardage deduction) per game played. |
| `passing_net_total_yards` | Float64 | Combined net rushing and net passing yards accumulated by the player. |
| `passing_net_yards_per_game` | Float64 | Net total offensive yards (rushing plus net passing) per game. |
| `passing_passing_attempts` | Float64 | Total number of pass attempts thrown by the player. |
| `passing_passing_big_plays` | Float64 | Number of passing plays that gained 20 or more yards. |
| `passing_passing_first_downs` | Float64 | Number of pass completions that resulted in a first down. |
| `passing_passing_fumbles` | Float64 | Number of times the player fumbled while in the act of passing or being sacked. |
| `passing_passing_fumbles_lost` | Float64 | Number of passing-related fumbles that were recovered by the opposing team. |
| `passing_passing_touchdown_pct` | Float64 | Percentage of pass attempts that resulted in a touchdown (touchdowns divided by attempts). |
| `passing_passing_touchdowns` | Float64 | Total number of touchdown passes thrown by the player. |
| `passing_passing_yards` | Float64 | Total aerial yards gained on completions thrown by the player. |
| `passing_passing_yards_after_catch` | Float64 | Total yards gained by receivers after catching the ball on passes thrown by the player. |
| `passing_passing_yards_at_catch` | Float64 | Total yards gained through the air (prior to the catch) on completions thrown by the player. |
| `passing_passing_yards_per_game` | Float64 | Gross passing yards per game played by the quarterback. |
| `passing_qb_rating` | Float64 | Traditional NFL passer rating computed from completion percentage, yards per attempt, touchdown percentage, and interception percentage on a roughly 0–158.3 scale. |
| `passing_sacks` | Float64 | Total number of times the player was sacked behind the line of scrimmage while attempting to pass. |
| `passing_sack_yards_lost` | Float64 | Total yards lost by the player as a result of being sacked behind the line of scrimmage. |
| `passing_net_passing_attempts` | Float64 | Total pass attempts minus sacks taken, representing meaningful dropbacks. |
| `passing_team_games_played` | Float64 | Number of games played by the player's team during which the player accumulated passing statistics. |
| `passing_total_offensive_plays` | Float64 | Total number of offensive plays (pass attempts, rushes, and sacks) run with the player as the primary ball handler. |
| `passing_total_points_per_game` | Float64 | Average total points scored by the player's team per game. |
| `passing_total_touchdowns` | Float64 | Total touchdowns (passing, rushing, and receiving) scored by or credited to the player. |
| `passing_total_yards` | Float64 | Combined total of passing, rushing, and receiving yards accumulated by the player. |
| `passing_total_yards_from_scrimmage` | Float64 | Total yards from scrimmage (rushing plus receiving) credited to the player in addition to passing yards. |
| `passing_two_point_pass_convs` | Float64 | Number of successful two-point conversion attempts thrown by the player. |
| `passing_two_pt_pass` | Float64 | Number of two-point conversion passes the player successfully completed. |
| `passing_two_pt_pass_attempts` | Float64 | Number of two-point conversion pass attempts thrown by the player regardless of outcome. |
| `passing_yards_from_scrimmage_per_game` | Float64 | Yards from scrimmage (rushing plus receiving) per game for a player who also has passing statistics recorded. |
| `passing_yards_per_completion` | Float64 | Average yards gained per completed pass attempt. |
| `passing_yards_per_game` | Float64 | Gross passing yards per game (equivalent to passing_passing_yards_per_game; alternate label). |
| `passing_yards_per_pass_attempt` | Float64 | Gross passing yards divided by total pass attempts, not penalizing for sacks. |
| `passing_net_yards_per_pass_attempt` | Float64 | Net passing yards divided by total pass attempts including sacks, penalizing passers for yardage lost in the pocket. |
| `passing_qbr` | Float64 | Total QBR (ESPN 'passing' category): ESPN's rating of the quarterback on all play types, on a 0 to 100 scale. |
| `passing_adj_qbr` | Float64 | ESPN's Adjusted Total Quarterback Rating, which adjusts raw QBR for opponent strength and clutch situations on a 0–100 scale. |
| `passing_quarterback_rating` | Float64 | Alternate or supplemental quarterback rating value; may represent a different calculation context from passing_qb_rating (e.g., situational or opponent-adjusted). |
| `rushing_avg_gain` | Float64 | Average yards gained per rushing attempt by the player. |
| `rushing_espnrb_rating` | Float64 | ESPN's proprietary composite running back rating blending efficiency and usage metrics. |
| `rushing_long_rushing` | Float64 | Longest single rushing play in yards recorded by the player during the period. |
| `rushing_net_total_yards` | Float64 | Combined net rushing and receiving yards accumulated by the player. |
| `rushing_net_yards_per_game` | Float64 | Net total offensive yards per game for the player. |
| `rushing_rushing_attempts` | Float64 | Total number of rushing attempts carried by the player. |
| `rushing_rushing_big_plays` | Float64 | Number of rushing plays that gained 10 or more yards. |
| `rushing_rushing_first_downs` | Float64 | Number of rushing attempts that resulted in a first down. |
| `rushing_rushing_fumbles` | Float64 | Number of times the player fumbled while carrying the ball on a rushing play. |
| `rushing_rushing_fumbles_lost` | Float64 | Number of rushing fumbles by the player that were recovered by the opposing team. |
| `rushing_rushing_touchdowns` | Float64 | Total number of rushing touchdowns scored by the player. |
| `rushing_rushing_yards` | Float64 | Total yards gained by the player on all rushing attempts. |
| `rushing_rushing_yards_per_game` | Float64 | Rushing yards per game played by the player. |
| `rushing_stuffs` | Float64 | Number of rushing attempts where the player was tackled at or behind the line of scrimmage. |
| `rushing_stuff_yards_lost` | Float64 | Total yards lost on rushing plays where the player was tackled behind the line of scrimmage (stuffed). |
| `rushing_team_games_played` | Float64 | Number of games played by the player's team during which the player accumulated rushing statistics. |
| `rushing_total_offensive_plays` | Float64 | Total number of offensive plays run with the player active in a rushing role. |
| `rushing_total_points_per_game` | Float64 | Average total points scored by the player's team per game. |
| `rushing_total_touchdowns` | Float64 | Total touchdowns (rushing and receiving) scored by the player. |
| `rushing_total_yards` | Float64 | Combined total rushing and receiving yards accumulated by the player. |
| `rushing_total_yards_from_scrimmage` | Float64 | Total yards from scrimmage (rushing plus receiving) credited to the player. |
| `rushing_two_point_rush_convs` | Float64 | Number of successful two-point conversion rushes scored by the player. |
| `rushing_two_pt_rush` | Float64 | Number of two-point conversion rushes the player successfully converted. |
| `rushing_two_pt_rush_attempts` | Float64 | Number of two-point conversion rush attempts by the player regardless of outcome. |
| `rushing_yards_from_scrimmage_per_game` | Float64 | Total yards from scrimmage per game for the player. |
| `rushing_yards_per_game` | Float64 | Rushing yards per game (equivalent label to rushing_rushing_yards_per_game). |
| `rushing_yards_per_rush_attempt` | Float64 | Average yards gained per rushing attempt by the player. |
| `receiving_avg_gain` | Float64 | Average yards gained per reception by the player. |
| `receiving_espnwr_rating` | Float64 | ESPN's proprietary composite wide receiver / pass-catcher rating blending efficiency and usage metrics. |
| `receiving_long_reception` | Float64 | Longest single reception in yards recorded by the player during the period. |
| `receiving_net_total_yards` | Float64 | Combined net rushing and receiving yards accumulated by the player. |
| `receiving_net_yards_per_game` | Float64 | Net total offensive yards (rushing plus receiving) per game for the player. |
| `receiving_receiving_big_plays` | Float64 | Number of receptions that gained 20 or more yards. |
| `receiving_receiving_first_downs` | Float64 | Number of receptions that resulted in a first down. |
| `receiving_receiving_fumbles` | Float64 | Number of times the player fumbled after making a reception. |
| `receiving_receiving_fumbles_lost` | Float64 | Number of post-reception fumbles by the player that were recovered by the opposing team. |
| `receiving_receiving_targets` | Float64 | Total number of times the player was the intended target of a pass attempt. |
| `receiving_receiving_touchdowns` | Float64 | Total number of touchdown receptions credited to the player. |
| `receiving_receiving_yards` | Float64 | Total yards gained by the player on all receptions. |
| `receiving_receiving_yards_after_catch` | Float64 | Total yards gained by the player after making contact with the ball (yards after catch). |
| `receiving_receiving_yards_at_catch` | Float64 | Total air yards at the point of the catch (depth of target) on receptions by the player. |
| `receiving_receiving_yards_per_game` | Float64 | Receiving yards per game played by the player. |
| `receiving_receptions` | Float64 | Total number of passes successfully caught by the player. |
| `receiving_team_games_played` | Float64 | Number of games played by the player's team during which the player accumulated receiving statistics. |
| `receiving_total_offensive_plays` | Float64 | Total number of offensive plays run during which the player was active on the field. |
| `receiving_total_points_per_game` | Float64 | Average total points scored by the player's team per game (context for the receiver's role). |
| `receiving_total_touchdowns` | Float64 | Total touchdowns (rushing and receiving) scored by the player. |
| `receiving_total_yards` | Float64 | Combined total rushing and receiving yards accumulated by the player. |
| `receiving_total_yards_from_scrimmage` | Float64 | Total yards from scrimmage (rushing plus receiving) credited to the player. |
| `receiving_two_point_rec_convs` | Float64 | Number of successful two-point conversion receptions caught by the player. |
| `receiving_two_pt_reception` | Float64 | Number of two-point conversion passes the player successfully caught. |
| `receiving_two_pt_reception_attempts` | Float64 | Number of two-point conversion targets thrown to the player regardless of outcome. |
| `receiving_yards_from_scrimmage_per_game` | Float64 | Total yards from scrimmage per game for the player. |
| `receiving_yards_per_game` | Float64 | Receiving yards per game (equivalent label to receiving_receiving_yards_per_game). |
| `receiving_yards_per_reception` | Float64 | Average yards gained per reception, also known as yards per catch. |
| `defensive_assist_tackles` | Float64 | Number of assisted tackles credited to the player (helped bring down the ball carrier but was not the primary tackler). |
| `defensive_avg_interception_yards` | Float64 | Average yards gained per interception returned by the player. |
| `defensive_avg_sack_yards` | Float64 | Average yards lost per sack the player recorded against the opposing quarterback. |
| `defensive_avg_stuff_yards` | Float64 | Average yards lost per run stuff (tackle behind the line of scrimmage) recorded by the player. |
| `defensive_blocked_field_goal_touchdowns` | Float64 | Number of touchdowns scored by the player after blocking an opponent's field goal attempt and returning it. |
| `defensive_blocked_punt_touchdowns` | Float64 | Number of touchdowns scored by the player after blocking an opponent's punt and returning it. |
| `defensive_hurries` | Float64 | Number of times the player pressured the quarterback into an early or errant throw without recording a sack. |
| `defensive_kicks_blocked` | Float64 | Total number of kicks (field goals or extra points) the player blocked. |
| `defensive_long_interception` | Float64 | Longest single interception return in yards recorded by the player. |
| `defensive_misc_touchdowns` | Float64 | Number of defensive touchdowns scored via miscellaneous means not captured by other specific categories. |
| `defensive_passes_batted_down` | Float64 | Number of passes the player knocked down at the line of scrimmage without recording an interception. |
| `defensive_passes_defended` | Float64 | Total number of passes the player broke up or deflected, including both pass deflections and interceptions. |
| `defensive_qb_hits` | Float64 | Number of times the player legally hit the quarterback during or just after a pass attempt. |
| `defensive_two_pt_returns` | Float64 | Number of two-point conversion attempts the player's defense returned for a defensive conversion score. |
| `defensive_sacks` | Float64 | Sacks the player made (ESPN 'defensive' category). |
| `defensive_sack_yards` | Float64 | Total yards lost by the opposing offense as a result of the player's sacks. |
| `defensive_safeties` | Float64 | Number of safeties recorded by the player (tackling the ball carrier in their own end zone). |
| `defensive_solo_tackles` | Float64 | Number of unassisted tackles credited solely to the player. |
| `defensive_stuffs` | Float64 | Number of times the player tackled a ball carrier for a loss on a rushing play. |
| `defensive_stuff_yards` | Float64 | Total yards lost by the offense on run stuffs recorded by the player. |
| `defensive_tackles_for_loss` | Float64 | Total number of tackles resulting in a loss of yards for the opposing offense. |
| `defensive_tackles_yards_lost` | Float64 | Total yards lost by the opposing offense on the player's tackles for loss. |
| `defensive_team_games_played` | Float64 | Number of games played by the player's team in which the player appeared on the defensive side. |
| `defensive_total_tackles` | Float64 | Combined total of solo tackles and assisted tackles recorded by the player. |
| `defensive_yards_allowed` | Float64 | Total yards allowed by the player's defense during games the player appeared in. |
| `defensive_points_allowed` | Float64 | Total points allowed by the player's team during games the player appeared in. |
| `defensive_one_pt_safeties_made` | Float64 | Number of one-point safeties recorded by the player's defense (scored when the opposing team is downed in their own end zone during a try). |
| `defensive_missed_field_goal_return_td` | Float64 | Number of touchdowns scored by returning a missed field goal attempt. |
| `defensive_blocked_punt_ez_rec_td` | Float64 | Number of touchdowns scored by recovering a blocked punt in the end zone. |
| `defensive_interceptions_interceptions` | Float64 | Total number of passes intercepted by the player. |
| `defensive_interceptions_interception_touchdowns` | Float64 | Number of touchdowns scored by the player on interception returns. |
| `defensive_interceptions_interception_yards` | Float64 | Total yards gained by the player on interception returns. |
| `scoring_defensive_points` | Float64 | Total points scored by the player's defense via safeties, defensive touchdowns, and blocked kick returns. |
| `scoring_field_goals` | Float64 | Total number of field goals successfully made by the player during the period. |
| `scoring_kick_extra_points` | Float64 | Total number of extra point attempts (PAT kicks) by the player. |
| `scoring_kick_extra_points_made` | Float64 | Total number of extra points successfully kicked through the uprights by the player. |
| `scoring_misc_points` | Float64 | Points scored via miscellaneous methods not captured by other scoring categories. |
| `scoring_passing_touchdowns` | Float64 | Total passing touchdowns thrown by the player, contributing to their total scoring line. |
| `scoring_receiving_touchdowns` | Float64 | Total receiving touchdowns scored by the player. |
| `scoring_return_touchdowns` | Float64 | Total touchdowns scored by the player on kick or punt returns. |
| `scoring_rushing_touchdowns` | Float64 | Total rushing touchdowns scored by the player. |
| `scoring_total_points` | Float64 | Total points contributed by the player across all scoring methods (touchdowns, PATs, field goals, etc.). |
| `scoring_total_points_per_game` | Float64 | Average total points contributed by the player per game. |
| `scoring_total_touchdowns` | Float64 | Total touchdowns scored or thrown by the player across all methods. |
| `scoring_total_two_point_convs` | Float64 | Total number of successful two-point conversions scored or thrown by the player. |
| `scoring_two_point_pass_convs` | Float64 | Number of successful two-point conversion passes thrown by the player. |
| `scoring_two_point_rec_convs` | Float64 | Number of successful two-point conversion receptions caught by the player. |
| `scoring_two_point_rush_convs` | Float64 | Number of successful two-point conversion rushes scored by the player. |
| `scoring_one_pt_safeties_made` | Float64 | Number of one-point safeties recorded, scored when the defense stops an offense that is attempting a two-point conversion in their own end zone. |
| `team_id` | Int64 | ESPN identifier of the athlete's team, taken from the team node linked on the athlete record. |
| `team_uid` | String | ESPN universal identifier string for the athlete's team, a composite of sport, league and team ids. |
| `team_guid` | String | ESPN globally unique identifier (GUID) string for the athlete's team. |
| `team_slug` | String | URL-friendly slug for the athlete's team used in ESPN web paths. |
| `team_location` | String | Location (city or region) part of the team's name (e.g., "Kansas City"). |
| `team_name` | String | Nickname part of the team's name, without the location (e.g., "Chiefs"). |
| `team_abbreviation` | String | Short abbreviation of the athlete's team (e.g., "KC"). |
| `team_display_name` | String | Full display name of the athlete's team, location plus nickname (e.g., "Kansas City Chiefs"). |
| `team_short_display_name` | String | Shortened display name of the athlete's team, usually the nickname (e.g., "Chiefs"). |
| `team_color` | String | Primary brand color of the athlete's team, as a hex RGB string without the leading hash. |
| `team_alternate_color` | String | Alternate brand color of the athlete's team, as a hex RGB string without the leading hash. |
| `team_is_active` | Boolean | Whether ESPN marks the athlete's team as active. |
| `team_logo_href` | String | URL of the first logo image listed on the team node. |
| `general_defensive_fumbles_forced` | Float64 | Fumbles the player forced on defense, excluding miscellaneous and special-teams plays (ESPN defensiveFumblesForced, as a float); 0.0 in the single sampled row. |
| `general_misc_fumbles_forced` | Float64 | Fumbles the player forced when not on defense or special teams (ESPN miscFumblesForced, as a float); 0.0 in the single sampled row. |
| `general_special_teams_fumbles_forced` | Float64 | Fumbles the player forced on special-teams plays (ESPN specialTeamsFumblesForced, as a float); 0.0 in the single sampled row. |
| `passing_offensive_snap_pct` | Float64 | ESPN's offensiveSnapPct stat (described upstream as '% of plays the player was on the field'); 0.0 for every athlete checked, including a 175-target receiver (Ja'Marr Chase, 2024), so ESPN does not appear to populate it. |
| `passing_target_share_pct` | Float64 | ESPN's targetSharePct stat (described upstream as '% of total team targets'); 0.0 for every athlete checked, including a 175-target receiver (Ja'Marr Chase, 2024), so ESPN does not appear to populate it. |
| `passing_yards_per_route_run` | Float64 | ESPN's yardsPerRouteRun stat (yards per route run, YPRR) under the passing category; 0.0 for every athlete checked, including a 175-target receiver (Ja'Marr Chase, 2024), so ESPN does not appear to populate it. |
| `passing_avg_depth_of_target` | Float64 | ESPN's avgDepthOfTarget stat (average depth of target, aDOT) under the passing category; 0.0 for every athlete checked, including a 175-target receiver (Ja'Marr Chase, 2024), so ESPN does not appear to populate it. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `season_type` is not `"regular"`/`"postseason"`. |
| `sportsdataverse.errors.NoDataError` | ESPN returned 404. |
| `sportsdataverse.errors.AssetFetchError` | The statistics, athlete or team fetch failed (403, 429, 5xx, a dead connection); only a 404 on the athlete or team node leaves those columns null. |

**Example**

```python
from sportsdataverse.nfl import espn_nfl_player_stats
df = espn_nfl_player_stats(athlete_id=3139477, season=2023)
df.select(["full_name", "team_display_name", "passing_passing_yards"])
```

### espn_nfl_schedule {#espn_nfl_schedule}

`espn_nfl_schedule(dates: 'str | int | None' = None, week: 'int | None' = None, season_type: 'int | None' = None, groups: 'str | int | None' = None, limit: 'int' = 500, return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

espn_nfl_schedule - look up the NFL schedule for a given season

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `dates` | `int` | `None` | Used to define different seasons. 2002 is the earliest available season. |
| `week` | `int` | `None` | Week of the schedule. |
| `season_type` | `int` | `None` | 2 for regular season, 3 for post-season, 4 for off-season. |
| `groups` | `str \| int \| None` | `None` |  |
| `limit` | `int` | `500` | number of records to return, default: 500. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

Polars dataframe containing schedule dates for the requested season. A day with no games returns a zero-row frame carrying the documented columns.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ID of the player in the 'name' column. |
| `uid` | String | ESPN composite uid string for the game, built from sport, league and event segments joined by '~'. |
| `date` | String | Scheduled start of the game as an ISO 8601 UTC timestamp at minute precision (e.g., "2025-01-16T00:00Z"). |
| `attendance` | Int64 | Reported number of spectators at the game. |
| `time_valid` | Boolean | True when the kickoff time is set; false while it is still to be announced. |
| `neutral_site` | Boolean | True when the game is played at a neutral venue rather than the home team's stadium. |
| `conference_competition` | Boolean | True when ESPN flags the game as a conference matchup. |
| `play_by_play_available` | Boolean | True when ESPN has play-by-play data for the game. |
| `recent` | Boolean | ESPN's flag for whether the game is a recent one. |
| `start_date` | String | Competition start time as an ISO 8601 UTC timestamp, normally the same as date. |
| `broadcast` | String | Broadcast label string ESPN attaches to the competition; empty when none is listed. |
| `highlights` | List | List of ESPN highlight entries attached to the game, each with fields such as `id` and `source`; an empty list when there are none. |
| `notes_type` | String | Type label ESPN gives the note attached to the game, such as event. |
| `notes_headline` | String | Headline text of the note ESPN attaches to the game, naming the event or round it belongs to. |
| `broadcast_market` | String | Market the listed broadcast serves, such as national or home. |
| `broadcast_name` | String | Network or service name of the listed broadcast (e.g., "ESPN"). |
| `type_id` | Int64 | ESPN competition-type id for the game (e.g., 1 for a standard game). |
| `type_abbreviation` | String | Abbreviation of the competition type (e.g., "STD" for a standard game). |
| `venue_id` | Int64 | ESPN id of the venue hosting the game. |
| `venue_full_name` | String | Full name of the venue hosting the game. |
| `venue_address_city` | String | City where the venue is located. |
| `venue_address_state` | String | State where the venue is located, as a two-letter abbreviation. |
| `venue_address_country` | String | Two-letter ISO country code or country name for the country where the venue is located. |
| `venue_indoor` | Boolean | True when the venue is indoor or domed. |
| `status_clock` | Float64 | Game clock in seconds remaining in the current period; 0 once a period or the game ends. |
| `status_display_clock` | String | Game clock formatted for display, as text. |
| `status_period` | Int64 | Current or final period number; values above the regulation count indicate overtime. |
| `status_type_id` | Int64 | ESPN status-type id for the game state (e.g., 3 for final). |
| `status_type_name` | String | ESPN status constant for the game state (e.g., "STATUS_FINAL"). |
| `status_type_state` | String | Coarse game state: "pre", "in" or "post". |
| `status_type_completed` | Boolean | True when the game has finished. |
| `status_type_description` | String | Short human-readable game status (e.g., "Final"). |
| `status_type_detail` | String | Detailed status text, such as a final marker or the current clock and period (e.g., "Final/OT"). |
| `status_type_short_detail` | String | Abbreviated status text for compact displays (e.g., "Final/OT"). |
| `status_is_tbd_flex` | Boolean | Boolean flag indicating whether the game's broadcast slot is designated as a flex/TBD window. |
| `format_regulation_periods` | Int64 | Number of regulation periods in the game format (4 quarters). |
| `home_id` | Int64 | ESPN team id of the home team. |
| `home_uid` | String | ESPN composite uid string of the home team, built from sport, league and team segments joined by '~'. |
| `home_location` | String | Location part of the home team's name, usually the city or region. |
| `home_name` | String | Nickname of the home team without the location. |
| `home_abbreviation` | String | Short abbreviation of the home team. |
| `home_display_name` | String | Full display name of the home team, location plus nickname. |
| `home_short_display_name` | String | Short display name of the home team, usually the nickname. |
| `home_color` | String | Primary color of the home team as a six-digit hex code without the leading #. |
| `home_alternate_color` | String | Alternate color of the home team as a six-digit hex code without the leading #. |
| `home_is_active` | Boolean | Whether ESPN marks the home team as active. |
| `home_venue_id` | Int64 | ESPN venue id of the home team's own home stadium, which can differ from venue_id for neutral-site games. |
| `home_logo` | String | URL of the home team's logo image on ESPN's content server. |
| `home_score` | String | The number of points the home team scored. Is NA for games which haven't yet been played. |
| `home_current_rank` | Int64 | Always null. The NFL has no poll, so ESPN ships no curatedRank; kept so the column set matches the college schedules. |
| `home_linescores` | List | Comma-separated or serialized quarter-by-quarter score totals for the home team. |
| `home_records` | List | Serialized win-loss-tie record(s) for the home team (e.g., overall, home, away, conference). |
| `away_id` | Int64 | ESPN team id of the away team. |
| `away_uid` | String | ESPN composite uid string of the away team, built from sport, league and team segments joined by '~'. |
| `away_location` | String | Location part of the away team's name, usually the city or region. |
| `away_name` | String | Nickname of the away team without the location. |
| `away_abbreviation` | String | Short abbreviation of the away team. |
| `away_display_name` | String | Full display name of the away team, location plus nickname. |
| `away_short_display_name` | String | Short display name of the away team, usually the nickname. |
| `away_color` | String | Primary color of the away team as a six-digit hex code without the leading #. |
| `away_alternate_color` | String | Alternate color of the away team as a six-digit hex code without the leading #. |
| `away_is_active` | Boolean | Whether ESPN marks the away team as active. |
| `away_venue_id` | Int64 | ESPN venue id of the away team's own home stadium. |
| `away_logo` | String | URL of the away team's logo image on ESPN's content server. |
| `away_score` | String | The number of points the away team scored. Is NA for games which haven't yet been played. |
| `away_current_rank` | Int64 | Always null. The NFL has no poll, so ESPN ships no curatedRank; kept so the column set matches the college schedules. |
| `away_linescores` | List | Comma-separated or serialized quarter-by-quarter score totals for the away team. |
| `away_records` | List | Serialized win-loss-tie record(s) for the away team (e.g., overall, home, away, conference). |
| `game_id` | Int64 | Ten digit identifier for NFL game. |
| `season` | Int64 | 4 digit number indicating to which season(s) the specified timeframe belongs to. |
| `season_type` | Int64 | REG or POST indicating if the timeframe belongs to regular or post season. |
| `week` | Int64 | Season week. |
| `format_overtime_periods` | Int64 | Number of overtime periods in the game's format; null where ESPN does not send it. |
| `home_logo_dark` | String | URL of the home team's logo variant for dark backgrounds. |
| `away_logo_dark` | String | URL of the away team's logo variant for dark backgrounds. |
| `home_winner` | Boolean | True when the home team won, from ESPN's winner flag; null before the game ends. |
| `away_winner` | Boolean | True when the away team won, from ESPN's winner flag; null before the game ends. |

**Example**

```python
from sportsdataverse.nfl import espn_nfl_schedule
sched = espn_nfl_schedule(dates=20240908)

# Specific week of regular season (``season_type=2``)

wk1 = espn_nfl_schedule(dates=2024, week=1, season_type=2)

# Pandas round-trip

sched_pd = espn_nfl_schedule(dates=20240908, return_as_pandas=True)
```

### espn_nfl_teams {#espn_nfl_teams}

`espn_nfl_teams(return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

espn_nfl_teams - look up NFL teams

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

pl.DataFrame | pd.DataFrame: One row per team for the NFL teams, with the columns in the returns table. A payload without teams returns a zero-row frame with those columns. The result is not cached: every call fetches (through the package's opt-in TTL response cache, `sportsdataverse.cache`, when it is on).

| col_name | type | description |
|---|---|---|
| `team_abbreviation` | String | Short uppercase team abbreviation used by ESPN (e.g., "ARI"). |
| `team_alternate_color` | String | Secondary brand color of the team, as a hex RGB string without the leading hash (e.g., "ffffff"). |
| `team_color` | String | Primary brand color of the team, as a hex RGB string without the leading hash (e.g., "a40227"). |
| `team_display_name` | String | Full team name combining location and nickname (e.g., "Arizona Cardinals"). |
| `team_id` | Int64 | ESPN numeric team identifier (e.g., 22), the key used to join to other ESPN team and game tables. |
| `team_is_active` | Boolean | Whether ESPN flags the team as currently active. |
| `team_is_all_star` | Boolean | Whether the entry is an all-star (e.g., Pro Bowl) squad rather than a regular franchise. |
| `team_location` | String | Geographic part of the team name, usually a city or state (e.g., "Arizona"). |
| `team_logos` | List | List of the team's logo image nodes, each with an image URL (href), pixel width and height, alt text, and rel tags (e.g., "full"). |
| `team_name` | String | Team nickname without the location, as ESPN's name field gives it (e.g., "Cardinals"). |
| `team_nickname` | String | Nickname label ESPN carries for the team (e.g., "Cardinals"). |
| `team_short_display_name` | String | Shortened display name of the team for compact layouts (e.g., "Cardinals"). |
| `team_slug` | String | Lowercase hyphenated URL slug for the team (e.g., "arizona-cardinals"). |
| `team_uid` | String | ESPN composite unique identifier chaining sport, league and team ids (e.g., "s:20~l:28~t:22"). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | ESPN rejected the request with HTTP 400 or 422. |
| `NoDataError` | ESPN answered 404 for the teams resource. |
| `AssetFetchError` | The fetch failed (403, 429, 5xx, a dropped connection); never returned as an empty frame. |

**Example**

```python
from sportsdataverse.nfl import espn_nfl_teams
teams = espn_nfl_teams()
teams.shape

# Pandas round-trip

teams_pd = espn_nfl_teams(return_as_pandas=True)
teams_pd[["team_abbreviation", "team_display_name"]].head()

# Pipeline next step (build a team_id to abbreviation map)

abbr_map = dict(zip(teams["team_id"], teams["team_abbreviation"]))
```

### scoreboard_event_parsing {#scoreboard_event_parsing}

`scoreboard_event_parsing(event: 'dict') -> 'dict'`

Normalize one ESPN scoreboard `event` into a flatter shape.

Splits the competitors list into `home` / `away` siblings, hoists
notes / broadcast metadata onto the competition root, and drops the
fields the schedule helper does not need (`odds`, `leaders`,
`geoBroadcasts`, etc.). Used internally by
`espn_nfl_schedule`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event` | `Dict` |  | A single `events[i]` dict from the ESPN scoreboard endpoint. |

**Returns**

The mutated event dict with normalized `home` / `away` / broadcast keys.

**Example**

```python
from sportsdataverse.nfl import espn_nfl_scoreboard
from sportsdataverse.nfl.nfl_schedule import scoreboard_event_parsing
payload = espn_nfl_scoreboard(dates=20240115, return_parsed=False)
for ev in payload.get("events", []):
    scoreboard_event_parsing(ev)
    ev["competitions"][0]["home"]["abbreviation"]
```
