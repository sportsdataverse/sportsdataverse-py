---
title: Soccer (all) — FotMob data API (fotmob.com, unofficial)
sidebar_label: FotMob data API (fotmob.com, unofficial)
description: "Soccer (all) — FotMob data API (fotmob.com, unofficial) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 11
toc_max_heading_level: 2
---
# Soccer (all) — FotMob data API (fotmob.com, unofficial)

`sportsdataverse.soccer` — 14 endpoints.

> **Note:** FotMob may refuse the call. The routes answered without a key on 2026-10-05, but on 2026-12-23 `matchDetails` answered HTTP 403 to its first request; the other routes were not tried again. A 403 is not retried. sdv-py has no way around it: use `espn_soccer_*` for matches, events and box scores.

**See also** (this API family):

- [FotMob](https://www.fotmob.com/) — the site these routes render; unofficial JSON
- [iamglitch404/fotmob](https://github.com/iamglitch404/fotmob) — community route catalog the capture set was seeded from

## fotmob_all_leagues

Every league FotMob covers, grouped as popular / international / by country.

**Endpoint URL:** `GET https://www.fotmob.com/api/data/allLeagues`

**Valid URL:** [https://www.fotmob.com/api/data/allLeagues](https://www.fotmob.com/api/data/allLeagues)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#fotmob_all_leagues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `popular` | String | JSON text listing the leagues FotMob groups as popular, each with fields such as its FotMob league `id`, `name` and `localizedName`. |
| `international` | String | JSON text holding FotMob's international group, with its `ccode`, `name` and a nested `leagues` list of competitions. |
| `countries` | String | JSON text listing countries, each with its three-letter `ccode`, `name` and a nested `leagues` list of the leagues FotMob covers there. |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_all_leagues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_all_leagues-example}

```python
fotmob_all_leagues()
```

## fotmob_audio_matches

Matches with audio commentary available, with their languages.

**Endpoint URL:** `GET https://www.fotmob.com/api/data/audio-matches`

**Valid URL:** [https://www.fotmob.com/api/data/audio-matches](https://www.fotmob.com/api/data/audio-matches)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#fotmob_audio_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `langs` | String | JSON-encoded list of language codes in which audio commentary is available for the match (e.g., "ENG"). |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_audio_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_audio_matches-example}

```python
fotmob_audio_matches()
```

## fotmob_leagues

League page: details, tabs, current table, fixtures, stats, transfers (one wide row).

**Endpoint URL:** `GET https://www.fotmob.com/api/data/leagues`

**Valid URL:** [https://www.fotmob.com/api/data/leagues?id=47&tab=overview&type=league&timeZone=UTC](https://www.fotmob.com/api/data/leagues?id=47&tab=overview&type=league&timeZone=UTC)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  |  | `Y` | Required. League, team or player id (numeric string). |
| `tab` | `tab` |  |  | `Y` | Page tab, e.g. overview, table, fixtures, stats. |
| `type` | `type` |  |  | `Y` | league or team. |
| `timeZone` | `time_zone` |  |  | `Y` | IANA zone for kickoff times. |

### Returns {#fotmob_leagues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tabs` | String | JSON-encoded list of page tabs available for the league (e.g., "overview"). |
| `all_available_seasons` | String | JSON-encoded list of season labels the source offers for the league (e.g., "2026/2027"). |
| `seostr` | String | URL slug for the league page (e.g., "premier-league"). |
| `qa_data` | String |  |
| `table` | String | JSON-encoded list holding the league's current table, with league details such as country code, league id and page URL. |
| `playoff` | String | Whether the league entry is a playoff competition; null when Fotmob ships no flag. |
| `seasons` | String | Nested list (stringified) of the seasons the source publishes for the league. |
| `details_id` | String | Source league identifier (e.g., 47). |
| `details_type` | String | Kind of competition entry (e.g., "league"). |
| `details_name` | String | Full display name of the league (e.g., "Premier League"). |
| `details_selected_season` | String | Season label the returned page data is for (e.g., "2026/2027"). |
| `details_latest_season` | String | Most recent season label the source has for the league (e.g., "2026/2027"). |
| `details_short_name` | String | Short display name of the league. |
| `details_country` | String | Country code of the league (e.g., "ENG"). |
| `details_gender` | String | Gender category of the competition (e.g., "male"). |
| `details_national_team_id` | String | Source team id of the national team linked to the league's country. |
| `details_faq_jsonld` | String | JSON-encoded schema.org FAQ structured data for the league page; null when the source provides none. |
| `details_breadcrumb_jsonld` | String | JSON-encoded schema.org BreadcrumbList structured data for the league page's navigation trail. |
| `details_can_sync_calendar` | Boolean | Whether the league's fixtures can be synced to a calendar. |
| `details_has_fixture_difficulty` | Boolean | Whether the source provides fixture-difficulty ratings for the league. |
| `details_league_color` | String | Brand color of the league as a hex RGB string with leading hash (e.g., "#3F1152"). |
| `details_data_provider` | String | Upstream data vendor behind the league's data (e.g., "enet"). |
| `details_seopath` | String | URL slug of the league page (e.g., "premier-league"). |
| `transfers_type` | String | Entity type the transfers block refers to, here `league`. |
| `transfers_data` | String | JSON-encoded list of player transfers for the league, with fields such as player name, Fotmob player id and position. |
| `overview_season` | String | Season label for the league page's overview tab, such as 2026/2027. |
| `overview_selected_season` | String | Season label selected for the league page's overview tab, such as 2026/2027. |
| `overview_table` | String | JSON-encoded list holding the league table shown on the overview tab, with league details such as country code, league id and page URL. |
| `overview_top_players` | String | JSON-encoded object of the league's top players for the overview tab, grouped by measure, including a list by rating. |
| `overview_has_totw` | Boolean | True when the league has a team of the week available. |
| `overview_league_overview_matches` | String | JSON-encoded list of league matches for the overview tab, with fields such as Fotmob match id and match page URL. |
| `overview_has_ongoing_match` | Boolean | True when the overview tab's data flags a league match as currently in progress. |
| `overview_shot_map` | String |  |
| `overview_matches` | String | JSON-encoded object of match data for the overview tab, including the index and Fotmob id of the first unplayed match. |
| `stats_players` | String | JSON-encoded list of player stat categories for the league, each with a header such as Top scorer and a featured player. |
| `stats_teams` | String | JSON-encoded list of team stat categories for the league, each with a header such as FotMob rating and a featured team. |
| `stats_season_stat_links` | String | JSON-encoded list of links to the league's season stats, with the season label, country code and relative path of each. |
| `stats_seasons_with_links` | String | JSON-encoded list of season labels for which the source provides league stats links. |
| `fixtures_first_unplayed_match` | String | JSON-encoded object giving the index and Fotmob match id of the first unplayed match among the league's fixtures. |
| `fixtures_all_matches` | String | JSON-encoded list of all the league's matches on the fixtures tab, with fields such as round and match page URL. |
| `fixtures_has_ongoing_match` | Boolean | True when the fixtures tab's data flags a league match as currently in progress. |
| `fixtures_fixture_info` | String | JSON-encoded object of round information for the league's fixtures, including the active round and a list of rounds. |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_leagues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_leagues-example}

```python
fotmob_leagues(id='47', tab='overview', time_zone='UTC', type='league')
```

## fotmob_match_details

Match page: general info, header, lineups, events, stats (one wide row).

**Endpoint URL:** `GET https://www.fotmob.com/api/data/matchDetails`

**Valid URL:** [https://www.fotmob.com/api/data/matchDetails?matchId=4813647](https://www.fotmob.com/api/data/matchDetails?matchId=4813647)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `matchId` | `match_id` |  |  | `Y` | Required. Match id (from /matches). |

### Returns {#fotmob_match_details-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `nav` | String | JSON-encoded list of the section keys on the FotMob match page, such as `matchfacts`, `liveticker` and `lineup`. |
| `ongoing` | Boolean | Whether the match was in progress when the payload was fetched. |
| `has_pending_var` | Boolean | True when a VAR (video assistant referee) decision was pending in the match when the payload was fetched. |
| `general_match_id` | String | FotMob match identifier, stored as a string (e.g., "4813647"). |
| `general_match_name` | String | FotMob match name joining the home and away team names with "-vs-" and appending the kickoff time, e.g. "Brighton & Hove Albion-vs-Nottingham Forest_Sun, Mar 1, 2026, 14:00 UTC". |
| `general_match_round` | String | Round or matchweek of the competition the match belongs to, as a string (e.g., "28"). |
| `general_team_colors` | String | JSON-encoded team color node giving home and away colors for dark and light modes as hex strings, plus font colors for each mode as rgba strings. |
| `general_league_id` | String | FotMob identifier of the league or competition the match is played in (e.g., "47"). |
| `general_league_name` | String | Name of the league or competition the match is played in (e.g., "Premier League"). |
| `general_league_round_name` | String | Display label of the competition round for the match (e.g., "28"). |
| `general_parent_league_id` | String | FotMob identifier of the parent league of the match's competition. It can equal general_league_id when the competition has no separate parent. |
| `general_country_code` | String | Country code of the competition's nation (e.g., "ENG"). |
| `general_home_team` | String | JSON-encoded home-team node holding the team's name and FotMob team id. |
| `general_away_team` | String | JSON-encoded away-team node holding the team's name and FotMob team id. |
| `general_coverage_level` | String | FotMob data coverage tier for the match (e.g., "xG"). |
| `general_match_time_utc` | String | Human-readable kickoff time in UTC (e.g., "Sun, Mar 1, 2026, 14:00 UTC"). |
| `general_match_time_utc_date` | String | Kickoff time as an ISO 8601 UTC timestamp string (e.g., "2026-03-01T14:00:00.000Z"). |
| `general_started` | Boolean | Whether the match had kicked off when the payload was fetched. |
| `general_finished` | Boolean | Whether the match had finished when the payload was fetched. |
| `general_gender` | String | Gender category of the competition (e.g., "male"). |
| `header_teams` | String | JSON-encoded list of the two team header nodes. Each node carries the team name, FotMob id, score, logo image URL and team page path. |
| `header_status` | String | JSON-encoded match status node from the page header, including the UTC kickoff time and red card counts for the home and away teams. |
| `header_events` | String | JSON-encoded match events node from the page header, including home-team goals keyed by player name. |
| `content_match_facts` | String | JSON-encoded match facts node, including the FotMob match id and a highlights entry with an image link. |
| `content_liveticker` | String | JSON-encoded live ticker node, including a comma-separated string of language codes and a list of the teams. |
| `content_superlive` | String | JSON-encoded node holding the FotMob `superLiveUrl` link for the match. |
| `content_buzz` | String |  |
| `content_stats` | String | JSON-encoded match statistics grouped by period, with an `All` period and titled stat groups such as `Top stats`. |
| `content_player_stats` | String | JSON-encoded player statistics for the match keyed by FotMob player id, with each player's name, Opta id and team id. |
| `content_shotmap` | String | JSON-encoded shot map node with a list of shots, each carrying a shot id, an event type such as `AttemptSaved` and a FotMob team id. |
| `content_weather` | String | JSON-encoded weather node for the match, including temperature, wind speed, cardinal wind direction and an icon code. |
| `content_lineup` | String | JSON-encoded lineup node for the match, including the FotMob match id, lineup type and lineup data source. |
| `content_has_playoff` | Boolean |  |
| `content_table` | String | JSON-encoded league table node, including the FotMob league id and the URL of the table data file. |
| `content_h2h` | String | JSON-encoded head-to-head node for the two teams, with a three-number summary and a list of matches between them. |
| `content_momentum` | String | JSON-encoded match momentum node with a series of minute and value pairs, where values can be negative. |
| `content_highlight_stories` | String | JSON-encoded highlight stories node with a list of stories, each carrying its provider and content items. |
| `content_heatmap_url` | String | Relative FotMob API path for the match's heatmaps, containing the match id and an encoded `heatmapUrl` parameter. |
| `seo_path` | String | URL slug for the match built from the two team names, such as `brighton-hove-albion-vs-nottingham-forest`. |
| `seo_event_jsonld` | String | JSON-LD structured data describing the match as a schema.org `SportsEvent`. |
| `seo_breadcrumb_jsonld` | String | JSON-encoded list holding the schema.org `BreadcrumbList` structured data for the FotMob match page. |
| `seo_faq_jsonld` | String | JSON-encoded schema.org `FAQPage` structured data for the FotMob match page, with its entries under `mainEntity`. |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_match_details-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_match_details-example}

```python
fotmob_match_details(match_id='4813647')
```

## fotmob_matches

All matches on a date, one row per league with that league's matches nested.

**Endpoint URL:** `GET https://www.fotmob.com/api/data/matches`

**Valid URL:** [https://www.fotmob.com/api/data/matches?date=20260301&timezone=UTC](https://www.fotmob.com/api/data/matches?date=20260301&timezone=UTC)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `date` | `date` |  |  | `Y` | YYYYMMDD. |
| `timezone` | `timezone` |  |  | `Y` | IANA zone. |

### Returns {#fotmob_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `ccode` | String | Three-letter country code of the league, such as `ENG`. |
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `primary_id` | String | Id of the main league the entry belongs to; the same as the league id on every captured row (e.g., "47"). |
| `name` | String | Display name. |
| `matches` | String | JSON array of the league's matches on the requested date, with fields such as match id, `leagueId`, `time` and `home` team. |
| `internal_rank` | Int64 |  |
| `simple_league` | Boolean |  |
| `local_rank` | Int64 |  |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_matches-example}

```python
fotmob_matches(date='20260301', timezone='UTC')
```

## fotmob_player_data

Player page: bio, primary team, career history, recent matches, stats (one wide row).

**Endpoint URL:** `GET https://www.fotmob.com/api/data/playerData`

**Valid URL:** [https://www.fotmob.com/api/data/playerData?id=1077894](https://www.fotmob.com/api/data/playerData?id=1077894)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  |  | `Y` | Required. League, team or player id (numeric string). |

### Returns {#fotmob_player_data-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `name` | String | Display name. |
| `is_coach` | Boolean | Whether the profile belongs to a coach rather than a player; false for players. |
| `is_captain` | Boolean | Whether the player is flagged as a team captain. |
| `gender` | String | Player's gender as Fotmob ships it (e.g. 'male'). |
| `injury_information` | String | JSON-encoded injury details for the player; null when no injury is reported. |
| `international_duty` | String | JSON-encoded international-duty notice for the player; null when none is reported. |
| `player_information` | String | JSON-encoded list of player bio facts, each with a title and a value holding a number and display text, such as height in centimeters. |
| `recent_matches` | String | JSON-encoded list of the player's recent matches, each entry naming the player's team and the opponent. |
| `matches_url` | String | API URL template for paging the player's match list, with placeholders such as {leagueId}. |
| `coach_stats` | String | JSON-encoded coaching statistics block for coach profiles; null for players. |
| `stat_seasons` | String | JSON-encoded list of seasons for the player's stats, each with a season name and its tournaments. |
| `status` | String | Player's status as Fotmob ships it (e.g. 'active'). |
| `data_provider` | String | Code of the data provider for the player's record (e.g., "enet"). |
| `birth_date_utc_time` | String | Player's date of birth as an ISO-8601 UTC timestamp (e.g., "2003-06-29T00:00:00.000Z"). |
| `birth_date_timezone` | String | Time zone label attached to the birth date (e.g., "UTC"). |
| `contract_end_utc_time` | String | Date the player's current contract expires, as an ISO-8601 UTC timestamp (e.g., "2029-06-30T00:00:00.000Z"). |
| `contract_end_timezone` | String | Time zone label attached to the contract end date (e.g., "UTC"). |
| `primary_team_team_id` | String | Provider identifier of the player's primary club (e.g., "8633"). |
| `primary_team_team_name` | String | Name of the player's primary club (e.g., "Real Madrid"). |
| `primary_team_on_loan` | Boolean | Whether the player is at the primary team on loan. |
| `primary_team_team_colors` | String | JSON-encoded primary-team color set with home, alternate, away and away-alternate hex colors (e.g., "#085098"). |
| `position_description_positions` | String | JSON-encoded list of positions the player has played. Each entry gives long and short labels (e.g., "DM"), a position code, occurrence count, main-position flag and pitch coordinates. |
| `position_description_primary_position` | String | JSON-encoded label/key node for the player's primary position (e.g., "Attacking Midfielder"). |
| `position_description_non_primary_positions` | String | JSON-encoded list of label/key nodes for the player's secondary positions (e.g., "Central Midfielder"). |
| `main_league_league_id` | String | Provider identifier of the player's main league (e.g., "87"). |
| `main_league_league_name` | String | Name of the player's main league (e.g., "LaLiga"). |
| `main_league_season` | String | Season label for the main-league stats (e.g., "2026/2027"). |
| `main_league_stats` | String | JSON-encoded list of the player's stats in the main league for `main_league_season`, each with a title and value, such as goals and assists. |
| `trophies_player_trophies` | String | JSON-encoded list of trophies from the person's playing career, grouped by team with country code, team name and tournaments. |
| `trophies_coach_trophies` | String | JSON-encoded list of trophies the person has won as a coach. |
| `match_filters_teams` | String | JSON-encoded list of teams for filtering the player's matches, each with a team id, name and the ids of its associated leagues. |
| `match_filters_leagues` | String | JSON-encoded list of leagues for filtering the player's matches, each with a league id, name and the ids of its associated teams. |
| `career_history_show_footnote` | Boolean | Whether the career-history section shows its footnote. |
| `career_history_career_items` | String | JSON-encoded career history keyed by career stage, such as senior, with entries for the teams the player has belonged to. |
| `career_history_full_career` | Boolean | Whether the career history covers the player's full career. |
| `traits_key` | String | Key of the comparison group used for the player's trait stats (e.g., "stats_comparison_att_mid_wingers"). |
| `traits_title` | String | Display title of the trait comparison (e.g., "Stats compared to other attacking midfielders/wingers"). |
| `traits_items` | String | JSON-encoded list of the player's trait stats versus the comparison group in `traits_key`, each with a key, title and numeric value. |
| `meta_seopath` | String | URL slug for the player page (e.g., "jude-bellingham"). |
| `meta_pageurl` | String | Relative URL path of the player's page (e.g., "/players/1077894/jude-bellingham"). |
| `meta_faq_jsonld` | String | JSON-LD structured data (schema.org FAQPage) holding the frequently asked questions for the player's page. |
| `meta_person_jsonld` | String | JSON-LD structured data (schema.org Person) describing the player, including name. |
| `meta_breadcrumb_jsonld` | String | JSON-LD structured data (schema.org BreadcrumbList) giving the breadcrumb navigation trail for the player's page. |
| `first_season_stats_section_order` | String | JSON-encoded list giving the display order of the first season's stat sections (e.g., "top-stat-card"). |
| `first_season_stats_shotmap` | String | JSON-encoded list of the player's shots in the first season's stats, each with an id, player name and event type such as Goal. |
| `first_season_stats_stats_section` | String | JSON-encoded section of the first season's stats, with the player's stats arranged in groups of items. |
| `first_season_stats_top_stat_card` | String | JSON-encoded top stat card for the first season's stats, holding a group of the player's stat items. |
| `first_season_stats_heatmap` | String | JSON-encoded heatmap for the first season's stats, with a list of x and y coordinates for the player. |
| `first_season_stats_keeper_shotmap` | String |  |
| `first_season_stats_shotmap_team_colors` | String | JSON-encoded team color set for the first season's shot map, with hex colors for home, alternate and away. |
| `market_values_values` | String | JSON-encoded history of the player's market value, each entry with a date, value and currency such as EUR. |
| `related_links_data_teammates` | String | JSON-encoded list of the player's teammates, each with a Fotmob player `id` and `name`. |
| `related_links_data_mens_national_team` | String | JSON-encoded list of men's national team players linked from the player's page, each with a Fotmob player `id` and `name`. |
| `related_links_data_womens_national_team` | String | JSON-encoded list of women's national team players linked from the player's page; an empty list when there are none. |
| `next_match_match_id` | String | Fotmob identifier of the next match for the player's team. |
| `next_match_home_id` | String | Fotmob team identifier of the home team in the next match. |
| `next_match_away_id` | String | Fotmob team identifier of the away team in the next match. |
| `next_match_home_name` | String | Name of the home team in the next match, such as Real Madrid. |
| `next_match_away_name` | String | Name of the away team in the next match, such as Villarreal. |
| `next_match_match_date` | String | Scheduled kickoff date and time of the next match, as an ISO-8601 UTC timestamp such as 2026-10-10T19:00:00Z. |
| `next_match_status_id` | String |  |
| `next_match_league_id` | String | Fotmob identifier of the league or competition the next match belongs to. |
| `next_match_parent_league_id` | String |  |
| `next_match_league_name` | String | Name of the league or competition the next match belongs to, such as LaLiga. |
| `next_match_status` | String | JSON-encoded status of the next match, including its UTC kickoff time and flags for whether it has started or been canceled. |
| `next_match_stadium` | String | JSON-encoded details of the next match's stadium, including venue name, city and latitude and longitude coordinates. |
| `next_match_match_url` | String | Relative URL path of the next match's Fotmob page, ending in the match identifier after a # sign. |
| `initial_matches_page_matches` | String | JSON-encoded list of matches on the first page of the player's match list, each with team and opponent details. |
| `initial_matches_page_previous` | String | API URL for fetching the page of the player's matches that precedes the initial page, using a `before` cursor. |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_player_data-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_player_data-example}

```python
fotmob_player_data(id='1077894')
```

## fotmob_search_suggest

Search suggestions for a term, one row per result group (players, teams, leagues).

**Endpoint URL:** `GET https://www.fotmob.com/api/data/search/suggest`

**Valid URL:** [https://www.fotmob.com/api/data/search/suggest?term=haaland&lang=en](https://www.fotmob.com/api/data/search/suggest?term=haaland&lang=en)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `term` | `term` |  |  | `Y` | Required. Search text. |
| `lang` | `lang` |  |  | `Y` | Language code. |

### Returns {#fotmob_search_suggest-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `suggestions` | String | JSON-encoded list of suggestion entries in this result group, each carrying a type (e.g., "player"), id, relevance score, name, coach flag, and team id and name. |
| `title_key` | String | Machine key of the suggestion group's heading (e.g., "all"). |
| `title_value` | String | Display label of the suggestion group's heading (e.g., "All"). |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_search_suggest-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_search_suggest-example}

```python
fotmob_search_suggest(lang='en', term='haaland')
```

## fotmob_table

A data.fotmob.com league table file: legend, filters and the all/home/away/xg tables.

**Endpoint URL:** `GET https://www.fotmob.com/api/data/table`

**Valid URL:** [https://www.fotmob.com/api/data/table?url=http%3A%2F%2Fdata.fotmob.com%2Ftables.ext.47.fot.gz](https://www.fotmob.com/api/data/table?url=http%3A%2F%2Fdata.fotmob.com%2Ftables.ext.47.fot.gz)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `url` | `url` |  |  | `Y` | Required. The data.fotmob.com table file to return, e.g. http://data.fotmob.com/tables.ext.47.fot.gz. |

### Returns {#fotmob_table-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `ccode` | String | Three-letter country code of the league, such as `ENG`. |
| `league_id` | String | Fotmob league id of the table, as a string. |
| `page_url` | String | Relative URL path of the league's overview page on the Fotmob website. |
| `league_name` | String | Fotmob league name of the table (e.g. 'Premier League'). |
| `legend` | String | Stringified list of the table's legend entries, each with a title, translation key and color, such as the entry for Champions League places. |
| `ongoing` | String | Stringified list of the team's ongoing matches at capture; empty when none. |
| `table_filter_types` | String | Stringified list of the filter views offered for the table, such as `all`, `home` and `away`. |
| `composite` | Boolean |  |
| `table_all` | String | Stringified list of team rows for the overall league table, covering home and away matches, with each team's name, short name and Fotmob id. |
| `table_home` | String | Stringified list of team rows for the league table based on home matches only, with each team's name, short name and Fotmob id. |
| `table_away` | String | Stringified list of team rows for the league table based on away matches only, with each team's name, short name and Fotmob id. |
| `table_xg` | String | Stringified list of team rows for the expected goals (xG) version of the league table, with each team's name, short name and Fotmob id. |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_table-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_table-example}

```python
fotmob_table(url='http://data.fotmob.com/tables.ext.47.fot.gz')
```

## fotmob_teams

Team page: details, squad, table, fixtures, stats, transfers, history (one wide row).

**Endpoint URL:** `GET https://www.fotmob.com/api/data/teams`

**Valid URL:** [https://www.fotmob.com/api/data/teams?id=8650&tab=overview&type=team&timeZone=UTC](https://www.fotmob.com/api/data/teams?id=8650&tab=overview&type=team&timeZone=UTC)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  |  | `Y` | Required. League, team or player id (numeric string). |
| `tab` | `tab` |  |  | `Y` | Page tab, e.g. overview, table, fixtures, stats. |
| `type` | `type` |  |  | `Y` | league or team. |
| `timeZone` | `time_zone` |  |  | `Y` | IANA zone for kickoff times. |

### Returns {#fotmob_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tabs` | String | JSON-encoded list of the page tabs available for the team (e.g., "overview"). |
| `all_available_seasons` | String |  |
| `seostr` | String | URL-friendly slug for the team used in page links (e.g., "liverpool"). |
| `qa_data` | String | JSON-encoded list of question and answer pairs about the team, such as when its next match is. |
| `table` | String | JSON-encoded league-table block for the team's competition. It holds the all, home, away, form and expected-goals standings views, the qualification legend and each team's recent form. |
| `details_id` | String | Provider team identifier (e.g., "8650"). |
| `details_type` | String | Entity type of the page subject (e.g., "team"). |
| `details_name` | String | Display name of the team (e.g., "Liverpool"). |
| `details_latest_season` | String | Label of the most recent season on record for the team (e.g., "2026/2027"). |
| `details_short_name` | String | Shortened display name of the team. |
| `details_country` | String | Country code of the team as given by the provider (e.g., "ENG"). |
| `details_gender` | String | Gender category of the team (e.g., "male"). |
| `details_national_team_id` | String | Source team id of the national team of the club's country. |
| `details_faq_jsonld` | String | JSON-encoded schema.org FAQPage object with frequently asked questions and answers about the team. |
| `details_sports_team_jsonld` | String | JSON-encoded schema.org SportsTeam object with the team's name, logo, page URL, venue location and league membership. |
| `details_breadcrumb_jsonld` | String | JSON-encoded schema.org BreadcrumbList object with the breadcrumb navigation trail for the team page. |
| `details_can_sync_calendar` | Boolean | Whether the team's fixtures can be synced to a calendar. |
| `details_has_fixture_difficulty` | Boolean | Whether fixture-difficulty ratings are available for the team. |
| `details_primary_league_id` | String | Provider identifier of the team's primary league (e.g., "47"). |
| `details_primary_league_name` | String | Name of the team's primary league (e.g., "Premier League"). |
| `details_team_color` | String | Team's brand color as a hex RGB string with the leading hash (e.g., "#911712"). |
| `details_seopath` | String | URL slug used in the team's page path (e.g., "liverpool"). |
| `transfers_type` | String | Entity type the transfers block refers to, such as `team`. |
| `transfers_data` | String | JSON-encoded object of the team's transfers grouped by category, such as `Players in`, with player names, FotMob player ids and positions. |
| `transfers_all_transfers` | String | JSON-encoded list of the team's player transfers, with each player's name, FotMob player id and position. |
| `transfers_all_rumours` | String | JSON-encoded list of transfer rumors involving the team, with each player's name, FotMob player id and position. |
| `transfers_max_fee` | Int64 | Largest fee among the team's listed transfers (e.g., 125000000). |
| `transfers_our_team_id` | String | FotMob team id of the team whose transfers are listed. |
| `overview_season` | String | Label of the season the team overview covers, such as `2026/2027`. |
| `overview_selected_season` | String |  |
| `overview_table` | String | JSON-encoded league-table block for the team's competition, as shown in the team overview. |
| `overview_top_players` | String | JSON-encoded object of the team's top players grouped by measure, such as `byRating`, with each player's FotMob id, name and rank. |
| `overview_venue` | String | JSON-encoded object describing the team's home venue, including its name and latitude and longitude coordinates. |
| `overview_coach_history` | String | JSON-encoded list of the team's coaches by season, with each coach's FotMob id and name, the season and the league id. |
| `overview_overview_fixtures` | String | JSON-encoded list of the team's fixtures shown in the overview, with each match's FotMob id and page URL. |
| `overview_next_match` | String | JSON-encoded object for the team's next match, including its FotMob match id and page URL. |
| `overview_last_match` | String | JSON-encoded object for the team's most recent match, including its FotMob match id and page URL. |
| `overview_team_form` | String | JSON-encoded list of the team's recent match results, with a numeric result code and a letter such as `W` for a win. |
| `overview_has_ongoing_match` | Boolean | True when the team has a match in progress. |
| `overview_previous_fixtures_url` | String | FotMob URL that returns the team's fixtures before a given timestamp, from the overview section of the team page. |
| `overview_team_colors` | String | JSON-encoded object of the team's colors for dark and light display modes, including font colors. |
| `overview_last_lineup_stats` | String | JSON-encoded object describing the team's last lineup, including the team id, name, rating and formation. |
| `overview_news_summary` | String | JSON-encoded object holding a list of short news summary items about the team. |
| `overview_featured_article` | String |  |
| `overview_fixture_difficulty` | String | JSON-encoded fixture-difficulty block for the team's upcoming matches, with the league id and name and display subheaders. |
| `overview_squad` | String | JSON-encoded list of squad groups from the overview section, each with a title such as coach and its members' details, including height and age. |
| `overview_transfers` | String | JSON-encoded transfers block from the overview section, with the team's transfers grouped under headings such as Players in. |
| `stats_team_id` | String | FotMob identifier of the team in the stats section, such as 8650. |
| `stats_primary_league_id` | String | FotMob identifier of the team's primary league in the stats section, such as 47. |
| `stats_primary_season_id` | String | FotMob identifier of the primary league season used in the stats section, such as 36781. |
| `stats_players` | String | JSON-encoded list of player statistic categories for the team, each with a header such as Top scorer and a featured player. |
| `stats_teams` | String | JSON-encoded list of team statistic categories, each with a header such as FotMob rating and a participant entry. |
| `stats_tournament_id` | String | FotMob identifier of the tournament season the stats section covers, such as 36781. |
| `stats_tournament_seasons` | String | JSON-encoded list of tournament seasons in the stats section, each with its name, season label and league name. |
| `fixtures_all_fixtures` | String | JSON-encoded object holding the team's fixtures list, with a match id and match page URL for each fixture. |
| `fixtures_primary_tournament_id` | String | FotMob identifier of the team's primary tournament in the fixtures section, such as 47. |
| `fixtures_previous_fixtures_url` | String | FotMob URL that returns the team's fixtures before a given timestamp, from the fixtures section of the team page. |
| `fixtures_has_ongoing_match` | Boolean | True when the team has a match in progress. |
| `squad_squad` | String | JSON-encoded list of squad groups from the squad section, each with a title such as coach and its members' details, including height and age. |
| `squad_is_national_team` | Boolean | True when the team is a national team rather than a club. |
| `history_trophy_list` | String | JSON-encoded list of competitions in the team's honors record, each with the competition name, league id and counts of titles won and runner-up finishes. |
| `history_historical_table_data` | String | JSON-encoded object of the team's historical league-table data, including a `divisions` list with each division's name, rank and template id. |
| `history_team_color_map` | String | JSON-encoded map of the team's hex colors, including primary, alternate and away colors. |
| `history_tables` | String | JSON-encoded object of league-table references for the team, with a `current` list giving table file links and competition names. |
| `history_coach_history` | String | JSON-encoded list of the team's coaches by season, each entry with the coach's id and name, the season and the league id. |
| `history_team_colors` | String | JSON-encoded object of the team's display colors for dark and light modes, including font colors. |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_teams-example}

```python
fotmob_teams(id='8650', tab='overview', time_zone='UTC', type='team')
```

## fotmob_tlnews

News timeline for a league or team, one row per story.

**Endpoint URL:** `GET https://www.fotmob.com/api/data/tlnews`

**Valid URL:** [https://www.fotmob.com/api/data/tlnews?id=47&type=league&startIndex=0](https://www.fotmob.com/api/data/tlnews?id=47&type=league&startIndex=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  |  | `Y` | Required. League, team or player id (numeric string). |
| `type` | `type` |  |  | `Y` | Required. league or team. |
| `startIndex` | `start_index` |  |  | `Y` | Required. Paging offset for the news timeline. |

### Returns {#fotmob_tlnews-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `image_url` | String | URL of the article's lead image. |
| `title` | String | Display title. |
| `gmt_time` | String | Publication timestamp of the article in UTC, as an ISO 8601 string (e.g., "2026-10-05T23:05:00.000Z"). |
| `source_str` | String | Display name of the outlet that published the article (e.g., "SI"). |
| `source_icon_url` | String | URL of the publishing outlet's icon image. |
| `language` | String | Language code of the article (e.g. 'en'). |
| `page_url` | String | Site-relative path of the provider's embedded news page for the article (e.g., "/embed/news/01m464nkk8qz/..."). |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_tlnews-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_tlnews-example}

```python
fotmob_tlnews(id='47', start_index='0', type='league')
```

## fotmob_top_transfers

Top transfers across FotMob, one row per transfer.

**Endpoint URL:** `GET https://www.fotmob.com/api/data/top-transfers`

**Valid URL:** [https://www.fotmob.com/api/data/top-transfers](https://www.fotmob.com/api/data/top-transfers)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#fotmob_top_transfers-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `name` | String | Display name. |
| `player_id` | String | Fotmob player id of the transferred player, as a string. |
| `transfer_date` | String | Timestamp the transfer was recorded (ISO-8601 UTC). |
| `transfer_text` | String |  |
| `from_club` | String | Short display name of the club the player left (e.g., "Leicester"). |
| `from_club_full_name` | String | Full name of the club the player left (e.g., "Leicester City"). |
| `from_club_id` | String | Fotmob team id of the club the player left, as a string. |
| `to_club` | String | Short display name of the club the player joined. |
| `to_club_full_name` | String | Full name of the club the player joined. |
| `to_club_id` | String | Fotmob team id of the club the player joined, as a string. |
| `amount_euro_estimated` | Int64 | Estimated transfer amount in euros, as a whole number (e.g., 13000000). |
| `contract_extension` | Boolean | True when the entry is a contract extension with the same club rather than a move. |
| `on_loan` | Boolean | True when the transfer is a loan rather than a permanent move. |
| `from_date` | String | Start date of the player's contract or loan with the club joined, as an ISO-8601 UTC timestamp. |
| `to_date` | String | End date of the player's contract or loan with the club joined, as an ISO-8601 UTC timestamp. |
| `market_value` | Int64 | Market value of the transferred player, as a whole number of currency units and separate from the transfer fee. |
| `position_label` | String | Short position abbreviation of the player (e.g., "CB"). |
| `position_key` | String | Localization key for the player's position label (e.g., "centerback_short"). |
| `from_club_colors_light_mode` | String | Brand color of the departing club for light-mode display, as a hex RGB string with leading hash (e.g., "#0d47a1"). |
| `from_club_colors_dark_mode` | String | Brand color of the departing club for dark-mode display, as a hex RGB string with leading hash. |
| `to_club_colors_light_mode` | String | Brand color of the destination club for light-mode display, as a hex RGB string with leading hash. |
| `to_club_colors_dark_mode` | String | Brand color of the destination club for dark-mode display, as a hex RGB string with leading hash. |
| `fee_fee_text` | String | Text label for the transfer fee as shown by the provider (e.g., "undisclosed"). |
| `fee_localized_fee_text` | String | Localized display text for the transfer fee (e.g., "undisclosed"). |
| `transfer_type_text` | String | Type of transfer as display text (e.g., "contract"). |
| `transfer_type_localization_key` | String | Localization key for the transfer type (e.g., "contract"). |
| `fee_value` | Int64 | Transfer fee paid for the player, as a whole number of currency units. |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_top_transfers-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_top_transfers-example}

```python
fotmob_top_transfers()
```

## fotmob_totw_rounds

Team-of-the-week rounds for a league season, one row per round.

**Endpoint URL:** `GET https://www.fotmob.com/api/data/team-of-the-week/rounds`

**Valid URL:** [https://www.fotmob.com/api/data/team-of-the-week/rounds?leagueId=47&season=2025%2F2026](https://www.fotmob.com/api/data/team-of-the-week/rounds?leagueId=47&season=2025%2F2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `leagueId` | `league_id` |  |  | `Y` | Required. League id. |
| `season` | `season` |  |  | `Y` | e.g. 2025/2026. |

### Returns {#fotmob_totw_rounds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `localized_key` | String | Fotmob text key for the round's label, such as `round_fmt` for a numbered round or `tots` for the team of the season. |
| `round_id` | String | Composite id of the round. |
| `link` | String | Fotmob API URL of the round's team-of-the-week payload. |
| `is_completed` | Boolean | Whether the round is marked as completed by the provider. |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_totw_rounds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_totw_rounds-example}

```python
fotmob_totw_rounds(league_id='47', season='2025/2026')
```

## fotmob_trending_news

Trending news stories (host-root route), one row per story.

**Endpoint URL:** `GET https://www.fotmob.com/api/trendingnews`

**Valid URL:** [https://www.fotmob.com/api/trendingnews?lang=en](https://www.fotmob.com/api/trendingnews?lang=en)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `lang` | `lang` |  |  | `Y` | Language code. |

### Returns {#fotmob_trending_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `image_url` | String | URL of the article's lead image. |
| `title` | String | Display title. |
| `gmt_time` | String | Publication timestamp of the article in UTC, as an ISO 8601 string (e.g., "2026-10-05T23:05:00.000Z"). |
| `source_str` | String | Short display name of the outlet that published the article (e.g., "SI"). |
| `source_icon_url` | String | URL of the publishing outlet's icon image as hosted by the provider. |
| `page_url` | String | Site-relative path to the provider's embedded article page (e.g., "/embed/news/01m464nkk8qz/..."). |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_trending_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_trending_news-example}

```python
fotmob_trending_news(lang='en')
```

## fotmob_tvlistings

TV listings for a country, one row per broadcast with the match id in `id`.

**Endpoint URL:** `GET https://www.fotmob.com/api/data/tvlistings`

**Valid URL:** [https://www.fotmob.com/api/data/tvlistings?countryCode=GB](https://www.fotmob.com/api/data/tvlistings?countryCode=GB)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `countryCode` | `country_code` |  |  | `Y` | Required. ISO country for TV listings. |

### Returns {#fotmob_tvlistings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `start_time` | String | Broadcast start as an ASP.NET-style '/Date(<ms>)/' string (milliseconds since the Unix epoch). |
| `end_time` | String | Broadcast end as an ASP.NET-style '/Date(<ms>)/' string; a large negative value is Fotmob's 'unset' sentinel. |
| `qualifiers` | String | Stringified list of listing qualifiers (e.g. ['Live']). |
| `station_id` | String | Fotmob identifier of the broadcasting station or stream (e.g., "rn_1728"); the same value as station_station_id. |
| `match_id` | String | Fotmob match id the TV listing belongs to, as a string. |
| `league_id` | String | Fotmob league id of the listing's competition, as a string. |
| `parent_league_id` | String | Fotmob id of the parent league of the listing's competition, as a string; -1 appears when no parent league is given. |
| `bet365_match_id` | String | Bet365 match identifier linked to the listing, as a string; 0 when no bet365 match is linked. |
| `external_id` | String | Provider-side identifier for the media item, matching the play id it accompanies. |
| `affiliates` | String |  |
| `tags` | String | Content tags, JSON-encoded. |
| `station_call_sign` | String | Call sign or short label of the broadcasting station (e.g., "BBC iPlayer"). |
| `station_station_id` | String | Station identifier carried on the nested station node (e.g., "rn_1728" or "fotmob_englandapp"). |
| `station_affiliate_id` | String |  |
| `station_affiliate_call_sign` | String |  |
| `station_name` | String | Display name of the broadcasting station or streaming service (e.g., "Youtube UK"). |
| `station_type` | String | Kind of broadcast outlet (e.g., "Stream"); may be an empty string when the provider leaves it unset. |
| `station_blocked_country_codes` | String |  |
| `program_root_id` | String | Root identifier of the broadcast program, which carries the Fotmob match id as a string. |
| `program_teams` | String | JSON-encoded list of the teams in the broadcast match, each with its `name`, an `isHome` flag that is true for the home team, and a `teamBrandId`. |

**`return_parsed=False`** — the decoded JSON body (a page object, a one-list envelope, an id-keyed map or a list; `{}` or `null` for an unknown id).

### Raises {#fotmob_tvlistings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. FotMob answered HTTP 404 (route withdrawn). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fotmob_tvlistings-example}

```python
fotmob_tvlistings(country_code='GB')
```
