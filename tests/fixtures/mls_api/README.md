<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [MLS web API fixtures](#mls-web-api-fixtures)
  - [Live parser captures (2026-12-23)](#live-parser-captures-2026-12-23)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# MLS web API fixtures

Real, trimmed responses from the three auth-free mlssoccer.com hosts, captured
2026-07-18 and copied byte-for-byte from the maintainers' captures.

| File | Host | Route |
|---|---|---|
| `statsapi_competitions.json` | stats-api | `/competitions` |
| `statsapi_competitions_seasons.json` | stats-api | `/competitions/{id}/seasons` |
| `statsapi_matches_by_season.json` | stats-api | `/matches/seasons/{seasonId}` |
| `statsapi_standings_conference.json` | stats-api | `/competitions/{id}/seasons/{seasonId}/standings?category=conference` |
| `statsapi_match_single.json` | stats-api | `/matches/{matchId}` |
| `statsapi_club_single.json` | stats-api | `/clubs/{clubId}` |
| `sportapi_match_single.json` | sportapi | `/api/matches/{matchId}` |
| `sportapi_players_byclub.json` | sportapi | `/api/players/byClub/{clubId}` |
| `dapi_seasons_query.json` | dapi | `/v2/content/en-us/seasons` |

Row arrays are trimmed to three entries. Note these captures are the ground
truth where the OpenAPI spec disagrees: `/competitions`, the seasons list, the
season match list and the standings route all answer with an **envelope**, not
the bare array the spec declares. Do not hand-edit.

## Live parser captures (2026-12-23)

One real response per endpoint, saved on 2026-12-23 (UTC) from the call in the table with `return_parsed=False`.
Arrays are cut to their first entries; every value kept is as the call returned it.
Each parses to the same columns and types as the full response. Do not hand-edit.

| File | Call |
|---|---|
| `content_season.json` | `mls_content_season(slug='mls-regular-season-2026')` |
| `match_commentary.json` | `mls_match_commentary(match_id='MLS-MAT-0009HM')`, saved 2026-12-26 and kept whole (87 items) |
| `match_report_match.json` | `mls_match(match_id='MLS-MAT-0009HM')`, saved 2026-12-26 and kept whole: the match of `match_events.json` |
| `match_report_shootout_events.json` | `mls_match_events(match_id='MLS-MAT-0009Z0')`, saved 2026-12-26 and kept whole: an MLS NEXT Pro match with a penalty shootout and no xG |
| `match_report_shootout_match.json` | `mls_match(match_id='MLS-MAT-0009Z0')`, saved 2026-12-26 and kept whole |
| `match_events.json` | `mls_match_events(match_id='MLS-MAT-0009HM')`, saved 2026-12-25 and kept whole (84 events) |
| `sportapi_clubs_by_sportec_ids.json` | `mls_sportapi_clubs_by_sportec_ids(ids='MLS-CLU-000001')` |
| `sportapi_matches_by_sportec_ids.json` | `mls_sportapi_matches_by_sportec_ids(ids='MLS-MAT-0009H8')` |
