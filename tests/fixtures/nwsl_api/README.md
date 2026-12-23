<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NWSL (StatsPerform SDP) fixtures](#nwsl-statsperform-sdp-fixtures)
  - [Live parser captures (2026-12-23)](#live-parser-captures-2026-12-23)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NWSL (StatsPerform SDP) fixtures

Real, trimmed responses from `https://api-sdp.nwslsoccer.com/v1/nwsl/football/...`,
captured 2026-07-18 and copied byte-for-byte from the maintainers' captures.

| File | Route |
|---|---|
| `sdp_competitions.json` | `/competitions` |
| `sdp_teams.json` | `/seasons/{seasonId}/teams` |
| `sdp_stages.json` | `/seasons/{seasonId}/stages` |
| `sdp_standings_overall.json` | `/seasons/{seasonId}/standings/overall` |
| `sdp_stats_players.json` | `/seasons/{seasonId}/stats/players` |
| `sdp_stats_teams.json` | `/seasons/{seasonId}/stats/teams` |
| `sdp_match_lineups.json` | `/seasons/{seasonId}/matches/{matchId}/lineups` |
| `sdp_multipleSeasonMatches.json` | `/seasons/multipleSeasonMatches` |

Row arrays are trimmed to three entries. `sdp_stages.json` is a real
`{"stages": null}` body -- a pure-league season has no stages -- and is kept
precisely because it is the empty-payload case the parser must survive. Do not
hand-edit.

## Live parser captures (2026-12-23)

One real response per endpoint, saved on 2026-12-23 (UTC) from the call in the table with `return_parsed=False`.
Arrays are cut to their first entries; every value kept is as the call returned it.
Each parses to the same columns and types as the full response. Do not hand-edit.

| File | Call |
|---|---|
| `matchdays.json` | `nwsl_matchdays(season_id='nwsl::Football_Season::0b6761e4701749f593690c0f338da74c')` |
