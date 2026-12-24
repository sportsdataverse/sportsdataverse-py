# NBL Australia fixtures (Rosetta API)

The files in this directory are named after their route: `<route>--<league>_<season>.json`.

## Live parser captures (2026-12-23)

One real response per endpoint, saved on 2026-12-23 (UTC) from the call in the table with `return_parsed=False`.
Arrays are cut to their first entries; every value kept is as the call returned it.
Each parses to the same columns and types as the full response. Do not hand-edit.

| File | Call |
|---|---|
| `live/player_game_log.json` | `nbl_rosetta_player_game_log(org='nbl', participated=1, player_id='7619d3ea-410d-11f0-9235-2902fc2f936f', season=2026)` |
| `live/team_players.json` | `nbl_rosetta_team_players(org='nbl', season=2026, team_id='befee10a-410c-11f0-b3f4-1b3c55488bbb')` |
| `full/match__pbp_repeated--nbl_2016.json` | `nbl_rosetta_match_pbp` of an NBL 2016-17 game that lists plays twice; seven of its plays, four with both copies (saved 2026-12-23) |
| `full/match__pbp_bare_player--nbl1_2021.json` | the same call for an NBL1 game whose `player` is Rosetta's own id string; plays cut |
| `full/match__pbp_placeholder_player--nbl_2019.json` | the same call for an NBL 2019-20 game: four plays of a real player sent as a bare id, three with the placeholder id no player owns, two ordinary ones |
| `full/match__pbp_repeated--wnbl_2016.json` | the same call for a WNBL 2016-17 game: three plays listed twice, one copy with the placeholder id and one with null |
| `full/match__pbp_period_order--nbl_2011.json` | the same call for an NBL 2011-12 game: the first and last two plays sent of each quarter, whose `action_id` does not follow the quarters |
| `full/match__box_bare_team--wnbl_2026.json` | the same call for a WNBL 2026-27 game whose `team_match_statistics` rows name the team as a bare id string; other lists cut |
