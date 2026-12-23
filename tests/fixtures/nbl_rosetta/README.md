# NBL Australia fixtures (Rosetta API)

The files in this directory are named after their route: `<route>--<league>_<season>.json`.

## Live parser captures (2026-12-23)

One real response per endpoint, saved on 2026-12-23 (UTC) from the call in the table with `return_parsed=False`.
Arrays are cut to their first entries; every value kept is as the call returned it.
Each parses to the same columns and types as the full response. Do not hand-edit.

| File | Call |
|---|---|
| `live/team_players.json` | `nbl_rosetta_team_players(org='nbl', season=2026, team_id='befee10a-410c-11f0-b3f4-1b3c55488bbb')` |
