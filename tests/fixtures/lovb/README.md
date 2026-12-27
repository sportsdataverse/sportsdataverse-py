# League One Volleyball fixtures

Captured 2026-12-27 from the pages of the league's own site, `https://www.lovb.com`.
No key is involved. The terms bar robots, so these are small samples and nothing is refreshed on a schedule.

Each file is the answer one `lovb_*` function gets for the arguments below, with the request stamped under `_request`. Long
lists are cut to their first members, and keys no parser reads (pictures, links, texts) are left out.

| File | Route | Arguments |
|---|---|---|
| `schedule.json` | `/{season}/schedule` | `season=2027` |
| `standings.json` | `/{season}/standings` | `season=2027` |
| `team_stats.json` | `/{season}/league-statistics` | `season=2027` |
| `player_stats.json` | `/{season}/league-statistics` | `season=2027` |
| `player_totals.json` | `/{season}/league-statistics` | `season=2027` |
| `player_match_stats.json` | `/{season}/schedule/{match}` | `season=2027, match=261216-neb-atx` |
| `team_match_stats.json` | `/{season}/schedule/{match}` | `season=2027, match=261216-neb-atx` |
| `roster.json` | `/teams/{team}/roster` | `team=lovb-austin-volleyball` |
