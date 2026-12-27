# Athletes Unlimited Softball League fixtures

Captured 2026-12-27 from the tables of the league's own site, `https://theausl.com`.
No key is involved. The terms bar robots, so these are small samples and nothing is refreshed on a schedule.

Each file is the answer one `ausl_*` function gets for the arguments below, with the request stamped under `_request`. Long
lists are cut to their first members, and keys no parser reads (pictures, links, texts) are left out.

| File | Route | Arguments |
|---|---|---|
| `schedule.json` | `/{season}/schedule` | `season=2026` |
| `standings.json` | `/{season}/standings` | `season=2026` |
| `player_batting.json` | `/{season}/stats` | `season=2026` |
| `player_pitching.json` | `/{season}/stats/pitching` | `season=2026` |
| `player_fielding.json` | `/{season}/stats/fielding` | `season=2026` |
| `team_batting.json` | `/{season}/stats/team/batting` | `season=2026` |
| `team_pitching.json` | `/{season}/stats/team/pitching` | `season=2026` |
| `team_fielding.json` | `/{season}/stats/team/fielding` | `season=2026` |
