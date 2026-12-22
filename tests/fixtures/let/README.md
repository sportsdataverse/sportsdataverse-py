# Ladies European Tour fixtures

Captured 2026-12-22 from `https://api.euro.ocs-software.com/let/cache/let`: the data files behind ladieseuropeantour.com.
Each file is the answer one `let_*` wrapper gets for the arguments below, with the request stamped under `_request`.
Long lists are cut to a few members and each member to the fields the parser reads; no value is changed. The runtime
has already dropped contacts and site keys.

| File | Route | Arguments |
|---|---|---|
| `schedule.json` | `/{season}/tmticx` | `season=2026` |
| `players.json` | `/{season}/tmticx` | `season=2026` |
| `tables.json` | `/{season}/tmticx` | `season=2026` |
| `standings.json` | `/{season}/{season}-ooms-oom-{table_id}.json` | `season=2026` |
| `statistics.json` | `/{season}/{season}-stats-stats-{statistic_id}.json` | `season=2026` |
| `prize_money.json` | `/{season}/{season}-{event_id}-tmticx.json` | `season=2026, event_id="1918"` |
| `results.json` | `/{season}/{season}-{event_id}-result-result-PF.json` | `season=2026, event_id="2016"` |
| `leaderboard.json` | `/{season}/{season}-{event_id}-scores-latest.json` | `season=2026, event_id="2016"` |
| `hole_scores.json` | `/{season}/{season}-{event_id}-scores-latest.json` | `season=2026, event_id="2016"` |
| `tee_times.json` | `/{season}/{season}-{event_id}-draw-R{round}-draw.json` | `season=2026, event_id="1918"` |
| `player_events.json` | `/{season}/{season}-players-{player_id}` | `season=2026, player_id=912606` |
| `player_standings.json` | `/{season}/{season}-players-{player_id}` | `season=2026, player_id=912606` |
| `player_statistics.json` | `/{season}/{season}-players-{player_id}` | `season=2026, player_id=912606` |
