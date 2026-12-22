# ESPN Racing Fixtures

Captured 2026-12-22 for the offline `parse_racing_*` tests, one subdirectory per ESPN league slug (`f1`, `irl`,
`nascar-premier`, `nascar-secondary`), stored as compact JSON without links, logos, headshots, calendars, broadcasts
and notes. `{s}` below is the slug. Core v2 paths start with
`https://sports.core.api.espn.com/v2/sports/racing/leagues/{s}`, Site v2 paths with
`https://site.api.espn.com/apis/site/v2/sports/racing/{s}` (standings: `/apis/v2/sports/racing/{s}/standings`).

The bodies are the last 2026 race of each series: F1 Abu Dhabi, IndyCar Monterey (202609061784), NASCAR Cup Miami
(202611080042) and the O'Reilly Series race at Miami (202611070335).

| File | Path | Trimmed |
|---|---|---|
| `site-v2/scoreboard.json` | `/scoreboard?dates={race day}` | top 3 drivers per session |
| `f1/site-v2/scoreboard_canceled.json` | `/scoreboard?dates=2026&limit=500` | the Bahrain Grand Prix (600057430), all five sessions |
| `nascar-premier/site-v2/scoreboard_no_winner.json` | `/scoreboard?dates=2026&limit=500` | Pocono (202606140011), top 3 |
| `site-v2/standings.json` | `/standings` | top 5 per table |
| `core-v2/event.json` | `/events/{event}` | the last 2 sessions, top 3 |
| `core-v2/event_competitions.json` | `/events/{event}/competitions` | every session, top 3 |
| `core-v2/event_competitors.json` | `/events/{event}/competitions/{session}/competitors` | 3 drivers; O'Reilly: the winner and one without a place |
| `f1/core-v2/event_competition.json`, `event_competitor` | `/events/{event}/competitions/{session}[/competitors/{driver}]` | top 3 |
| `core-v2/season_type_standing.json` | `/seasons/2026/types/2/standings/0` | top 5 |

Things the captures pin down:

- A Formula 1 weekend is one event with one competition per session; the other series have one competition per race,
  with the event's id and no session label.
- A canceled Formula 1 weekend keeps its sessions, without drivers.
- ESPN can finish a race without flagging a winner (Pocono): read `position`.
- `position` is null for an entered driver without a place.
- Formula 1 standings carry one points cell per race weekend, sprint included. A driver's cells add up to the total;
  some constructors' fall short of it.
- Only NASCAR's Site v2 standings carry wins, poles and top fives; the Core v2 table has them for every series.
