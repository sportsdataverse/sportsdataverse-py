# ESPN MMA Fixtures

Captured 2026-12-22 for the offline `parse_mma_*` tests, one subdirectory per ESPN league slug (`ufc`, `pfl`), stored
as compact JSON without links, logos, headshots, calendars, broadcasts and notes. `{p}` below is the slug. Core v2
paths start with `https://sports.core.api.espn.com/v2/sports/mma/leagues/{p}`, Site v2 paths with
`https://site.api.espn.com/apis/site/v2/sports/mma/{p}`, Web v3 paths with
`https://site.web.api.espn.com/apis/common/v3/sports/mma/{p}`.

The UFC bodies are UFC 334 (600061400, 2026-11-14), the PFL bodies PFL Lyon (600061422).

| File | Path | Trimmed |
|---|---|---|
| `site-v2/scoreboard.json` | `/scoreboard` (ufc: `?dates=20261114`) | ufc: 5 of 13 bouts, two decisions, a submission, a knockout and a draw. pfl: 3 bouts |
| `core-v2/event.json`, `event_competitions` | `/events/{event}[/competitions]` | the same bouts; `count` is ESPN's |
| `ufc/core-v2/event_competition.json` | `/events/{event}/competitions/401913646` | no |
| `ufc/core-v2/event_competitor_linescores.json` | `/events/{event}/competitions/401913646/competitors/4049391/linescores` | no |
| `ufc/core-v2/athlete_record.json` | `/athletes/4049391/records` | no |
| `web-v3/athlete.json` | `/athletes/{fighter}` | ufc: Kevin Holland (3943695), 5 bouts. pfl: 3 bouts. `athlete`, `events` and `eventsMap` only |
| `ufc/web-v3/athlete_no_clock.json` | `/athletes/4685870` | Uroš Medić's bout 401231034 |

Things the captures pin down:

- An event is a card, a competition a bout; `match_number` 1 is the main event. A fighter is the only competitor.
- A draw has three judges' totals, no winner and no `method`.
- PFL bouts have a winner but no `method` and no scorecards, and can lack a weight class.
- A fight log files a no-contest under `gameResult` `D`, the letter of a draw.
- ESPN sends `-` for the clock of some early bouts.
