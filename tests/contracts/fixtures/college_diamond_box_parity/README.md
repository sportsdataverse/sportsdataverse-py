# College diamond box parity fixtures

Two real ESPN `summary` payloads (`site.api.espn.com/apis/site/v2/sports/baseball/{sport}/summary?event={id}`), fetched
2026-12-23 and cut to the keys `boxscore_parity_college_diamond` reads: the sides, the batting box and the play results.

| file | game | why |
|---|---|---|
| `college-baseball_401749651.json` | 2025 | the school scorer's wording; ESPN's `outs` is the count before the play |
| `college-softball_401872468.json` | 2026 | ESPN's own wording; `outs` is the count after the play |
