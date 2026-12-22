# ESPN Rugby, Rugby League, Australian Football, Volleyball, Water Polo and Field Hockey Fixtures

Captured 2026-12-22 for `tests/test_espn_minor_team_sports.py`, under `<our sport name>/<ESPN league slug>/site-v2/`,
stored as compact JSON without links, logos, headshots, calendars, broadcasts and notes. The path starts with
`https://site.api.espn.com/apis/site/v2/sports/{ESPN sport}/{league}`; ESPN's sport slugs are `rugby`,
`rugby-league`, `australian-football`, `volleyball`, `water-polo` and `field-hockey`.

| Capture | Match | Files |
|---|---|---|
| `rugby/180659` (Six Nations) | 602514, Ireland v Scotland | scoreboard, summary |
| `rugby_league/3` (NRL) | 604844, Panthers v Knights | scoreboard, summary |
| `australian_football/afl` | 1133711, Fremantle v Brisbane Lions | scoreboard, summary |
| `volleyball/womens-college-volleyball` | 401933362, Louisville at Pittsburgh | scoreboard |
| `water_polo/mens-college-water-polo` | 401932700, California at UCLA | scoreboard |
| `field_hockey/womens-college-field-hockey` | 401920142, Maryland at Northwestern | scoreboard |

`scoreboard.json` is `/scoreboard?dates={match day}`, at most two matches, without leaders, statistics, line-ups, play
details and odds. `summary.json` is `/summary?event={match}`, cut to `boxscore` (every player) and `header`.

Things the captures pin down:

- Rugby and rugby league nest named statistics under each athlete, and the team list under one block named `general`.
- The AFL's player blocks have `labels` and `descriptions` but no `keys`; the names come from the team statistics
  (`_label_keys`). A named player who did not take the field has `--` in every cell.
- Player values add up to the team's for the counting statistics the test lists. Known differences are ESPN's: rugby
  union team `kicks` is 0, team `metres` can differ by a few, and AFL team `behinds` includes rushed ones.
