<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Hungarian NB I/A fixtures: provenance](#hungarian-nb-ia-fixtures-provenance)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Hungarian NB I/A fixtures: provenance

Real pages of the Hungarian federation's league site, `https://hunbasket.hu`, fetched on **2026-12-26** (no key, 2 s
apart). Each page is cut to what the parsers can read (no scripts, styles, menus, footers or mobile copies of the
tables), then gzipped; every cut page parses to the same record as the full one. The
club pages also lack their contact section (`team-info`: office, phone, staff names). The tests read only these files.

`x2526` is the site's key of season 2025-26. `{game}` stands for the last part of the file name.

| File | Address | What |
|---|---|---|
| `game_x0809_hun_632`, `events_x0809_hun_632` | `/merkozes/x0809/hun/{game}`, `/merkozes-esemenylista/x0809/hun/{game}` | First season on the site: a box score, no plays |
| `game_`, `events_x1718_hun_960` | the same two pages, `x1718/hun` | First season with plays. One player has two ids: `A73796` in the plays, `A100313` in the box score |
| `game_`, `events_x1718_hun_ply_34` | `x1718/hun_ply` | A playoff game of that season |
| `game_`, `events_`, `shots_x2122_whun_1441` | `x2122/whun` | Women; first season with shot positions |
| `game_`, `events_`, `shots_x2425_hun_76482` | `x2425/hun` | The chart holds the dunks too, and files a shot at the buzzer under the next period |
| `game_`, `events_`, `shots_x2425_whun_plya_117841` | `x2425/whun_plya` | Women's relegation round; the chart orders two shots of one second the other way round |
| `game_`, `events_`, `shots_x2526_hun_122723` | `x2526/hun` | Two overtimes |
| `game_`, `events_`, `shots_x2526_hun_ply_134707` | `x2526/hun_ply` | A playoff game |
| `game_`, `events_x2526_hun_122743` | `x2526/hun` | A free throw typed in late: `Q3 / 44:21` is 4:21 of the first quarter |
| `game_`, `events_x2526_hun_122809` | `x2526/hun` | A finished game whose plays lack the end mark |
| `game_`, `events_`, `shots_x2526_hun_122863` | `x2526/hun` | Five plays with an impossible clock (`Q3 / 59:25` to `59:36`), one of them a shot |
| `game_`, `events_`, `shots_x2526_hun_122887` | `x2526/hun` | The plays name a player by a stand-in id, `SPIv-3` |
| `game_`, `events_x2526_hun_123073` | `x2526/hun` | One overtime; the clock runs on past the second quarter, so later periods are printed one too low |
| `game_`, `events_`, `shots_x2526_hun_123077` | `x2526/hun` | The chart lists two misses in the other order |
| `game_x2526_hun_ply_134269` | `x2526/hun_ply` | The period scores do not add up to the final score |
| `game_`, `events_x2627_hun_134935` | `x2627/hun` | Newest season: plays, no shot chart |
| `game_x2627_hun_134911` | `x2627/hun` | Newest season, with a team row in the box score |
| `game_x2526_hun_999999` | `/merkozes/x2526/hun/hun_999999` | What the site answers for a game that does not exist |
| `stages_x2526_hun`, `stages_x1314_whun` | `/menetrend/ferfi/x2526/hun`, `/menetrend/noi/x1314/whun` | Stage menus; the second lists `whun` twice |
| `schedule_x2627_hun`, `schedule_x2526_hun_ply`, `schedule_x1314_whun` | `/menetrend-teljes/{ferfi,noi}/{season}/{stage}` | A season in progress, a playoff, an old season without rounds |
| `stages_x1213_whun`, `schedule_x1213_whun*` | `/menetrend/noi/x1213/whun`, `/menetrend-teljes/noi/x1213/{stage}` | A whole season; `whun_2phl` repeats 30 games of the regular season without their date, `whun_2ph` is empty |
| `stages_x0910_hun`, `schedule_x0910_hun*` | `/menetrend/ferfi/x0910/hun`, `/menetrend-teljes/ferfi/x0910/{stage}` | A whole season; `hun_ply` has 12 playoff games under a regular-season number. At the address the site links for them (`/merkozes/x0910/hun_ply/hun_815` to `hun_826`, opened in December 2026) they have a score and no players |
| `standings_x2526_hun`, `standings_x2526_hun_ply` | `/tabella/ferfi/x2526/{stage}` | A table, and the answer for a stage without one |
| `team_x2627_9003`, `team_x0809_9003`, `team_x2526_99999` | `/csapat/{season}/hun/{team_id}/-` | Rosters, and the answer for a club that does not exist |
| `player_x2627_A441088`, `player_x1718_A53266` | `/jatekos/{season}/hun/{player_id}/-` | Player pages |

The `shots_*.json.gz` files are the answers to `POST /ajax/film.php` with
`gamecode={game}&lea={stage}&year={season}&f=getShootchart`, the call every match page makes for its shot chart.
