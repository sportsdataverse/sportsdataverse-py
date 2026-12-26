<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [ProA fixtures: provenance](#proa-fixtures-provenance)
  - [Games](#games)
  - [Pages](#pages)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# ProA fixtures: provenance

Real answers of the league's public site, fetched on **2026-12-26** without a login or key, 2 s apart. The tests read
only these files.

## Games

Each game is three files, byte for byte as received:

- `init_<game_id>.json`: `https://live.2basketballbundesliga.de/init/<game_id>`
- `info_<game_id>.json`: `https://api.2basketballbundesliga.de/lt/info/<game_id>`
- `history_<game_id>.txt`: the body of the long-poll read of `https://live.2basketballbundesliga.de/socket.io/` after
  the page's own `history` request for the game

| game_id | season | why |
|---|---|---|
| 101089 | 2014-15 | oldest season; second leg of the playoff final; no rebound split in the box score |
| 102766 | 2016-17 | two overtimes; shots on the larger drawing |
| 105891 | 2019-20 | two overtimes; the site's running score is wrong on three plays |
| 107444 | 2020-21 | playoff final that ends 93:93 (two legs) |
| 2003393 | 2025-26 | two overtimes; the site's period scores miss two points |
| 2005820 | 2026-27 | newest season; venue and officials |
| 90000 | 2024-25 | BBL-Pokal game listed with ProA |

## Pages

Fetched with the site's own season form (`POST season=2026/2027`). Cut from them: scripts, styles, inline styles,
comments, menus, header, footer, and logos. The team pages keep only the selectors, the team logo and the three tables a
parser reads; the club's address and contacts are not in the files.

Changed in them: where a player was under 18 on 2026-12-26, the day and month of the birth date are replaced with
1 January (two players in `team_421_2027.html`). The year is the site's.

| file | page |
|---|---|
| `schedule_<season>.html` | `https://www.2basketballbundesliga.de/spielplan/` |
| `standings_<season>.html` | `https://www.2basketballbundesliga.de/tabelle-proa/` |
| `team_421_<season>.html` | `https://www.2basketballbundesliga.de/teams/kader/421/` |
| `player_57676_2026.html` | `https://www.2basketballbundesliga.de/teams/kader/spieler/57676/` |

Seasons in file names are END years (2027 = 2026-27).
