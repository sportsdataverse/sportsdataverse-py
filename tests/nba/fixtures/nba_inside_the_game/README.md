<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NBA.com Inside the Game blueprint fixtures](#nbacom-inside-the-game-blueprint-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NBA.com Inside the Game blueprint fixtures

Real captures backing `tests/nba/test_nba_inside_the_game.py`: the `<script id="__NEXT_DATA__">` JSON of each
page, fetched 2026-12-07 with curl_cffi (`impersonate="chrome"`) from a residential connection.

| File | URL | Page |
|---|---|---|
| `blueprint_0022601211.json` | `https://www.nba.com/inside-the-game/blueprint/0022601211` | postgame report, SAC @ DEN 2026-12-06, every module including `team_top_sets` |
| `blueprint_0022601212_pregame.json` | `https://www.nba.com/inside-the-game/blueprint/0022601212/pregame` | pregame report, MIA @ IND 2026-12-07, captured before tip-off |
| `blueprint_0022500001_no_report.json` | `https://www.nba.com/inside-the-game/blueprint/0022500001` | a 2025-26 game: no `report`, the landing page's `modules` instead |

Trimmed to keep the files small, with the structure kept:

- `props` keeps only `pageProps`, and `pageProps.layout` (site navigation) is emptied; the dropped keys are site
  configuration and the request's Akamai geolocation headers.
- Postgame: the first 6 of 165 shots, 2 of 5 defining moments, each gravity heat-map `grid` cut to 2 x 3 (its
  `shape` still says 47 x 50), one play cluster per team with one play and one video rendition.
- Pregame: 2 players per `team_leaders` stat, one play cluster per team with one play and one video rendition.
- No report: `page` emptied and one item kept per landing-page module.
