<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Yahoo + ESPN participants, four real games](#yahoo--espn-participants-four-real-games)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Yahoo + ESPN participants, four real games

Read by `tests/cfb/yahoo_pbp/test_participants.py`. Captured and trimmed 2026-11-30.

| ESPN event | Yahoo game | season | game |
|---|---|---|---|
| 401752764 | `ncaaf.g.202511080072` | 2025 | Auburn @ Vanderbilt |
| 401752706 | `ncaaf.g.202509130083` | 2025 | UTEP @ Texas |
| 401856685 | `ncaaf.g.202609190073` | 2026 | Alabama @ Florida St. |
| 401856674 | `ncaaf.g.202609120069` | 2026 | Kentucky @ Alabama |

- **`<yahoo game id>.json.gz`** is the shangrila `playbookBoxscore` game object (`data.games[0]`), as served.
  The trim drops `weather`, `gameCoverage` and each team's `lastGames`. It also cuts lineup players to the five fields
  the adapter reads: `displayName`, `playerId`, `teamId`, `uniformNumber` and `positionIds`. `playByPlay`, `drives`
  and everything else are kept whole.
- **`espn_<event>.json.gz`** is ESPN's own view of the same game. It holds `home_espn_team_id` /
  `away_espn_team_id` from the core v2 event, and one entry per core v2 play: `id`, `period`, `type`
  (`type.text`), the start `down` / `distance` / `yardsToEndzone` / `team`, and `participants`. That last is ESPN
  participant names by type, from `espn_play_participants`, with names resolved through the playbyplay sidecar and
  `$ref`.

Both are built by `scripts/yahoo_participants_fixtures.py` in the maintainers'
`notes/2026-11-30-pbp-actor-field-gap/` folder. The Yahoo bodies come from that folder's captured
`data/raw/cfb_alt/<event>_yahoo.json`; the ESPN side is fetched live.
