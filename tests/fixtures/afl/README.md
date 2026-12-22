<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [AFL fixtures](#afl-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# AFL fixtures

Captured 2026-12-22 from `https://aflapi.afl.com.au/afl/v2`, the service behind afl.com.au. Each file is the answer
one `afl_*` wrapper gets for the arguments below, with the request stamped under `_request`. Long lists are cut to a
few members and nothing else is changed, so totals over a cut list can fall short of the feed's own. No key is
involved.

| File | Route | Arguments |
|---|---|---|
| `competitions.json` | `/competitions` | none |
| `seasons.json` | `/competitions/{competition_id}/compseasons` | none |
| `rounds.json` | `/compseasons/{comp_season_id}/rounds` | `comp_season_id=85` |
| `ladder.json` | `/compseasons/{comp_season_id}/ladders` | `comp_season_id=85` |
| `matches.json` | `/matches` | `comp_season_id=85, round=1` |
| `teams.json` | `/teams` | `comp_season_id=85` |
| `squad.json` | `/squads` | `comp_season_id=85, team_id=1` |
| `venues.json` | `/venues` | none |
