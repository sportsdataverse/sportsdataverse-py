<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NCAA.com GraphQL fixtures](#ncaacom-graphql-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NCAA.com GraphQL fixtures

Captured 2026-12-22 from `https://sdataprod.ncaa.com/`, the gateway behind ncaa.com's scoreboards. Its terms bar
bulk collection, so these stay small excerpts. Each file is the answer one `ncaa_gql_*` wrapper gets for the
arguments below, with the request stamped under `_request`. Long lists are cut to a few members and nothing else is
changed, so totals over a cut list can fall short of the feed's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `schedule_dates.json` | `/` | `division=1, season=2026, sport_code="WVB"` |
| `scoreboard.json` | `/` | `contest_date="12/17/2026", division=1, season=2026, sport_code="WVB"` |
| `game.json` | `/` | `contest_id=6645228` |
| `boxscore.json` | `/` | `contest_id=6645228, sport_code="WVB"` |
| `team_stats.json` | `/` | `contest_id=6645228, sport_code="WVB"` |
| `pbp.json` | `/` | `contest_id=6645228, sport_code="WVB"` |
| `scoring_summary.json` | `/` | `contest_id=6640609` |
| `championship.json` | `/` | `division=1, sport_url="volleyball-women", year=2026` |
