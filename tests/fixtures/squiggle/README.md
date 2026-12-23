<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Squiggle fixtures](#squiggle-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Squiggle fixtures

Captured 2026-12-22 from `https://api.squiggle.com.au/`, the public Squiggle API. Every call sends
`sportsdataverse-py` as its User-Agent, as Squiggle asks. Each file is the answer one `squiggle_*` wrapper gets for
the arguments below, with the request stamped under `_request`. Long lists are cut to a few members and nothing else
is changed, so totals over a cut list can fall short of the feed's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `teams.json` | `/` | none |
| `games.json` | `/` | `round=1, season=2026` |
| `games_finals.json` | `/` | `season=2026` |
| `sources.json` | `/` | none |
| `tips.json` | `/` | `round=1, season=2026` |
| `standings.json` | `/` | `round=3, season=2026` |
| `projected_ladder.json` | `/` | `round=3, season=2026` |
| `power_rankings.json` | `/` | `round=3, season=2026` |

`games_finals.json` was captured 2026-12-23, after the season. Of the 218 games it keeps the eleven finals and one
draw (Collingwood v Hawthorn, round 8), in order of start time.
