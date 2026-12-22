<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [IndyCar fixtures](#indycar-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# IndyCar fixtures

Captured 2026-12-22 from `https://www.indycar.com/api/results`, the results service behind indycar.com. Each file is
the answer one `indycar_*` wrapper gets for the arguments below, with the request stamped under `_request`. Long
lists are cut to a few members and nothing else is changed, so totals over a cut list can fall short of the feed's
own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `sessions.json` | `/SeasonDropDown` | none |
| `session_results.json` | `/EventsSessionDetails` | `session_id=6732` |
| `drivers.json` | `/DriversByYear` | `season=2026` |
| `standings.json` | `/YearPointSummary` | `season=2026` |
| `race_points.json` | `/YearPointSummary` | `season=2026` |
| `race_winners.json` | `/AllTimeWinnersByYearSeries` | `season=2026` |
