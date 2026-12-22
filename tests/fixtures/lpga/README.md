<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [LPGA and Epson Tour fixtures](#lpga-and-epson-tour-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# LPGA and Epson Tour fixtures

Captured 2026-12-22 from `https://www.lpga.com/-`: the JSON the tours' own sites read. `player.json` and `stat_tables.json` keep only the part of the page data the parsers read; the rest (page settings, news, video) is left out.
Each file is the answer one `lpga_*` wrapper gets for the arguments below, with the request stamped under `_request`.
Long lists are cut to a few members and nothing else is changed, so totals over a cut list can fall short of the
source's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `schedule.json` | `/tournaments/list` | `season=2026` |
| `results.json` | `/tournaments/results` | `tournament_code="CMET", season=2026` |
| `scorecard.json` | `/tournaments/scorecard` | `tournament_id=2026077, entry_id=208960` |
| `round_stats.json` | `/tournaments/scorecard` | `tournament_id=2026077, entry_id=208960` |
| `tournament_info.json` | `/tournaments/infoline` | `tournament_code="CMET", season=2026` |
| `past_winners.json` | `/statistics/tournamentpastwinnerscarousel` | `tournament_code="CMET", count=10` |
| `stat_tournaments.json` | `/statistics/tournamentSelect` | `season=2026` |
| `stat_tables.json` | `/page/json` | `section="scoring"` |
| `stats.json` | `/statistics/statstable` | `season=2026, table_id="299e3094-a7ec-40a9-8ace-7b2721af6e02"` |
| `player_seasons.json` | `/statistics/playertournamentyears` | `player_id=99069` |
| `player_results.json` | `/statistics/playertournamentresults` | `player_id=99069, season=2026` |
| `player.json` | `/page/json` | `profile="/athletes/jeeno-thitikul/99069/overview"` |
