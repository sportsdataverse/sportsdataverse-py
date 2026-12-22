<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Cricsheet fixtures](#cricsheet-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Cricsheet fixtures

Captured 2026-12-22 from `https://cricsheet.org`. Data by Stephen Rushe (Cricsheet), under the
[Open Data Commons Attribution License 1.0](https://opendatacommons.org/licenses/by/1-0/).

Each JSON file is the answer one `cricsheet_*` wrapper gets, with the request stamped under `_request`. The match files hold
matches picked from several downloads, each under its Cricinfo id (`match_id`, the file's name in the archive).
"Cut" means later overs were removed; nothing else in a match is changed, so totals over a cut innings fall short.

| File | Source | Holds |
|---|---|---|
| `matches.json` | `/downloads/*_json.zip` | 1543984, 1453294, 225258, 1260104, 1490440: details only, no innings: a tie with a super over, an innings win, an awarded match, a D/L win, a no result |
| `match_players.json` | `/downloads/*_json.zip` | 1543984: details only |
| `innings.json` | `/downloads/*_json.zip` | 1543984, 1453294, 1183534: 1543984 whole, the others cut |
| `deliveries.json` | `/downloads/*_json.zip` | 1543984, 649089: cut |
| `wickets.json` | `/downloads/*_json.zip` | 1543984, 1384429, 1260104, 1546734, 1473469: only deliveries with a wicket, or cut |
| `people.json` | `/register/people.csv` | 8 rows |
| `people_names.json` | `/register/names.csv` | 4 rows |
| `venues.json` | `/register/venues.csv` | 5 rows |
| `venue_names.json` | `/register/venue_names.csv` | 4 rows |
| `datasets.json` | `/downloads/` | 16 sets |
| `downloads.html` | `/downloads/` | the page itself, cut to the same sets |
