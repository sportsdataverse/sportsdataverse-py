<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [ABA League fixtures: provenance](#aba-league-fixtures-provenance)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# ABA League fixtures: provenance

Real pages and bodies from the ABA League sites, captured live on **2026-10-12** (keyless, 1 s apart) by
the maintainers' capture tool, plus one full page fetched
2026-10-13. The tests read only these committed files.

| File | Source URL | What |
|---|---|---|
| `full/match_6_25_1.json` | `https://www.aba-liga.com/match/6/25/1/Overview` (fetched 2026-10-13) | The FULL, untruncated parsed record (`aba_parsers.record_for("match", ...)`) of ABA 2025-26 game 6, Buducnost VOLI 93:97 Spartak Office Shoes after overtime: 24 box rows (2 did-not-play), 659 play-by-play events, 5 periods. The numeric dtypes of the match frames come from it. The 478 KB HTML page itself is not committed |
| `match_6_25_1.html`, `match_1_8_1.html` | `/match/6/25/1/Overview`, `/match/1/8/1/Overview` (2008-09, box only) | Maintainers' cut-down copies (head, scripts and other tabs dropped; each play-by-play table keeps its first 4 and last 13 rows plus one scoring, timeout and team-only row) |
| `match_47_24_2.html`, `match_15_25_2.html`, `match_4_23_2.html`, `match_30_23_2.html` | ABA League 2's `/match/47/24/2/Overview`, `/match/15/25/2/Overview`, `/match/4/23/2/Overview`, `/match/30/23/2/Overview`, captured 2026-12-25 | Cut to the header, quarter table and box score: team minutes `250:0` / `250:1` after double overtime, a team +/- of `-17.4`, two player rows without the advanced columns, and a play-by-play without the `game finished` line. 47 and 30 keep the period markers and the last nine plays; 30 keeps two players a side |
| `match_36_17_2.html` | ABA League 2's `/match/36/17/2/Overview` (2017-18), captured 2026-12-25 | Cut to the header, quarter table and box score: triple overtime, and a team +/- of zero printed as `2.2204460492503E-16`. |
| `match_79_25_1.html`, `match_90_26_1.html` | `/match/79/25/1/Overview`, `/match/90/26/1/Overview`, captured 2026-12-25 | Cut to the header, quarter table, two players a side and every scoring play and period marker: the running score slips back a point (79), and one free throw is listed out of order (90) |
| `calendar_25_1.html` | `/calendar/25/1/` | Maintainers' cut-down copy: 3 rounds, at most 2 games each |
| `standings_25_1.html` | `/standings/25/1/` | Every table whole (the balance checks need every row) |
| `calendar_19_1.html`, `calendar_20_1.html`, `calendar_19_2.html` | `/calendar/19/1/`, `/calendar/20/1/` and ABA League 2's `/calendar/19/2/`, captured 2026-12-22 from a GitHub runner | Cut to the rounds with a forfeit or a cancelled game: those rows plus the round's first other game (2020-21 keeps two of its 15 undated forfeits) |
| `standings_19_1.html`, `standings_17_2.html` | `/standings/19/1/` and ABA League 2's `/standings/17/2/`, captured 2026-12-22 from a GitHub runner | Every table whole: provisional points marked `(*)`, and a table 20 points out because of a forfeit |
| `player_4807_25_1.html` | `/player/4807/25/1/carlik-jones/` | Maintainers' cut-down copy: info box and Clubs box whole, game log cut to two games and the Average row |
| `create_shooting_chart_6_25_1.json`, `create_json_6_25_1.json` | `/live-match/rezultati-1718/create_shooting_chart.php?id=6&sez=25&lea=1`, `create_json.php?id=6&sez=25&lea=1` | Whole bodies (the scope checks need every row) |
| `create_scoredifference_unknown.json` | `create_scoredifference.php?id=9999&sez=25&lea=1` | The 40-row zero placeholder an unknown id gets (refused) |
| `captures/*.json` | the maintainers' capture records | The parsed capture records, every array cut to 3 rows: the per-route fixtures (`calendar@8_1` is 2008-09, `*@25_2*` ABA League 2, `*@17_1_1` 2017-18). HTML pages are banked as the parsed record, never as HTML |
| `spec_paths.json` | `aba-liga.openapi.yaml` | The spec's eight routes, written by `tools/codegen/gen_aba.py` |

Nothing is masked: no official's personal data appears on these pages (names only); the player bio is the public profile.

`team_900_25_1.html` and `captures/team__teamId.json` (a squad page, `aba_team_roster`) are **made up**: no real person or club, only the layout of the real page.
