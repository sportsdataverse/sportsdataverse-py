<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [LNP (Serie A2) fixtures: provenance](#lnp-serie-a2-fixtures-provenance)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# LNP (Serie A2) fixtures: provenance

Real pages of `https://www.legapallacanestro.com` and files of the feed its calendar loads
(`https://lnpstat.domino.it/getstatisticsfiles`), all fetched live on **2026-12-26** (games marked with a date: on that
day, those of **2026-12-27** with their schedule file; `archive_x0102_italega2_rounds.json`: **2026-12-29**), without a key and ten seconds apart. Gzipped. Pages are cut to the `main-container` block: head, site header and footer (menus, sponsors) and
scripts are gone, except the few `Drupal.settings` keys the reader uses. JSON files are untouched, except
`archive_x0102_italega2_rounds.json`, which holds only the table rows of its pages.

| File | Source | What |
|---|---|---|
| `box_<season>_<game>.html`, `plays_<season>_<game>.html` | `/wp/match/<game>/<competition>/<season>` and `…/play-by-play` | One game's box score and plays |
| … `x2627_ita2_565` | competition `ita2` | Newest season |
| … `x2526_ita2_ply_76` | `ita2_ply` | Playoff game, one overtime |
| … `x2324_ita2_a_1361` | `ita2_a` | Overtime; the plays link one player (Landi) to a placeholder id |
| … `x2021_ita2_a_4` | `ita2_a` | Overtime, filed by the site under period 1 |
| … `x1819_ita2_b_7` | `ita2_b` | The plays link one player (Tinsley) to a placeholder id |
| … `x1718_ita2_a_5` | `ita2_a` | Oldest season with player plays; one row out of order |
| … `x1819_ita2_ply_42` | `ita2_ply` | 2026-12-27. The plays stop at 39:41, without the row that ends the game |
| … `x1718_ita2_a_207` | `ita2_a` | 2026-12-27. Two overtimes, one row for both in the period line |
| … `x1718_ita2_b_5` | `ita2_b` | 2026-12-27. One overtime, not in the period line |
| … `x1718_ita2_a_132` | `ita2_a` | 2026-12-27. The period line lost the first quarter and has a blank fourth row |
| … `x1213_ita2_3564` | `italega2` | Plays without players or clock |
| `box_x0102_italega2_1.html` | `/wp/match/italega2_1/italega2/x0102` | Oldest season with a box score |
| `box_x0102_italega2_ply_4`, `…_11`, `…_13`, `…_17` | `/wp/match/<game>/italega2_ply/x0102` | Fetched 2026-12-30. Playoff games whose page prints one player's line twice, the second time without a name above both teams' totals. Cut to the game's header and box score; **the teams and players have made-up names and the logos are gone**, the numbers are the site's |
| `box_not_played.html` | `/wp/match/ita2_570/ita2/x2627` | A game still to be played |
| `plays_none_x1617.html` | `/wp/match/ita2_a_10000/ita2_a/x1617/play-by-play` | A game without plays |
| `plays_none_x1415_ita2_ply.html` | a 2014-15 playoff game's `/play-by-play` | No plays, and the final score where the periods should be |
| `plays_no_game.html` | a 2008-09 `/play-by-play` address with an id that does not exist | The site's empty game page |
| `archive.html` | `/serie/1/archivio-storico` | The archive form and its season menu |
| `archive_x0102_italega2_1`, `archive_x0304_italega2_1`, `archive_x2425_ita2_1` | the same form, POST, round 1 | Round lists; 2003-04 is empty |
| `archive_x0102_italega2_rounds.json` | the same form, POST, rounds 1 to 25 and 30 | 2026-12-29. Only the table rows, by round. Round 25 is empty; its games are under round 23. Rounds 26 to 29 were not fetched, the test makes them up |
| `archive_x0203_italega2_all` | the same form, POST | A season listed in one table |
| `archive_x1415_ita2_ply_first`, `…_finale-5`, `…_refused` | the same form, POST | Playoffs: first page, a named round, and the same round asked without `form_build_id` (wrong games) |
| `archive_x2324_ita2_clock_all` | the same form, POST | The clock rounds, in one table; the feed has no file for them |
| `standings_archive.html`, `standings_x1718_ita2_a_1`, `…_30` | `/serie/1/archivio-storico/classifiche`, GET and POST | Old standings |
| `calendar.html` | `/serie/1/calendario` | Rounds of the running season |
| `postseason_2026_*.html`, `postseason_2024_*.html` | `/serie/1/playoff-playout/<year>/<tab>` | Postseason tabs |
| `feed_<season>_<competition>_<round>.json` | `?task=schedule&year=…&league=…&round=…` (`&pl=ply` for playoffs) | Schedule files |
| `feed_standings_x2526_ita2.json` | `?task=standings&year=x2526&league=ita2&round=ista` | Standings file |
| `feed_no_file.json` | the 2026-27 playoffs file | The feed's HTTP 404 body |
| `roster_13088.html` | `/squadra/wp/13088` | Team page cut to the club's name and roster table |
| `player_A53578.html` | `/giocatore/wp/A53578` | Player page |

Players who were under 18 on 2026-12-26 have January 1 as their birth day here; the site has the full date.
