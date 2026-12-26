<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [KLS fixtures: provenance](#kls-fixtures-provenance)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# KLS fixtures: provenance

Whole pages of <https://kss-live.com>, unchanged, gzipped, fetched on **2026-12-26** one at a time. The tests and
`tools/codegen/gen_kls.py` read only these files. A name is the season folder, the page and its parameters.

| File (`.html.gz`) | Page | What |
|---|---|---|
| `s2627_rezultati` | `/s2627/ukkls/rezultati.php` | Newest season (2026-27): results, 93 of 240 games played |
| `s2627_kalendar` | `/s2627/ukkls/kalendar.php` | Its calendar: 136 games have a date without an hour, 5 are postponed (`odloženo`) |
| `s2627_tabela` | `/s2627/ukkls/tabela.php` | Its table |
| `s2627_box_1_93` | `/s2627/ukkls/box.php?lg=1&id=93` | Newest season: box score |
| `s2627_play_by_play_1_93` | `/s2627/ukkls/play_by_play.php?lg=1&id=93` | Its plays |
| `s2627_box_1_240` | `/s2627/ukkls/box.php?lg=1&id=240` | A game that has not been played |
| `s2526_rezultati` | `/s2526/ukkls/rezultati.php` | 2025-26: results, all played |
| `s2526_kalendar` | `/s2526/ukkls/kalendar.php` | Its calendar |
| `s2526_tabela` | `/s2526/ukkls/tabela.php` | The table at that address: the site shows the 2026-27 teams, all zeros |
| `s2526_box_2_1` to `s2526_box_2_12` | `/s2526/ukkls/box.php?lg=2&id=1 ... 12` | All playoff games of 2025-26; 12 is the final, with an overtime |
| `s2526_play_by_play_2_10`, `s2526_play_by_play_2_12` | `/s2526/ukkls/play_by_play.php?lg=2&id=10, 12` | Plays of a playoff game and of the overtime final |
| `no_such_game` | `/s2526/ukkls/box.php?lg=2&id=13` | The page of a game the season does not have (the site's own script error) |
| `s2526_tim_podaci_2_5` | `/s2526/ukkls/tim_podaci.php?lg=2&id=5` | A team's page |
| `s2526_igrac_stat_2_25` | `/s2526/ukkls/igrac_stat.php?lg=2&igrac=25` | A player's page |
| `s2324_rezultati` | `/s2324/ukkls/rezultati.php` | First season (2023-24): results |
| `s2324_tabela` | `/s2324/ukkls/tabela.php` | Its table |
| `s2324_box_1_1` | `/s2324/ukkls/box.php?lg=1&id=1` | First season: box score |
| `s2324_play_by_play_1_1` | `/s2324/ukkls/play_by_play.php?lg=1&id=1` | Its plays |
| `s2324_box_2_13` | `/s2324/ukkls/box.php?lg=2&id=13` | A game awarded 0:20, without a box score |
| `s2324_play_by_play_2_13` | `/s2324/ukkls/play_by_play.php?lg=2&id=13` | Its empty plays page |
