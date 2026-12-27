<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [KBL fixtures](#kbl-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# KBL fixtures

Source: the maintainers' captures of 2026-10-12, host `https://api.kbl.or.kr`.

- `captures/`: the 45 truncated captures, copied unchanged (captured live 2026-10-12, arrays cut to 3 rows).
- `full/`: untruncated bodies fetched live on 2026-10-13 with the headers `Channel: WEB`, `TeamCode: XX`, 1.5 s apart:
  game `S47G01N49` (header, text-cast with `quarterList=Q1,Q2,Q3,Q4,EQ1..EQ4`, player-stat, team-record, match-chart),
  `/leagues/S45G01/stats/players`, `/league/rank/S45G01`, `/league/playoff/new/S45G01`,
  `/league/rank/S45G01/team-tracks`, and the first 600 rows of `/players` (1,495 rows live; cut for size).
  Numeric dtypes in the returns schemas come from these bodies.
- `full/*__S49G01N108.json`: header, player-stat and match-chart of a game whose shot chart files one player under his
  former club, saved 2026-12-25.
- `full/*__S45G01N138.json`, `full/*__S45G01N103.json`: the same three bodies of a game where that player's shots differ
  from the box score, and of one where two players are filed under each other's club and two under a third, saved 2026-12-25.
- `full/text-cast__late_clock__S47G01N218.json`: ten play-by-play rows, two of them with 10:36 left of a ten-minute
  quarter, saved 2026-12-25.
- `spec_paths.json`, `season_crosswalk.json`: written by `tools/codegen/gen_kbl.py` (the spec's routes, the route behind
  each wrapper, the README seasonCode crosswalk).
