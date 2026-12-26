# Substitution names the box score spells another way

Real stats.nba.com and stats.wnba.com payloads for `tests/nba/test_nba_sub_names.py`, copied on
2026-12-22 from the hoopR-nba-stats-raw store (commit `ec7cf08`) and the wehoop-wnba-stats-raw store
(commit `39fcbc9`), `json/<endpoint>/<season>/<game_id>.json`, and gzipped (`gzip -9 -n`). Nothing
is synthetic or edited.

A `SUB: X FOR Y` row gives the outgoing player's id but only the incoming player's name. The box
score holds each player's current name, so an older name, an initial or a mononym did not match, and
the player who went off kept his place. Agreement counts the feed rows whose ten players equal the
`gamerotation` stints.

| Game | Rows | Agree before, pbp producer | Agree after, both producers | Name in the `SUB:` row |
|---|---|---|---|---|
| `0021600966` | 517 | 440 | 513 | `Nene` (box: Nene Hilario) |
| `0021800869` | 515 | 431 | 507 | `Kanter` (box: Enes Freedom) |
| `0022000829` | 458 | 377 | 445 | `Ca. Martin`, `Co. Martin` |
| `0022300598` | 603 | 510 | 584 | `Je. Green`, `Ja. Green` |
| `1021900126` | 423 | 361 | 420 | `Parker`, `Ndour` (box: Parker-Tyus, Ndour-Fall) |
| `1041400203` | no rotation published | | | Faulkner starts the second quarter and appears only when she is substituted. |
| `1029800113` | no rotation published | | | `McCray, Nikki (` is Penny Moore: the plays say 100069, the box score 100374. |

`1029800113` (copied 2026-12-23, `wnba_stats/json/<endpoint>/1998/`) has only the plays and the box score. Against
the box score's minutes its lineups were 32.8 player-minutes off with two ids for one player and 4.8 with one.

Three NBA games copied 2026-12-26 from hoopR-nba-stats-raw (`c9542ad`), `nba_stats/json/<endpoint>/<season>/`:

| Game | Files | Why |
|---|---|---|
| `0029601099` | plays, box score | Melvin Booker is 775 in the plays, 511 in the box score (14 games of 1996-97) |
| `0029600021` | plays, box score | Lionel Simmons is 471 in the plays, 1489 in the box score (this game only) |
| `0021900696` | plays | a replay ruling, without a team, carries the number 775 |
