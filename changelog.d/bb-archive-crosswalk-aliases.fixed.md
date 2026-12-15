- **NBA:** `build_archive_crosswalks` pairs 8 players whose ESPN and stats.nba names never matched (Nene, Flip
  Murray, Spanoulis, DJ Mbenga, Ayon, Kravtsov, Datome, Spellman) through an ESPN-to-stats id table, and its joins
  and sorts keep row order, so the greedy per-game match gives the same pairs on every run. (#1666)
