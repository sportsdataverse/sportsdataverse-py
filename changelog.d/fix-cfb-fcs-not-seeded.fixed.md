- **CFB:** `cfb_standings(playoff_seeds=)`, `cfb_playoff_seeds()` and `cfb_simulations()` never CFP-seed a team whose
  `division` is not FBS (any case, ends trimmed; null eligible), as cfbseedR does; with `rankings`, Notre Dame's bid
  reads its committee rank, and a sim with no FBS team left raises. (#1445)
