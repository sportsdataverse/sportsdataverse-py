- **CFB:** `cfb_standings(playoff_seeds=)`, `cfb_playoff_seeds()` and `cfb_simulations()` never CFP-seed a team
  whose `teams` `division` is not FBS (any case, spaces ignored; null stays eligible), as cfbseedR does; Notre Dame's
  bid reads its committee rank when `rankings` is given, and a sim with no FBS team left raises. (#1445)
