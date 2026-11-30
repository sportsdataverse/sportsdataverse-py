- **CFB:** `cfb_standings(playoff_seeds=)`, `cfb_playoff_seeds()` and `cfb_simulations()` never CFP-seed a team
  whose `teams` `division` is not FBS (any case, spaces ignored; null stays eligible), as cfbseedR does. Before,
  an FCS team that won its only game against an FBS opponent could be seeded. (#1445)
