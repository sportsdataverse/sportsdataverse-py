- **NHL:** `weighted_ridge` solves a sparse design exactly (`spsolve`) instead of stopping cg at `rtol=1e-5`, so
  skater RAPM values move slightly; a singular sparse system now raises `LinAlgError`, as the dense path does. (#1654)
