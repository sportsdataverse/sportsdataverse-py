- **CFB two-point model:** `prob_2pt` comes from a refit `two_pt_model` with three features (no `era`).
  The old fit averaged 0.50 on tries that convert 43%: it learned from the 1,960 rows ESPN labels.
  `calculate_two_point_probability` reads a pbp touchdown row's margin after the touchdown. (#457)
