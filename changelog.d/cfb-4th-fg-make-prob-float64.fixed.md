- **CFB:** the fourth-down `fg_make_prob` is float64, not the booster's float32, so the 0.9 clamp and `fg_wp`'s
  `(1 - fg_make_prob)` no longer round in float32 (about 3e-6 points of `go_boost`); cfbfastR now matches to
  1e-6. (#1468)
