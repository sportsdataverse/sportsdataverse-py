- **CFB two-point model:** `prob_2pt` comes from a refit `two_pt_model`. The old fit learned from the 1,960 of
  3,349 tries ESPN labels (48.9% made, against 43.0%), and averaged 0.50. It has three features now (no `era`),
  and `calculate_two_point_probability` reads a pbp row's margin after the touchdown. (#457)
