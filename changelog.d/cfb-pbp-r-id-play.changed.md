- **CFB:** `load_cfb_pbp_r` returns `id_play` as Int64 (it was Float64), so seasons stored as numbers and
  as text stack. Ids published as doubles keep their rounding. (#1926)
