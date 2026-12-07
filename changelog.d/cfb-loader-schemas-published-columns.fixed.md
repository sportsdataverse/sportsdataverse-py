- **CFB:** the returns tables of `load_cfb_model_pbp`, `load_cfb_team_summaries` and its weekly twin list the
  columns the releases publish (the passer / rusher / receiver ids and names, `paper_index_wins`); model pbp
  ids are Int64. (#1606)
- **CFB:** `load_cfb_pbp` returns `id` and `sequenceNumber` as Int64 for every season; 8 assets (2006-2016) publish
  them as integer strings, so a load mixing those seasons with others used to come back String. (#1606)
