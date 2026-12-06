- **Football:** `fixed_drive`, `series` and `series_success` are Int64 in the ESPN NFL and CFB processors, as
  nfl-data's published ESPN pbp and the `load_cfb_pbp` docs carry them (the shared port emitted Int32). (#1568)
- **NFL:** a declined or offsetting foul moves no `yds_penalty` unless another foul on the play is enforced ("Face
  Mask (15 Yards), declined." was 15); the old guard read labels `penalty_detail` never holds. (#1568)
