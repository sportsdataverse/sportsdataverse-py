- **CFB play frame:** `CFBPlayProcess.plays_frame` gains nflfastR's `fixed_drive`, `fixed_drive_result`, `series`,
  `series_success` and `series_result`, from the NFL processor's port, now shared as
  `football.fixed_drives.add_fixed_drives_series`. The `load_cfb_pbp` release gains them on its next reprocess. (#1547)
