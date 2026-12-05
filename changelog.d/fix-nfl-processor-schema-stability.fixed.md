- **NFL / CFB pbp:** `NFLPlayProcess.plays_frame` has one column set: the 15 columns ESPN ships on some games only
  (`wallclock`, `pointAfterAttempt.*`, 2025+ `penalty.*` / `review.*` / `yardsAfterCatch`) are null where absent;
  `nfl_pbp_disk()` runs a summary without `videos`; the shared ESPN box parser reads `--` as null (`adjQBR`) (#1513)
