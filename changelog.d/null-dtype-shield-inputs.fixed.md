- **NFL:** the Shield pbp build reads an all-null input (polars 2's `Null` dtype: `down`, `desc`,
  `fixed_drive_result`, a crew name) as a typed null instead of raising; so do the shared football play and
  possession flags. (#1624)
