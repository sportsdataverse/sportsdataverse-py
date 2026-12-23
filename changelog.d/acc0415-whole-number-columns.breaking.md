- **All sports:** a whole-number column with a missing value stays Int64 (nullable `Int64`, `pd.NA`, in pandas); it became decimals.
  Covers the JSON and HTML parsers, the schedule, roster and play-by-play readers, and the NFL and college football extra-point,
  penalty and catch yardage columns. Release loaders, Statcast and the analytics functions are unchanged. (#1880)
