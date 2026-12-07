- **Basketball:** the v3 possession context reads a made free throw from the score it stamps (`shot_result` is always
  empty on free throws) and pre-2017-18 `"0"`/`"0"` rows as no score, so `after_made_ft` starts and the clutch,
  garbage-time, 2-for-1 and late-foul flags on old seasons are right; `after_made_ft` is transition-eligible. (#1592)
