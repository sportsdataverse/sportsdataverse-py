- **Basketball:** v3 reads a made free throw from the score it stamps (`shot_result` is empty on free throws), so
  `after_made_ft` starts are typed and transition-eligible; legacy-dialect `"0"`/`"0"` rows carry no score, so the
  running score no longer drops to zero mid-game. (#1592)
