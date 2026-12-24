- **College baseball:** `scoring_runners` holds one name per run, and `runs_scored` no longer misses runs in plays where
  the page drops the word "scored". Two runners before one "scored" are split; a runner with no verb counts when the RBI
  count says he scored ("2 RBI CURTIS,Steph CRUZ,J scored", "RBI; Hill advanced to second; Hammit.").
- **College baseball:** "interference" after a runner's name is no longer read as part of the name, so a runner put out
  for interference on a strikeout or a ground out counts as the second out.
