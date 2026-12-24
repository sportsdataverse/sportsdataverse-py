- **College baseball:** `scoring_runners` splits most names that ran together ("2 RBI CURTIS,Steph CRUZ,J scored"), and
  it keeps names with a lower-case ending ("Luis o scored").
- **College baseball:** `runs_scored` counts a runner the page names without a verb ("RBI (0-0) CHRISTMAN.") only
  when the RBI count says he scored.
- **College baseball:** "interference" after a runner's name is no longer read as part of the name, so a runner put out
  for interference on a strikeout counts as the second out.
