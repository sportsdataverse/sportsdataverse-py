- **CFB and NFL win probability:** a try that ends the first half keeps the scorer's lead when the scorer also
  receives the second-half kickoff; a made kick there moved win probability by up to 97 points. (#1957)
- **Paper Index:** `paper_index_games` takes a college game's winner from its final score (`FINAL_SCORE_COLUMNS`),
  not the last play's, which can stop short of it. (#1957)
- **CFB team box:** a run ESPN typed "Penalty" stays its rusher's carry and leaves the team's `rushes`, `rush_yards` and
  rushing EPA, as it already left `scrimmage_plays`; 22 team-games of 2025 had one rush more than plays. (#1957)
- **CFB plays and series:** a period marker or possession note ESPN typed a run, pass or punt ("End of OT",
  "OKST ball on OKST 25.") is dropped like every other marker. A new series also starts where the ball changes hands
  inside one ESPN drive id, so a touchdown drive no longer ends "First down". (#1957)
- **CFB overtime scores through 2013:** a touchdown, kick or field goal ESPN's board booked early or late moves the
  score on its own row, when the plays add up to the final; 56 of 320 overtime games change. (#1957)
