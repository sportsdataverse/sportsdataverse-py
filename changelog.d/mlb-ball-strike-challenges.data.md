- **MLB:** `load_mlb_pitches` has three new columns for ball-strike (ABS) challenges: `abs_challenge_team_id`,
  `abs_challenge_player_id` and `abs_challenge_overturned`. 2026 has 10,749 challenges, 5,804 of them overturned;
  earlier seasons have none. They sit before `is_placeholder`, and no other value changed. (#1945)
