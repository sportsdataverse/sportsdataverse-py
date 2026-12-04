- **NBA/WNBA:** `v3_placement=True` pairs a substitution only with the v3 action whose player going out matches
  ESPN's `athlete_id_2`, so runs of substitutions the two feeds number with a constant shift no longer trade
  players. (#1497)
- **NBA/WNBA:** v3 placement maps each v3 person to one ESPN athlete only, so a rebound credited to different players
  can no longer give a low-usage athlete another player's person and drop his substitution's pair. (#1497)
