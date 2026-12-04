- **NBA/WNBA/G League:** `enhanced_pbp_from_payload` sorts a rebound typed before the same player's putback,
  which v3 `actionId` lists after the basket, back before the made shot, flagged `putback_reb_before_make` in
  `order_repair`. Row order changes in WNBA 2020 (3 games) and NBA 2015-16 (1 game) until republished. (#1485)
