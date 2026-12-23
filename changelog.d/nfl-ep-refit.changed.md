- **NFL expected points:** the model is trained on 1999-2019, the seasons nflfastR's model before 7.0 trained on, and
  on our own rebuilt play-by-play. The old one also learned 2020-2025. Average expected points drop 0.06 to 0.07 a
  play from 2018 on, and move by under 0.01 before. (#1837)
- **NFL expected points:** from 2018 on, `ep` averages within 0.02 points of that earlier nflfastR model, where the old
  one sat about 0.05 above it. nflverse's current `ep` nets out the next possession, so it stays 0.3 to 0.4 lower
  than ours. (#1837)
- **NFL expected points:** on 2026 plays the new model's scoring probabilities are about 0.4% worse than the old
  model's, and its error in points is not measurably different. (#1837)
