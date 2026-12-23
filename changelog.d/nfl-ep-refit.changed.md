- **NFL expected points:** the model is trained on 1999-2019, the seasons nflfastR trains on, and on our own rebuilt
  play-by-play. The old one also learned 2020-2025 and sat about 0.05 points above nflfastR on every play from 2018 on.
  Average expected points drop about 0.06 a play from 2018 on, and move by under 0.01 before. (#1837)
- **NFL expected points:** on 2026 plays the new model's scoring probabilities are about 0.4% worse than the old
  model's, and its error in points is not measurably different. (#1837)
