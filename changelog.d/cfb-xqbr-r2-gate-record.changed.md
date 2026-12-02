- **CFB xQBR:** the bundled `qbr_model.gate.json` is now cfbfastR-cfb-data's R2 record. It gates the same
  booster on a fresh holdout, 2026 weeks 5-14 (1,110 QB-games), because the weeks 1-4 holdout had already
  been spent: RMSE 12.19 -> 12.03, dMSE -3.94 [-6.19, -1.58]. The model bytes are unchanged. (#1461)
