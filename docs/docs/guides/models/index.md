---
title: Model write-ups
sidebar_label: Overview
sidebar_position: 0
description: "What some of the models in sportsdataverse-py do, how each was tested, and where each falls short."
---

# Model write-ups

One page per model: what it answers, how to call it, how it did on games it had not seen, and what it can't do. A
model that failed its own test gets a page too, and the page says so.

| Model | Function | The result in a line |
|---|---|---|
| [Basketball live win probability](./basketball-live-win-probability.md) | `nba_in_game_win_prob` and three more | In college games, a better pregame number helps more than the model does over a plain formula |
| [Possession value](./possession-value.md) | `nba_epv_plays` and three more | A little better than a lookup table, in all four leagues |
| [Current player impact](./current-player-impact.md) | `load_nba_current_impact`, `load_wnba_current_impact` | Better than a season-to-date rating, most of all early in a season |
| [MLB player value](./mlb-player-value.md) | `mlb_player_value` | Failed: a club's run difference predicts its next season better |
| [PWHL live win probability](./pwhl-live-win-probability.md) | `pwhl_in_game_win_prob` | The NHL's model, unchanged, was as good as anything fitted on the PWHL |
| [NBA shot making](./nba-shot-making.md) | `add_shot_make_prob`, `nba_shot_value` | 3% to 4% better than a zone table every season, nearly all of it at the rim |
| [NBA chance of playing](./nba-chance-of-playing.md) | `nba_projected_box` | A fifth less error than the share of recent games played |
| [College player rating](./college-blended-rating.md) | `load_ncaa_mbb_blended_rating`, `load_ncaa_wbb_blended_rating` | Better than the box score or on-court results alone, by a little |
| [Minor-league hockey expected goals](./minor-league-hockey-xg.md) | `ahl_shot_value` and three more | Better than distance and angle in all four leagues |
| [NHL player projections](../../architecture/nhl-player-projections.md) | `nhl_player_projection` | Better than last season's rate at every rate projected |
| [Soccer team expected goals](../../architecture/soccer-team-xg.md) | `soccer_team_xg` | A count of shots, close enough to use over several matches |

The [Model lineage](../../architecture/model-lineage.md) page lists the script behind each bundled model and constant,
or says so where the script is lost.

## How to read the numbers

- **Held-out season.** Games the model was not fitted on. Every score here comes from held-out games unless a page
  says otherwise.
- **Brier score.** The average squared gap between a probability and what happened (1 or 0). Lower is better, and always
  saying 50% scores 0.25.
- **Log loss.** The same idea, but a confident miss costs far more. Lower is better, and always saying 50% scores 0.693.
- **Calibration slope.** 1 means the probabilities are as spread out as they should be. Below 1 they are too
  confident, above 1 too cautious.
- **95% range.** Where the difference would likely land if the games had fallen differently. The plays of one game rise and
  fall together, so it is worked out from whole games or whole seasons, never from single plays. Most pages draw those
  again at random. The possession value page uses the spread of the per-game differences. When the range includes zero,
  these games can't say which model is better. The pages call that a tie, which doesn't prove the two are equal. The MLB
  page uses 80% ranges.

Seasons are named by the year they end, so 2026 is 2025-26. A WNBA or MLB season is its calendar year.
