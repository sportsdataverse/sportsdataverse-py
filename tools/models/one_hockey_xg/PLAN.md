# One expected goals model for the NHL and the PWHL, or one each? (ACC-2026-0201, item 2.4)

Written December 26, 2026, before any number below was computed.

The PWHL has about 5,000 to 7,500 shots on goal a season against the NHL's 80,000. One model for both could lend the PWHL what
the NHL knows about distance and angle, or could press the men's game onto the women's.

## Data

`nhl_pbp_full` and `pwhl_pbp`, seasons ending 2024 to 2027 (2027 to December 25), as they stood on December 26, 2026
(sha256 in `result.json`). These are the only released hockey plays with shot locations. The AHL, OHL, QMJHL and ECHL are
read from their feeds and already share one model with a mark for the league (`tools/fit_hockeytech_xg.py`), so they are not
part of this.

- Shots on goal and goals only: the PWHL's feed has no missed shots.
- Left out: shootouts, penalty shots, and goals into an empty net. (A shot on goal into an empty net is a goal, so
  that drops every such shot, not only the ones that went in.)
- Inputs both feeds record in the same way: distance, angle, position, skaters on each side, overtime, and the time and
  place of the last shot on goal, blocked shot or faceoff, its type, and whether it was the same team's. Hits and penalties are
  not used as the last event, because the PWHL's feed gives them a shot's own second mainly on goals. The score is not
  used. Shot type is not used, because the PWHL feed's types do not match the NHL's.

Added on December 26 before any score was seen (one season's models had been fitted, and only their numbers of trees
read): some periods are recorded the wrong way round, with both teams' shots in their own half. In either league, a period
whose median shot is in the shooter's own half is turned around, last events included.

So the NHL model here is weaker than our shipped one, which has more inputs. The question is only one model against two.

## Models

XGBoost, depth 4, learning rate 0.05, at least 20 units of weight in a leaf (the settings of our shared minor-league
model). The number of trees comes from five folds by game inside the fitting seasons, for each model by itself.

- **One each:** the PWHL's shots alone, the NHL's alone.
- **One for both, league marked:** all shots, with a yes or no for the PWHL.
- Reported beside them, not part of the verdict: one for both without the mark; the NHL's model on PWHL shots as it is; and the
  NHL's model as a starting point that PWHL shots then correct.

## Rule

Each season is scored by models fitted on the other three, both leagues' season left out together. The model for both
passes if, on log loss per shot with ranges from 2,000 resamples of whole games:

1. **PWHL:** it beats the PWHL's own model, range below zero; **and**
2. **NHL:** its log loss minus the NHL's own model's has a range that ends at or below 0.0002.

**2027 alone** is reported apart, from models fitted on 2024 to 2026 only: the one season no model of ours has been judged on in the
PWHL. At about 1,600 PWHL shots it is too small to decide anything. The other PWHL seasons have been used to fit or
judge a PWHL model before, never to compare one model with two.

Also reported: goals over expected goals in each league and season, and the area under the curve.
