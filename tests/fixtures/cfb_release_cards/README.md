<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [cfb_release_cards fixtures](#cfb_release_cards-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# cfb_release_cards fixtures

- `wp_ot_reach.card.pre_refit.json`: the `wp_ot_reach` card as sdv-py shipped it before the
  2026-12-15 drive-model refit, byte for byte `git show
  1f618145b7e:sportsdataverse/cfb/models/wp_ot_reach.card.json` (sdv-py #1448). Its
  `overtime.drive_model.coef` is 3 x 7 and its `features` 7 long; the refit card in the bundle is
  3 x 8 with a `spread_column` record. That refit card was uploaded to `cfb_model_artifacts` on
  2026-12-15 and broke every card-downloading cfbfastR on overtime games ("non-conformable
  arguments"; fixed in cfbfastR #248). `tests/test_cfb_release_cards.py` serves this card as the
  release's to prove `upload` refuses that shape change.
