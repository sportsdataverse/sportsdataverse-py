- **CFB models:** a guard test (and a nightly `check --live` step) fails when a `cfb_model_artifacts` card,
  gate record or booster disagrees with the bundled CFB models; `tools/cfb_release_cards.py` re-pins
  and re-uploads the cards from the bundle as the last step of a CFB model publish. (#0000)
