- **CFB models:** `tools/cfb_release_cards.py upload` refuses a card whose shape (keys, array dimensions, value
  types) differs from the release's, failing closed, unless `--allow-card-shape-change` names the card and the
  cfbfastR version that reads it; `check` and `snapshot` report shape changes too. (#1676)
