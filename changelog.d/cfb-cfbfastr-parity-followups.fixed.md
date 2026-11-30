- **CFB:** xQBR's weighted EPA means leave out plays with no EPA, as cfbfastR does; a play with a weight
  but no EPA counted as an EPA of 0. (#1429)
- **CFB:** a two-point rush (failed or not) and a bare "Uncategorized" play are no longer `scoring_play`,
  matching cfbfastR's taxonomy; EPA and WP are unchanged. (#1429)
- **Docs:** the CFB Python <-> R table links the renamed cfbfastR loaders (`load_espn_cfb_*`). (#1429)
