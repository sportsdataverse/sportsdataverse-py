# College rating ideas fixture (women's season 2025)

`wbb_games_2025.parquet`: real 2024-25 women's games from the season's start through December 15, 2024, as
`tools/models/mbb_prediction/rating_ideas.py` `load_season("wbb", 2025, cache).eff` returns them: 3,886 (game, team) rows, 1,943 games.
Cut December 26, 2026 at sportsdataverse-py `c73b7a4b` from the published `load_wbb_schedule`, `load_wbb_team_boxscore` and
`load_wbb_player_boxscore` release assets:

```python
eff = load_season("wbb", 2025, cache).eff
eff.filter(pl.col("date") <= datetime.date(2024, 12, 15)).sort("date", "game_id", "team_id")
```

Columns: `season, date, game_id, team_id, opp_team_id, is_home, neutral_site, poss, off_eff, def_eff` (from `raw_game_efficiency`), the
points `pts, opp_pts`, and the opponent's three-point attempts and makes `opp_tpa, opp_tpm`. Ids are `Utf8`.

Used by `tests/tools/test_rating_ideas.py`.
