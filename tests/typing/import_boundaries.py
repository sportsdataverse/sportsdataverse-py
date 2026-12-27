"""Run with mypy --follow-imports=silent, separately from the curated path list.

These expressions are never executed. The assertions reject Any, including
a skipped import on either side of an otherwise valid call.
"""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pandas as pd
    import polars as pl
    from typing_extensions import assert_type

    import sportsdataverse as sdv
    from sportsdataverse import espn_daily_snapshots as daily
    from sportsdataverse import mlb, nba, nfl
    from sportsdataverse._codegen_runtime import (
        _as_pandas,
        _empty_from_schema,
        _follow_links,
        _json_data,
        _json_text,
        _pandas_ids,
        _str_or_null,
    )
    from sportsdataverse._common_espn_parsers import parse_items, parse_scoreboard, parse_teams
    from sportsdataverse.hockeytech._parsers import (
        _frame,
        parse_game_info,
        parse_player_game_log,
        parse_player_info,
        parse_player_stats,
        parse_roster,
        parse_schedule,
        parse_standings,
        parse_transactions,
    )
    from sportsdataverse.hockeytech._parsers import (
        parse_teams as parse_hockey_teams,
    )
    from sportsdataverse.mbb.torvik_timemachine import _read_bundle
    from sportsdataverse.nba.nba_bpm import nba_bpm
    from sportsdataverse.nfl.nfl_field_position import load_nfl_fp_curve
    from sportsdataverse.odds.market_join import join_espn_kalshi, join_espn_polymarket
    from sportsdataverse.wnba.wnba_game_predict import wnba_expected_possessions, wnba_predict_games
    from sportsdataverse.wnba.wnba_playoff_series import wnba_playoff_series

    def check_daily_snapshots(flag: bool) -> None:
        assert_type(daily._frame([], {}, False), pl.DataFrame)
        assert_type(daily._frame([], {}, return_as_pandas=True), pd.DataFrame)
        assert_type(daily._frame([], {}, return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(daily.parse_transactions_snapshot(None, league="nba"), pl.DataFrame)
        assert_type(daily.parse_transactions_snapshot(None, league="nba", return_as_pandas=True), pd.DataFrame)
        assert_type(
            daily.parse_transactions_snapshot(None, league="nba", return_as_pandas=flag), pl.DataFrame | pd.DataFrame
        )
        assert_type(daily.parse_coaches_snapshot(None, league="nba"), pl.DataFrame)
        assert_type(daily.parse_coaches_snapshot(None, league="nba", return_as_pandas=True), pd.DataFrame)
        assert_type(
            daily.parse_coaches_snapshot(None, league="nba", return_as_pandas=flag), pl.DataFrame | pd.DataFrame
        )
        assert_type(daily.parse_futures_snapshot(None, league="nba"), pl.DataFrame)
        assert_type(daily.parse_futures_snapshot(None, league="nba", return_as_pandas=True), pd.DataFrame)
        assert_type(
            daily.parse_futures_snapshot(None, league="nba", return_as_pandas=flag), pl.DataFrame | pd.DataFrame
        )
        assert_type(daily.parse_event_odds_snapshot(None, league="nba"), pl.DataFrame)
        assert_type(daily.parse_event_odds_snapshot(None, league="nba", return_as_pandas=True), pd.DataFrame)
        assert_type(
            daily.parse_event_odds_snapshot(None, league="nba", return_as_pandas=flag), pl.DataFrame | pd.DataFrame
        )
        assert_type(sdv.espn_transactions_snapshot("nba"), pl.DataFrame)
        assert_type(sdv.espn_transactions_snapshot("nba", return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.espn_transactions_snapshot("nba", return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.espn_coaches_snapshot("nba"), pl.DataFrame)
        assert_type(sdv.espn_coaches_snapshot("nba", return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.espn_coaches_snapshot("nba", return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.espn_futures_snapshot("nba"), pl.DataFrame)
        assert_type(sdv.espn_futures_snapshot("nba", return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.espn_futures_snapshot("nba", return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.espn_event_odds_snapshot("nba"), pl.DataFrame)
        assert_type(sdv.espn_event_odds_snapshot("nba", return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.espn_event_odds_snapshot("nba", return_as_pandas=flag), pl.DataFrame | pd.DataFrame)

    def check_wnba_bindings(frame: pl.DataFrame) -> None:
        assert_type(wnba_expected_possessions(78.0, 79.0), float)
        assert_type(wnba_predict_games(frame, frame), pl.DataFrame)
        assert_type(wnba_predict_games(frame, frame, return_as_pandas=True), pd.DataFrame)
        assert_type(wnba_playoff_series(2025), pl.DataFrame | pd.DataFrame)

    assert_type(_read_bundle(b"", "https://example.org"), pl.DataFrame)
    assert_type(load_nfl_fp_curve(), pl.DataFrame)

    def check_frame_selection(as_pandas: bool) -> None:
        assert_type(sdv.load_nfl_receiving(2026), pl.DataFrame)
        assert_type(nfl.load_nfl_receiving(2026, True), pd.DataFrame)
        assert_type(sdv.load_nfl_receiving(2026, as_pandas), pl.DataFrame | pd.DataFrame)
        assert_type(nfl.load_nfl_adv_rushing(2026, False), pl.DataFrame)
        assert_type(sdv.load_nfl_adv_rushing(2026, return_as_pandas=True), pd.DataFrame)
        assert_type(nfl.load_nfl_adv_rushing(2026, as_pandas), pl.DataFrame | pd.DataFrame)

    def check_runtime_frames(frame: pl.DataFrame, flag: bool, value: object) -> None:
        assert_type(_str_or_null(value), str | None)
        assert_type(_as_pandas(frame), pd.DataFrame)
        assert_type(_pandas_ids(frame), pd.DataFrame)
        assert_type(_pandas_ids(frame, out=_as_pandas(frame)), pd.DataFrame)
        assert_type(_empty_from_schema("season_futures"), pl.DataFrame)
        assert_type(_empty_from_schema("season_futures", False, arrow=True), pl.DataFrame)
        assert_type(_empty_from_schema("season_futures", True), pd.DataFrame)
        assert_type(_empty_from_schema("season_futures", return_as_pandas=True, arrow=True), pd.DataFrame)
        assert_type(_empty_from_schema("season_futures", flag), pl.DataFrame | pd.DataFrame)

    def check_parser_frames(frame: pl.DataFrame, flag: bool) -> None:
        assert_type(parse_items({}), pl.DataFrame)
        assert_type(parse_items({}, True, documented_table="items"), pd.DataFrame)
        assert_type(parse_teams({}, documented_table="teams"), pl.DataFrame)
        assert_type(parse_teams({}, True, documented_table="teams"), pd.DataFrame)
        assert_type(parse_teams({}, flag, documented_table="teams"), pl.DataFrame | pd.DataFrame)
        assert_type(parse_scoreboard({}), pl.DataFrame)
        assert_type(parse_scoreboard({}, return_as_pandas=True), pd.DataFrame)
        assert_type(parse_scoreboard({}, flag), pl.DataFrame | pd.DataFrame)
        assert_type(nba_bpm(frame, frame, frame), pl.DataFrame)
        assert_type(nba_bpm(frame, frame, frame, return_as_pandas=True), pd.DataFrame)
        assert_type(nba_bpm(frame, frame, frame, return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(join_espn_kalshi(frame, frame, "nba"), pl.DataFrame)
        assert_type(join_espn_kalshi(frame, frame, "nba", return_as_pandas=True), pd.DataFrame)
        assert_type(join_espn_polymarket(frame, frame, "nba"), pl.DataFrame)
        assert_type(join_espn_polymarket(frame, frame, "nba", return_as_pandas=True), pd.DataFrame)

    def check_hockey_season_tables(payload: object, flag: bool) -> None:
        assert_type(parse_schedule(payload), pl.DataFrame)
        assert_type(parse_schedule(payload, True), pd.DataFrame)
        assert_type(parse_schedule(payload, flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_game_info(164), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_game_info(164, return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl_game_info(164, return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_leaders(), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_leaders(return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl_leaders(return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_pbp(164), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_pbp(164, return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl_pbp(164, return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_player_info(1), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_player_info(1, return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl_player_info(1, return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_player_search("Poulin"), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_player_search("Poulin", return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl_player_search("Poulin", return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_playoff_bracket(), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_playoff_bracket(return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl_playoff_bracket(return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_scorebar(), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_scorebar(return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl_scorebar(return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_season_id(), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_season_id(return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl_season_id(return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_stats(), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_stats(return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl_stats(return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_streaks(), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_streaks(return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl_streaks(return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_schedule(2025), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_schedule(2025, None, True), pd.DataFrame)
        assert_type(sdv.pwhl_schedule(return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl.pwhl_schedule(return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(parse_standings(payload), pl.DataFrame)
        assert_type(parse_standings(payload, True), pd.DataFrame)
        assert_type(parse_standings(payload, flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_standings(2025), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_standings(2025, None, True), pd.DataFrame)
        assert_type(sdv.pwhl_standings(return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl.pwhl_standings(return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(parse_hockey_teams(payload), pl.DataFrame)
        assert_type(parse_hockey_teams(payload, True), pd.DataFrame)
        assert_type(parse_hockey_teams(payload, flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_teams(2025), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_teams(2025, None, True), pd.DataFrame)
        assert_type(sdv.pwhl_teams(return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl.pwhl_teams(return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(parse_roster(payload), pl.DataFrame)
        assert_type(parse_roster(payload, True), pd.DataFrame)
        assert_type(parse_roster(payload, flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_team_roster(1, 2025), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_team_roster(1, 2025, None, True), pd.DataFrame)
        assert_type(sdv.pwhl_team_roster(1, return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl.pwhl_team_roster(1, return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(parse_schedule(payload, True, season_id=8), pd.DataFrame)

    def check_transport_shapes(payload: object, text: str, url: str) -> None:
        assert_type(_json_data(url, 200, payload), dict[str, object] | list[object] | str)
        raw = _json_text(url, 200, text)
        assert_type(raw, dict[str, object] | list[object] | str)
        assert_type(_follow_links(raw), dict[str, object] | list[object] | str)

    def check_hockey_tables(payload: object, flag: bool) -> None:
        assert_type(_frame([], {}, False), pl.DataFrame)
        assert_type(_frame([], {}, True), pd.DataFrame)
        assert_type(_frame([], {}, flag), pl.DataFrame | pd.DataFrame)
        assert_type(parse_game_info(payload), pl.DataFrame)
        assert_type(parse_game_info(payload, True), pd.DataFrame)
        assert_type(parse_game_info(payload, flag), pl.DataFrame | pd.DataFrame)
        assert_type(parse_player_info(payload), pl.DataFrame)
        assert_type(parse_player_info(payload, True), pd.DataFrame)
        assert_type(parse_player_info(payload, flag), pl.DataFrame | pd.DataFrame)
        assert_type(parse_player_stats(payload), pl.DataFrame)
        assert_type(parse_player_stats(payload, True), pd.DataFrame)
        assert_type(parse_player_stats(payload, flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_player_stats(27), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_player_stats(27, True), pd.DataFrame)
        assert_type(sdv.pwhl_player_stats(27, return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(parse_transactions(payload, flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_transactions(), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_transactions(return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.pwhl_transactions(flag), pl.DataFrame | pd.DataFrame)
        assert_type(parse_player_game_log(payload), pl.DataFrame)
        assert_type(parse_player_game_log(payload, return_as_pandas=True), pd.DataFrame)
        assert_type(parse_player_game_log(payload, flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.pwhl_player_game_log(27), pl.DataFrame)
        assert_type(sdv.pwhl.pwhl_player_game_log(27, False), pl.DataFrame)
        assert_type(sdv.pwhl_player_game_log(27, True), pd.DataFrame)
        assert_type(sdv.pwhl.pwhl_player_game_log(27, return_as_pandas=flag), pl.DataFrame | pd.DataFrame)

    def check_basketball_exports(payload: object) -> None:
        assert_type(sdv.parse_cibacopa_games(payload), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.parse_plk_games(payload), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.parse_hunbasket_stages(payload), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.parse_proa_game(payload), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.parse_lnp_schedule(payload), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.parse_laliganacional_schedule(payload), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.parse_kls_schedule(payload), pl.DataFrame | pd.DataFrame)

    def check_league_imports(flag: bool) -> None:
        assert_type(nba.load_nba_stats_leaguedash("player", 2025), pl.DataFrame)
        assert_type(sdv.load_nba_stats_leaguedash("player", [2025], True), pd.DataFrame)
        assert_type(sdv.load_nba_stats_leaguedash("player", 2025, flag), pl.DataFrame | pd.DataFrame)
        assert_type(mlb.espn_mlb_player_stats(32801, 2025), pl.DataFrame)
        assert_type(sdv.espn_mlb_player_stats(32801, 2025, return_as_pandas=True), pd.DataFrame)
        assert_type(mlb.espn_mlb_player_stats(32801, 2025, return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(parse_items({}, flag, documented_table="items"), pl.DataFrame | pd.DataFrame)
        # Strict unused-ignore checking fails if the parser acquires an arbitrary keyword escape hatch.
        parse_items({}, unsupported=True)  # type: ignore[call-overload]

    def check_hockeytech_leagues(flag: bool) -> None:
        from sportsdataverse.hockey import ahl, echl, ohl, qmjhl

        assert_type(ahl.ahl_season_id(), pl.DataFrame)
        assert_type(echl.echl_season_id(True), pd.DataFrame)
        assert_type(ohl.ohl_season_id(return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(qmjhl.qmjhl_standings(season_id=211, return_as_pandas=True), pd.DataFrame)
        assert_type(sdv.ahl_standings(2026, None, True), pd.DataFrame)
        assert_type(sdv.echl_standings(2026), pl.DataFrame)
        assert_type(sdv.ohl_standings(season=2026, return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.qmjhl_season_id(return_as_pandas=False), pl.DataFrame)
        assert_type(ahl.ahl_schedule(season_id=90), pl.DataFrame)
        assert_type(echl.echl_leaders(2026, None, True), pd.DataFrame)
        assert_type(ohl.ohl_teams(return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(sdv.qmjhl_team_roster(1, return_as_pandas=True), pd.DataFrame)
        assert_type(ohl.ohl_team_roster(1, None, 83, True), pd.DataFrame)
        assert_type(sdv.ahl_player_stats(player_id=12), pl.DataFrame)
        assert_type(ohl.ohl_pbp(game_id=28455, return_as_pandas=flag), pl.DataFrame | pd.DataFrame)
        assert_type(echl.echl_game_shifts(24823), pl.DataFrame)
        assert_type(sdv.ahl_player_toi(1028197, True), pd.DataFrame)
        assert_type(sdv.qmjhl_game_corsi(31944, return_as_pandas=False), pl.DataFrame)
        assert_type(sdv.most_recent_ohl_season(), int)
        assert_type(ohl.ohl_shot_value(ohl.ohl_pbp(28455), return_as_pandas=True), pd.DataFrame)
        assert_type(ohl.ohl_shot_value(ohl.ohl_pbp(28455, True)), pl.DataFrame)
