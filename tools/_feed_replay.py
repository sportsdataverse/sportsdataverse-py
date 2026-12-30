"""Additional real captures for the PR diff. Resolve all library code after checkout isolation."""

from __future__ import annotations

import json
import sys
from collections.abc import Callable, Iterator
from copy import deepcopy
from inspect import signature
from pathlib import Path
from typing import Any
from unittest.mock import patch

import polars as pl

_ESPN = "sportsdataverse._common_espn_parsers"
_READERS = "sportsdataverse.nba.nba_espn_ext"
_HOCKEY = "tests/fixtures/hockeytech"
HOCKEY_INPUTS = (f"{_HOCKEY}/pwhl_game_summary_42.json", f"{_HOCKEY}/pwhl_gameshifts_42.json")
# ESPN ids from the vendored game crosswalk used by the NCAA adapter contract.
_CONTESTS = {"6386315": ("401767513", "2449", "2754"), "6386337": ("401762505", "2226", "202")}
_NCAA_GAMES = (
    "final_fcs_6386315",
    "truncated_6386315",
    "final_fbs_6386337",
    "truncated_6386337",
    "truncated_early_6386337",
)
_MODES = ("polars", "pandas")
_GENERATED = {
    "generated.news": ("espn_nba_news", "parse_news", "news_nba.json", {}),
    "generated.plays": ("espn_nba_game_plays", "parse_event_plays", "event_plays_nba.json", {"event_id": "401584793"}),
}
_FOX = "sportsdataverse.cfb.cfb_fox_ext"
# The roster, log and unindexed odds captures are shared NFL Bifrost tables.
# Exercise the CFB readers with the team argument from test_cfb_fox_ext.
_FOX_TABLES = {
    "cfb.fox_roster": ("fox_cfb_team_roster", "tests/fixtures/fox_api/team_roster.json", "11"),
    "cfb.fox_gamelog": ("fox_cfb_team_gamelog", "tests/fixtures/fox_api/team_gamelog.json", "11"),
    "cfb.fox_boxscore": ("fox_cfb_boxscore", "tests/cfb/fixtures/fox_cfb_event_41616_data.json", "41616"),
    "cfb.fox_odds": ("fox_cfb_odds", "tests/fixtures/fox_api/event_odds.json", "11195"),
}
_NHL = "tests/fixtures/nhl_player_impact"
_NHL_INPUTS = (
    f"{_NHL}/shifts_sample.parquet",
    *(f"{_NHL}/xg_models/xg_model_{suffix}.json" for suffix in ("5v5", "st", "meta")),
)
PANELS = {
    **{label: (_FOX, attr, (path,)) for label, (attr, path, _) in _FOX_TABLES.items()},
    "mbb.ncaa_lineups": (
        "sportsdataverse.mbb.mbb_ncaa_game_pbp",
        "parse_ncaa_bb_game_pbp",
        tuple(
            f"tests/fixtures/ncaa/bigballr/html/pbp_{game}.html"
            for game in ("6470186", "6479639", "6479592", "1613299")
        ),
    ),
    "nhl.stints": ("sportsdataverse.nhl.nhl_rapm", "build_stints", (f"{_NHL}/pbp_sample.parquet",)),
}
_ADAPTERS = {
    **PANELS,
    "cfb.fox_summary": (
        "sportsdataverse.cfb.cfb_pbp_fox",
        "fox_to_espn_summary",
        ("tests/cfb/fixtures/fox_cfb_event_41616_data.json", "tests/cfb/fixtures/fox/fox_cfb_401856679.json"),
    ),
    "cfb.ncaa_summary": (
        "sportsdataverse.cfb.ncaa_pbp.to_espn_summary",
        "_ncaa_to_espn_summary",
        tuple(f"tests/cfb/ncaa_pbp/fixtures/{name}.json.gz" for name in _NCAA_GAMES),
    ),
    "hockeytech.events": (
        "sportsdataverse.hockeytech._parsers",
        "parse_pbp",
        (
            f"{_HOCKEY}/pwhl_pbp_42.json",
            f"{_HOCKEY}/pwhl_pbp_42_live.json",
            "tests/fixtures/hockeytech/ohl_pbp_27225.json",
        ),
    ),
    "espn.event_eras": (
        _ESPN,
        "parse_event_plays",
        ("tests/fixtures/espn/australian_football/event_plays_by_era.json",),
    ),
}
INVOKES = set(_ADAPTERS) | set(_GENERATED)


def secondary(case: dict[str, str]) -> tuple[str, ...]:
    if case.get("invoke") == "nhl.stints":
        return _NHL_INPUTS
    if case.get("invoke") == "hockeytech.events" and "pwhl" in case["fixture"]:
        return HOCKEY_INPUTS
    return ()


# These native endpoints use shared or prefixed returns schemas. The
# schema sweep pairs a schema filename with the endpoint of the same name,
# so it cannot discover their captures. Keep route-specific inputs even
# where several routes share a parser.
_RDB = {
    "teams": "teams_football",
    "institution_rankings": "institution_rankings_fb_2026",
    "recruits": "recruits_fb_2026",
    "transfers": "transfers_fb_2026",
    "coaches": "coaches_fb_2026",
    "transfer_portal_player_feed": "transfer_portal_player_feed_fb_2026",
    "composite_team_ranking_feed": "composite_team_ranking_feed_fb_2026",
    "transfer_portal_team_feed": "transfer_portal_only_team_feed_fb_2026",
    "target_predictions": "current_target_predictions_fb_2026",
    "sport_years": "sports_year_fb",
    "tags_autocomplete": "tags_autocomplete",
    "positions": "positions_fb_2026",
}
_TENNIS = {
    "tennis_matches_by_date": ("matches_by_date_20260701",),
    "tennis_tournament": ("tournament_wimbledon_2012", "tournament_wimbledon_2026"),
    "tennis_tournaments_by_date": ("tournaments_by_date_20260701", "tournaments_by_date_20261014"),
}


# Match only successful responses to their original routes. In particular,
# CBS auth refusals and unknown-game warnings must never satisfy coverage.
_READER_CAPTURES = (
    ("bart_wbb.ratings", "torvik/ncaaw_2025_team_results_head.csv"),
    ("cbs_napi.endpoint_registry", "cbs/endpoint_registry.json"),
    ("cbs_napi.game", "reader_replay/cbs_game_50027666.json"),
    ("cbs_napi.game_scoring_plays", "cbs/game_scoring_plays_ncaaf.json"),
    ("cbs_napi.game_scoring_scoreboard", "reader_replay/cbs_scoreboard_50027666.json"),
    ("ha.games", "ha/api__all-time-games-stats@2026-unplayed.json"),
    ("ha.games", "ha/full/all-time-games-stats__2026__played.json"),
    ("ha.standings", "ha/api__league-standings-all-time.json"),
    ("ha.standings", "ha/api__league-standings-all-time@2005.json"),
    ("nwsl_api.matchdays", "reader_replay/matchdays.json"),
    ("nwsl_api.stages", "reader_replay/stages.json"),
    ("nwsl_api.standings", "reader_replay/standings_overall.json"),
    ("on3.coaches_profile", "reader_replay/coaches_134971_profile.json"),
    ("on3.commits_organizations_latest_commits", "reader_replay/commits_organizations_1867_latest-commits.json"),
    ("on3.commits_organizations_org_key", "reader_replay/commits_organizations_1867.json"),
    ("on3.player_organizations", "reader_replay/player_89617_organizations.json"),
    ("on3.player_team_targets", "reader_replay/player_89617_team-targets.json"),
    ("on3.player_visit_center", "reader_replay/player_89617_visit-center.json"),
    ("del_esports.pbp", "del_esports/full/matches__match_id__period-events.json"),
    ("eihl_esports.pbp", "eihl_esports/matches__match_id__period-events.json"),
    ("icehl_esports.pbp", "icehl_esports/matches__match_id__period-events.json"),
    ("on3.draft_organization_rank", "reader_replay/draft-organization-rank_1_2025.json"),
    ("on3.draft_pick_organization_rank", "reader_replay/draft-pick-organization-rank_1_2025.json"),
    ("on3.draft_pick_organization_rank", "reader_replay/draft-pick-organization-rank_2_2025.json"),
    ("on3.draft_pick_organization_rank", "reader_replay/draft-pick-organization-rank_3_2025.json"),
    ("on3.draft_pick_organization_rank", "reader_replay/draft-pick-organization-rank_4_2025.json"),
    ("on3.draft_pick_organization_rank", "reader_replay/draft-pick-organization-rank_5_2025.json"),
    ("on3.drafts", "reader_replay/drafts_round_1_2025.json"),
    ("on3.drafts", "reader_replay/drafts_round_2_2025.json"),
    ("on3.drafts", "reader_replay/drafts_round_3_2025.json"),
    ("on3.drafts", "reader_replay/drafts_round_4_2025.json"),
    ("on3.drafts", "reader_replay/drafts_round_5_2025.json"),
    ("on3.drafts", "reader_replay/drafts_round_6_2025.json"),
    ("on3.drafts", "reader_replay/drafts_round_7_2025.json"),
    ("on3.drafts_by_stars", "reader_replay/drafts-by-stars_2025.json"),
    ("on3.drafts_by_stars_summary", "reader_replay/drafts-by-stars-summary_2025.json"),
    ("on3.drafts_players", "reader_replay/drafts_1867_players_2025.json"),
    ("on3.organizations_drafts_by_stars_summary", "reader_replay/org_1867_drafts-by-stars-summary_2025.json"),
    ("on3.filters_conferences", "reader_replay/filters_conferences.json"),
    ("on3.filters_positions", "reader_replay/filters_positions.json"),
    ("on3.filters_sports", "reader_replay/filters_sports.json"),
    ("on3.filters_teams", "reader_replay/filters_teams.json"),
    ("on3.filters_years", "reader_replay/filters_years.json"),
    ("on3.organizations_draft_class_by_year", "reader_replay/org_1867_draft-class-by-year_2025.json"),
    ("on3.organizations_draft_count_by_stars", "reader_replay/org_1867_draft-count-by-stars_2025.json"),
    ("on3.organizations_draft_count_by_year", "reader_replay/org_1867_draft-count-by-year_2025.json"),
    ("on3.organizations_drafted_players", "reader_replay/org_1867_drafted-players_2025.json"),
    ("on3.team_ranking_consensus_team_rankings", "reader_replay/team-ranking_consensus_1_2025.json"),
    ("on3.team_ranking_consensus_team_rankings", "reader_replay/team-ranking_consensus_2_2025.json"),
    ("on3.team_ranking_consensus_team_rankings", "reader_replay/team-ranking_consensus_3_2025.json"),
    ("on3.team_ranking_consensus_team_rankings", "reader_replay/team-ranking_consensus_4_2025.json"),
    ("on3.team_ranking_consensus_team_rankings", "reader_replay/team-ranking_consensus_5_2025.json"),
    ("on3.team_ranking_bluechips_team_rankings", "reader_replay/team-ranking_bluechips_1_2025.json"),
    ("on3.team_ranking_bluechips_team_rankings", "reader_replay/team-ranking_bluechips_2_2025.json"),
    ("on3.team_ranking_bluechips_team_rankings", "reader_replay/team-ranking_bluechips_3_2025.json"),
    ("on3.team_ranking_bluechips_team_rankings", "reader_replay/team-ranking_bluechips_4_2025.json"),
    ("on3.team_ranking_bluechips_team_rankings", "reader_replay/team-ranking_bluechips_5_2025.json"),
    ("on3.team_ranking_organizations_summary", "reader_replay/team-ranking_org_1867_summary_2025.json"),
    ("on3.organizations_draft_ranking_summary", "reader_replay/org_1867_draft-ranking-summary_2025.json"),
    ("on3.organizations_draft_class_by_state", "reader_replay/org_1867_draft-class-by-state_2025.json"),
    ("on3.team_ranking_team_rankings", "reader_replay/team-ranking_team_1_2025.json"),
    ("on3.team_ranking_team_rankings", "reader_replay/team-ranking_team_2_2025.json"),
    ("on3.team_ranking_team_rankings", "reader_replay/team-ranking_team_3_2025.json"),
    ("on3.team_ranking_team_rankings", "reader_replay/team-ranking_team_4_2025.json"),
    ("on3.team_ranking_team_rankings", "reader_replay/team-ranking_team_5_2025.json"),
    ("on3.nil_100", "reader_replay/nil_100_2025.json"),
    ("on3.nil_compliances_state", "reader_replay/nil_compliances_AL.json"),
    ("on3.nil_compliances_state", "reader_replay/nil_compliances_FL.json"),
    ("on3.nil_compliances_state", "reader_replay/nil_compliances_TX.json"),
    ("on3.collective_groups_key", "reader_replay/collective_group_221.json"),
    ("on3.person_sport_rankings", "reader_replay/person_sport_rankings_1_2025.json"),
    ("on3.person_sport_rankings", "reader_replay/person_sport_rankings_2_2025.json"),
    ("on3.person_primary_recruitment_evaluation", "reader_replay/person_89617_primary.json"),
    ("on3.person_primary_recruitment_evaluation", "reader_replay/person_15949_primary.json"),
    ("on3.person_recruitment_evaluations", "reader_replay/person_89617_evaluations.json"),
    ("on3.person_recruitment_evaluations", "reader_replay/person_15949_evaluations.json"),
    ("on3.players_industry_comparision_list", "reader_replay/players_industry_comparision_list.json"),
    ("on3.quotes_key", "reader_replay/quote_26.json"),
    ("on3.videos_video_key", "reader_replay/video_159962.json"),
    ("shl.next_game_day", "shl/sports-v2__next-game-day.json"),
    ("shl.stats_info", "shl/full/statistics-v2__stats-info__goalkeepers_summary__iuzqg7dqk9.json"),
    ("shl.stats_info", "shl/full/statistics-v2__stats-info__teams_result__iuzqg7dqk9.json"),
)


def native_inputs() -> Iterator[tuple[str, str]]:
    """Pair nonstandard captures with their native endpoint, independent of the parser name."""
    from tools.codegen.gen_sports247_site_pages import FIXTURE_FOR_SHORT

    for label, path in _READER_CAPTURES:
        yield label, f"tests/fixtures/{path}"
    for short, name in _RDB.items():
        yield f"sports247.{short}", f"tests/fixtures/sports247/sports247_{name}.json"
    for short, names in FIXTURE_FOR_SHORT.items():
        for name in names:
            # The empty expert_predictions file has no confirmed request.
            if name != "expert_predictions":
                yield f"sports247_site_pages.{short}", f"tests/fixtures/sports247_site_pages/{name}.json"
    for short, draws in _TENNIS.items():
        for name in draws:
            yield f"yahoo_shangrila.{short}", f"tests/fixtures/yahoo_shangrila/tennis/{name}.json"


def extra_cases(root: Path) -> Iterator[dict[str, str]]:
    """Resolve nonstandard capture names alongside supplemental probes."""
    # The registry exposes the same season coaches resource under two
    # names. The two tours live outside the standard <endpoint>_<league> layout.
    for short, files in {
        "coaches": ("season_coaches_nba.json",),
        "tourschedule": ("tennis/atp/site-v2/tourschedule.json", "tennis/wta/site-v2/tourschedule.json"),
    }.items():
        for filename in files:
            path = f"tests/fixtures/espn/{filename}"
            if (root / path).is_file():
                yield dict(parser=f"espn.{short}", module=_ESPN, registry="ENDPOINT_PARSERS", attr=short, fixture=path)
    for label, (module, attr, paths) in _ADAPTERS.items():
        for path in paths:
            if (root / path).is_file():
                yield dict(parser=label, module=module, attr=attr, fixture=path, invoke=label)
    for label, (attr, _, name, _) in _GENERATED.items():
        path = f"tests/fixtures/espn/{name}"
        if (root / path).is_file():
            yield dict(parser=label, module=_READERS, attr=attr, fixture=path, invoke=label)
    yield from _direct_espn(root)


def _direct_espn(root: Path) -> Iterator[dict[str, str]]:
    from sportsdataverse._common_espn_parsers import SUMMARY_SECTION_PARSERS

    for league in ("nba", "cfb"):
        path = f"tests/fixtures/espn/summary_{league}.json"
        if (root / path).is_file():
            for section in sorted(SUMMARY_SECTION_PARSERS):
                for mode in _MODES:
                    yield dict(
                        parser=f"espn.summary.{section}",
                        module=_ESPN,
                        registry="SUMMARY_SECTION_PARSERS",
                        attr=section,
                        fixture=path,
                        mode=mode,
                    )
    for capture in sorted((root / "tests/fixtures/league_ports").glob("*game_plays*.json")) + [
        root / "tests/fixtures/espn/event_plays_nba.json"
    ]:
        if capture.is_file():
            for mode in _MODES:
                yield dict(
                    parser="espn.direct_plays",
                    module=_ESPN,
                    attr="parse_event_plays",
                    fixture=capture.relative_to(root).as_posix(),
                    mode=mode,
                )


def _plays(summary: dict) -> pl.DataFrame:
    # Nested provider objects vary by play. Preserve arrays in wire order and
    # keep the play type independently addressable in the column report.
    drives = summary["drives"]
    groups = drives["previous"] + ([drives["current"]] if drives.get("current") else [])
    return pl.DataFrame(
        [
            {"drive_index": i, "play_index": j, "type": play["type"]["text"], "play": json.dumps(play, sort_keys=True)}
            for i, group in enumerate(groups)
            for j, play in enumerate(group["plays"])
        ]
    )


def _ncaa(parser: Callable, payload: dict, fixture: str) -> dict[str, pl.DataFrame]:
    contest = fixture.removesuffix(".json.gz").rsplit("_", 1)[1]
    event, home, away = _CONTESTS[contest]
    ids = dict(
        espn_event_id=event, season=2025, week=3, home_espn_team_id=home, away_espn_team_id=away, ncaa_game_id=contest
    )
    participants: list[dict] = []
    summary, notes = parser(payload, ids, participants=participants)
    return {
        "plays": _plays(summary),
        "participants": pl.DataFrame(participants, infer_schema_length=None),
        "notes": pl.DataFrame({"note": [json.dumps(n, sort_keys=True) for n in notes]}),
    }


def _hockey(parser: Callable, payload: dict, case: dict[str, str], root: Path) -> dict[str, Any]:
    from sportsdataverse.hockeytech import _analytics as analytics

    game = 42 if secondary(case) else 27225
    events = parser(payload, game_id=game)
    frames = {"events": events, "events_pandas": parser(payload, game_id=game, return_as_pandas=True)}
    if game == 42:
        meta, shifts = (json.loads((root / path).read_bytes()) for path in HOCKEY_INPUTS)
        enriched = analytics.enrich_pbp(events, "pwhl", game, meta_payload=meta, shifts_payload=shifts)
        frames["enriched"] = enriched
        frames["on_ice"] = analytics.corsi_fenwick_on_ice(enriched)
        frames["missing_duration"] = enriched.filter(
            (pl.col("event") == "penalty") & pl.col("penalty_length").is_null()
        )
    return frames


def _fox_variants(label: str, payload: dict) -> Iterator[tuple[str, dict]]:
    """Damage one real row at a time. Never compact or invent the surviving indices."""
    yield "complete", payload
    raw = deepcopy(payload)
    if label == "cfb.fox_odds":
        # Prices have no vendor indices. A short row cannot be aligned at all.
        raw["sixPack"]["odds"]["rows"][0]["values"].pop(1)
        yield "sparse", raw
        return
    if label == "cfb.fox_roster":
        table = raw["groups"][0]
    elif label == "cfb.fox_gamelog":
        table = raw["sectionList"][0]["tables"][0]
    else:
        table = raw["boxscore"]["boxscoreSections"][0]["boxscoreItems"][0]["boxscoreTable"]
    cells = table["rows"][0]["columns"]
    middle = len(cells) // 2
    cell = cells.pop(middle)
    yield "sparse", raw
    cells.insert(middle, cell)
    cell["index"] = cells[middle - 1]["index"]
    yield "duplicate_index", raw
    del cell["index"]
    yield "missing_index", raw


def _fox_tables(parser: Callable, payload: dict, label: str, result: dict[str, Any]) -> dict[str, Any]:
    import requests

    frames = {}
    result["native"] = {}
    for variant, raw in _fox_variants(label, payload):
        for mode in _MODES:
            section = f"{variant}_{mode}"
            with (
                patch.object(sys.modules[_FOX], "_fox_get", return_value=deepcopy(raw)) as fetch,
                patch.object(requests.Session, "send", side_effect=AssertionError("network disabled")),
            ):
                frame = parser(_FOX_TABLES[label][2], return_as_pandas=mode == "pandas")
            fetch.assert_called_once()
            result["native"][section] = [type(frame).__module__, type(frame).__name__, *map(str, frame.dtypes)]
            frames[section] = frame
    return frames


def _mbb_lineups(parser: Callable, html: str, fixture: str) -> dict[str, pl.DataFrame]:
    """Keep the inferred order before the walk and possession freeze can change it."""
    game = Path(fixture).stem.rsplit("_", 1)[1]
    module = sys.modules[parser.__module__]
    infer: Callable[..., list[str | None]] = module._infer_starters
    parameters = signature(infer)
    starters: list[dict] = []

    def record(*args: Any, **kwargs: Any) -> list:
        five = infer(*args, **kwargs)
        bound = parameters.bind(*args, **kwargs).arguments
        starters.append(
            {"game_id": game, "period": bound["period"], "team": bound["side_team"], "starters": list(five)}
        )
        return five

    frames = {}
    for mode, event in (("event", True), ("possession", False)):
        starters.clear()
        with patch.object(module, "_infer_starters", record):
            plays = parser(html, game, event_lineups=event).with_row_index("event_index", offset=1)
        frames[f"{mode}_plays"] = plays
        frames[f"{mode}_starters"] = pl.DataFrame(starters)
        # These pages identify players by name. Preserve the unresolved name or
        # empty slot at its event, without assigning a fabricated athlete ID.
        lineup = [f"{side}_{i}" for side in ("home", "away") for i in range(1, 6)]
        evidence = plays.select(
            "game_id", "event_index", "period", "clock", "event_team", "event_type", "player_1", *lineup
        )
        subs = evidence.filter(pl.col("event_type").is_in(["Enters Game", "Leaves Game"]))
        frames[f"{mode}_substitutions"] = subs
        frames[f"{mode}_first_appearances"] = evidence.filter(
            pl.col("player_1").is_not_null() & ~pl.col("player_1").is_in(list(module._TEAM_PLAYER_SENTINELS))
        ).unique(["period", "event_team", "player_1"], maintain_order=True)
        unresolved = pl.col("player_1").is_null() | pl.col("player_1").str.contains(r"\.TEAM$|\.\d+")
        frames[f"{mode}_unresolved"] = evidence.filter(
            pl.any_horizontal(pl.col(lineup).is_null())
            | (pl.col("event_type").is_in(["Enters Game", "Leaves Game"]) & unresolved)
        )
    return frames


def _nhl_stints(parser: Callable, pbp: pl.DataFrame, root: Path) -> dict[str, pl.DataFrame]:
    from sportsdataverse.nhl.nhl_xg import nhl_xg

    shifts = pl.read_parquet(root / _NHL_INPUTS[0])
    with patch.object(sys.modules[nhl_xg.__module__], "download", side_effect=AssertionError("network disabled")):
        scored = nhl_xg(pbp, model_dir=str(root / _NHL / "xg_models"))
    goal = scored.filter(pl.col("event_type") == "GOAL")["game_seconds"][0]
    return {
        "full": parser(shifts, scored),
        f"before_{goal}": parser(shifts, scored, as_of=goal),
        f"through_{goal}": parser(shifts, scored, as_of=goal + 1),
    }


def _generated(reader: Callable, payload: dict, label: str, result: dict[str, Any]) -> Any:
    import requests

    from sportsdataverse import _codegen_runtime as runtime

    _, attr, _, context = _GENERATED[label]
    module = sys.modules[reader.__module__]
    parser = getattr(module, attr)
    response = requests.Response()
    response.status_code = 200
    response._content = json.dumps(payload).encode()
    response.headers["Content-Type"] = "application/json"
    with (
        patch.object(runtime, "download", return_value=response) as transport,
        patch.object(module, attr, wraps=parser) as call,
        patch.object(requests.Session, "send", side_effect=AssertionError("network disabled")),
    ):
        frame = reader(**context, return_parsed=True)
    transport.assert_called_once()
    call.assert_called_once()
    result["runtime"] = {
        "reader": reader.__name__,
        "parser": f"{parser.__module__}:{parser.__qualname__}",
        "context": context,
        "url": transport.call_args.kwargs["url"],
        "params": transport.call_args.kwargs.get("params"),
    }
    return frame


def invoke(parser: Callable, payload: Any, case: dict[str, str], root: Path, result: dict[str, Any]) -> Any:
    label = case["invoke"]
    if label in _FOX_TABLES:
        return _fox_tables(parser, payload, label, result)
    if label == "mbb.ncaa_lineups":
        return _mbb_lineups(parser, payload, case["fixture"])
    if label == "nhl.stints":
        return _nhl_stints(parser, payload, root)
    if label == "cfb.fox_summary":
        return {"plays": _plays(parser(payload))}
    if label == "cfb.ncaa_summary":
        return _ncaa(parser, payload, case["fixture"])
    if label == "hockeytech.events":
        return _hockey(parser, payload, case, root)
    if label == "espn.event_eras":
        return {
            f"era_{i}_{mode}": parser(entry["payload"], return_as_pandas=mode == "pandas")
            for i, entry in enumerate(payload)
            for mode in _MODES
        }
    return _generated(parser, payload, label, result)


def supplemental(label: str) -> bool:
    return label in INVOKES or label == "espn.direct_plays" or label.startswith("espn.summary.")


def preserve_mixed_stats(frame: Any) -> Any:
    """CFB combines numeric team stats with a literal dash. Keep the type of each cell."""
    frame = frame.copy()
    for col, dtype in frame.dtypes.items():
        if str(dtype) != "object":
            continue
        frame[col] = frame[col].map(lambda v: json.dumps(v, sort_keys=True), na_action="ignore")
    return frame
