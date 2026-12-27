"""Additional real captures for the PR diff. Resolve all library code after checkout isolation."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Callable, Iterator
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
_ADAPTERS = {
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
    if case.get("invoke") == "hockeytech.events" and "pwhl" in case["fixture"]:
        return HOCKEY_INPUTS
    return ()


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
