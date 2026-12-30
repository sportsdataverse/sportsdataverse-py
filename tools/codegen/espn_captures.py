"""ESPN capture selection shared by schema generation and offline parser replay."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal, NamedTuple

from tools.codegen import spec

ROOT = Path(__file__).resolve().parents[2]
ResultKind = Literal["dataframe", "frames"]


class SportSchemas(NamedTuple):
    sport: str
    prefix: str
    leagues: list[str]
    endpoints: dict[str, tuple[str, ResultKind]]
    module: str


CURATED_LEAGUES = ["nba", "wnba", "mbb", "wbb", "cfb", "nfl", "mlb", "nhl"]
FIXTURES = ROOT / "tests" / "fixtures" / "espn"


def league_order() -> list[str]:
    """The league prefixes whose ``<name>_<league>.json`` ESPN captures ``--schemas`` reads, in lookup order."""
    cfg = spec.load_leagues(Path(__file__).with_name("endpoints") / "leagues.yaml")
    return CURATED_LEAGUES + [lg.prefix for lg in cfg.leagues if lg.prefix not in CURATED_LEAGUES]


def capture_path(name: str, league: str, fix_dir: Path = FIXTURES) -> Path:
    """The per-league ESPN capture of endpoint or schema ``name``: ``tests/fixtures/espn/<name>_<league>.json``."""
    return fix_dir / f"{name}_{league}.json"


def sport_path(sport: str, league: str, schema_key: str) -> Path:
    """A soccer/cricket ``site-v2`` capture: ``tests/fixtures/espn/<sport>/<league>/site-v2/<schema_key>.json``."""
    return FIXTURES / sport / league / "site-v2" / f"{schema_key}.json"


# Sport-specific ESPN parsers (soccer/cricket) emit different column shapes than
# the generic cross-league parsers, so they get their own per-prefix schema files
# introspected from the nested tests/fixtures/espn/{sport}/{league}/site-v2/ captures
# (unioned across captured leagues). Column descriptions are NOT written here -- like
# every captured schema they carry name+type only and are filled at render time from
# manual_column_descriptions.yaml (keyed by the `schema:` field). See the
# returns-table-descriptions design.

SPORT_SCHEMAS = [
    SportSchemas(
        "soccer",
        "soccer",
        ["eng.1", "usa.1", "uefa.champions"],
        {
            "scoreboard": ("parse_soccer_scoreboard", "dataframe"),
            "standings": ("parse_soccer_standings", "dataframe"),
            "teams": ("parse_soccer_teams", "dataframe"),
            "team_roster": ("parse_soccer_team_roster", "dataframe"),
            "summary": ("parse_soccer_summary", "frames"),
        },
        "sportsdataverse.soccer.soccer_espn_parsers",
    ),
    SportSchemas(
        "cricket",
        "cricket",
        ["8048"],
        {
            "scoreboard": ("parse_cricket_scoreboard", "dataframe"),
            "standings": ("parse_cricket_standings", "dataframe"),
            "summary": ("parse_cricket_summary", "frames"),
        },
        "sportsdataverse.cricket.cricket_espn_parsers",
    ),
]


# returns_schema name -> (parser callable, "frames" | "dataframe").
# parse_summary returns a {section: frame} dict; the rest return one frame.
def schema_parsers() -> dict[str, tuple[Callable[..., Any], ResultKind]]:
    from sportsdataverse import _common_espn_parsers as P

    return {
        "scoreboard": (P.parse_scoreboard, "dataframe"),
        "teams": (P.parse_teams, "dataframe"),
        "team_roster": (P.parse_team_roster, "dataframe"),
        "standings": (P.parse_standings, "dataframe"),
        "leaders": (P.parse_leaders, "dataframe"),
        "summary": (P.parse_summary, "frames"),
        # deeper-tree endpoints (stable per-parser shapes; captured fixtures)
        "team_schedule": (P.parse_team_schedule, "dataframe"),
        "news": (P.parse_news, "dataframe"),
        "injuries": (P.parse_injuries, "dataframe"),
        # stat columns named from each sport's `names` / NFL-only `needs`: one schema per captured league
        "athlete_stats": (P.parse_athlete_stats, "dataframe"),
        "season_draft": (P.parse_draft, "dataframe"),
        # optional injury keys differ by league (NFL/MLB add details_detail, MLB has no comments): one per capture
        "athlete_injuries": (P.parse_items, "dataframe"),
    }
