"""sportsdataverse-py -- tidy sports data loaders for football, basketball, and hockey.

Python companion to the SportsDataverse R package family, providing
clean access to play-by-play, box score, schedule, roster, and
reference data across CFB, MBB / WBB, NBA / WNBA, NFL, and NHL. Each
sport gets its own submodule with consistent ``espn_<sport>_*`` and
``load_<sport>_*`` entry points so loaders look the same across leagues.

Example:
    Pull a representative slice from each sport submodule::

        import sportsdataverse as sdv

        cfb_pbp = sdv.cfb.espn_cfb_pbp(game_id=401628334)
        nba_schedule = sdv.nba.espn_nba_schedule(season=2024)
        wnba_pbp = sdv.wnba.espn_wnba_pbp(game_id=401620238)  # the release play-by-play frame
        nfl_pbp = sdv.nfl.load_nfl_pbp(seasons=[2024])

    The ESPN-fronted wrappers (``espn_*``) hit the live ESPN API on every
    call; the bulk loaders (``load_*``) read pre-built parquet from the
    sportsdataverse-data and nflverse-data release buckets.

See Also:
    * `SportsDataverse (R)`_ -- the companion R package family
      (``cfbfastR``, ``hoopR``, ``wehoop``, ``fastRhockey``, ``hockeyR``,
      ``baseballr``, ``recruitR``, ...) that this package mirrors.
    * `nflverse`_ -- upstream parquet release source for the NFL
      submodule.
    * `nflreadpy`_ -- alternative Python NFL loader; the
      ``sportsdataverse.nfl`` API is intentionally compatible-shaped so
      callers can swap loaders with minimal churn.

.. _SportsDataverse (R): https://www.sportsdataverse.org
.. _nflverse: https://nflverse.nflverse.com
.. _nflreadpy: https://github.com/nflverse/nflreadpy
"""

from __future__ import annotations

from sportsdataverse._xgb import apply_thread_env as _apply_thread_env

_apply_thread_env()

import importlib as _importlib
import logging as _logging
from collections.abc import Sequence as _Sequence
from contextlib import suppress as _suppress
from importlib.machinery import ModuleSpec as _ModuleSpec
from typing import TYPE_CHECKING as _TYPE_CHECKING
from typing import Any as _Any

import polars as _pl

# polars 2.0 loads an Arrow extension type it does not know as an Extension
# column, which no str op, comparison or cast accepts. R's arrow writes classed
# vectors (glue strings, such as the NHL and PWHL schedules' game_json_url) as
# arrow.r.vctrs; read them as their storage type, as polars 1.x does.
if hasattr(_pl, "register_extension_type"):  # polars >= 1.36; older has no Extension dtype
    # A previous import may already have registered this type. Polars versions
    # differ in whether duplicate registration raises ValueError or ComputeError.
    with _suppress(ValueError, _pl.exceptions.ComputeError):
        _pl.register_extension_type("arrow.r.vctrs", as_storage=True)

# Library logging convention (PEP 282): attach a NullHandler at the package
# root so merely importing sportsdataverse never emits log output unless the
# host application configures logging. Modules obtain their logger via
# ``logging.getLogger(__name__)`` and use it (notably) to make best-effort /
# graceful-degradation paths observable instead of silently swallowing errors.
_logging.getLogger("sportsdataverse").addHandler(_logging.NullHandler())

# isort: off
# IMPORT ORDER IS LOAD-BEARING — do not let isort/ruff re-sort this block.
# League wildcards MUST run before the top-level QoL imports because:
#   * sportsdataverse.nfl re-exports its submodule ``cache`` into the parent
#     namespace via ``from . import *``, shadowing the top-level
#     ``sportsdataverse.cache`` module we add below.
#   * Likewise ``find`` / ``discover`` could collide with league submodules.
# After the wildcards run we re-bind the package attributes to point at our
# top-level modules, then star-import their public names. The trailing
# fully qualified imports ensure ``sportsdataverse.cache`` /
# ``.find`` / ``.discover`` resolve to the QoL modules in dotted access.
# Python keeps the last binding from the ordered exports below. Mypy keeps
# the first definition when assignments conflict. Declare each winning type
# first for the checker only. tests/contracts/test_root_exports.py checks these
# against the runtime owners and inventories the collisions on ignored lines.
if _TYPE_CHECKING:
    from datetime import datetime
    from sportsdataverse.cache import clear_cache
    from sportsdataverse.nfl import (
        calculate_completion_probability,
        calculate_epa,
        calculate_expected_points,
        calculate_win_probability,
        calculate_wpa,
        calculate_xpass,
        efficiency_ratings,
        fei_ratings,
        special_teams_ratings,
    )

    # The dynamic PWHL export list hides these readers from mypy's root lookup.
    from sportsdataverse.pwhl import (
        pwhl_game_info as pwhl_game_info,
        pwhl_leaders as pwhl_leaders,
        pwhl_pbp as pwhl_pbp,
        pwhl_player_game_log as pwhl_player_game_log,
        pwhl_player_info as pwhl_player_info,
        pwhl_player_search as pwhl_player_search,
        pwhl_player_stats as pwhl_player_stats,
        pwhl_playoff_bracket as pwhl_playoff_bracket,
        pwhl_schedule as pwhl_schedule,
        pwhl_scorebar as pwhl_scorebar,
        pwhl_season_id as pwhl_season_id,
        pwhl_standings as pwhl_standings,
        pwhl_stats as pwhl_stats,
        pwhl_streaks as pwhl_streaks,
        pwhl_team_roster as pwhl_team_roster,
        pwhl_teams as pwhl_teams,
        pwhl_transactions as pwhl_transactions,
    )
    from sportsdataverse.wbb import (
        LEAGUE_CONSTANTS,
        LeagueConstants,
        adjust_efficiency,
        as_of_ratings_split,
        get_config,
        get_constants,
        predict_margin,
        predict_total,
        reset_config,
        update_config,
        win_prob_from_margin,
    )
    from sportsdataverse.wnba import score_shot_xpoints, shooter_talent

from sportsdataverse.cfb import *  # type: ignore[assignment]
from sportsdataverse.mbb import *
from sportsdataverse.mlb import *  # type: ignore[assignment]
from sportsdataverse.nba import *  # type: ignore[assignment]
from sportsdataverse.nfl import *  # type: ignore[assignment]
from sportsdataverse.nhl import *  # type: ignore[assignment]
from sportsdataverse.pwhl import *  # type: ignore[assignment]
from sportsdataverse.wbb import *  # type: ignore[assignment]
from sportsdataverse.wnba import *
from sportsdataverse.nbagl import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.nbl import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.fiba import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.olympics_mbk import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.olympics_wbk import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.nbasl_lv import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.nbasl_ut import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.nbasl_ca import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.nbasl_sac import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.nbasl_orl import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.nbasl_gs import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.ahl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.ohl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.qmjhl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.whl import *  # noqa: F401,F403,E402
from sportsdataverse.odds import *  # noqa: F401,F403,E402
from sportsdataverse.f1 import (  # noqa: F401,E402
    f1_circuits,
    f1_constructor_standings,
    f1_constructors,
    f1_driver,
    f1_driver_standings,
    f1_drivers,
    f1_laps_page,
    f1_pitstops,
    f1_qualifying,
    f1_race,
    f1_results,
    f1_schedule,
    f1_seasons,
    f1_sprint,
    f1_status,
    f1_laps,
    f1_season_results,
    parse_f1_mrdata,
)
from sportsdataverse.f1.openf1 import *
from sportsdataverse.f1.openf1_parsers import *

# --- ESPN additional leagues — sport param-families stay top-level; minor/alias
#     leagues are nested under sport-group packages (0.0.65+). ---
from sportsdataverse.soccer import *  # noqa: F401,F403,E402
from sportsdataverse.providers.cbs import *  # noqa: F401,F403,E402
from sportsdataverse.providers.yahoo import *  # noqa: F401,F403,E402
from sportsdataverse.providers.fox import *  # noqa: F401,F403,E402
from sportsdataverse.pff import *  # noqa: F401,F403,E402
from sportsdataverse.cricket import *  # noqa: F401,F403,E402
from sportsdataverse.lacrosse import *  # noqa: F401,F403,E402
from sportsdataverse.golf import *  # noqa: F401,F403,E402
from sportsdataverse.tennis import *
from sportsdataverse.racing import *
from sportsdataverse.mma import *
from sportsdataverse.boxing import *
from sportsdataverse.sumo import *
from sportsdataverse.ultimate import *
from sportsdataverse.aquatics import *
from sportsdataverse.rugby import *
from sportsdataverse.rugby_league import *
from sportsdataverse.australian_football import *
from sportsdataverse.volleyball import *
from sportsdataverse.field_hockey import *
from sportsdataverse.water_polo import *
from sportsdataverse.football.ufl import *  # noqa: F401,F403,E402
from sportsdataverse.football.xfl import *  # noqa: F401,F403,E402
from sportsdataverse.football.cfl import *  # noqa: F401,F403,E402

# Soccer sub-leagues, star-imported the same way the football ones are directly
# above. `from sportsdataverse.soccer import *` only re-exports the generic
# soccer_espn_ext wrappers plus the sub-league packages as attributes, so without
# these 12 lines `espn_mls_scoreboard` and its 1,343 siblings were reachable only
# by deep import while every other ESPN league family sat at the top level.
from sportsdataverse.soccer.bundesliga import *  # noqa: F401,F403,E402
from sportsdataverse.soccer.epl import *  # noqa: F401,F403,E402
from sportsdataverse.soccer.laliga import *  # noqa: F401,F403,E402
from sportsdataverse.soccer.ligamx import *  # noqa: F401,F403,E402
from sportsdataverse.soccer.ligue1 import *  # noqa: F401,F403,E402
from sportsdataverse.soccer.mls import *  # noqa: F401,F403,E402
from sportsdataverse.soccer.nwsl import *  # noqa: F401,F403,E402
from sportsdataverse.soccer.seriea import *  # noqa: F401,F403,E402
from sportsdataverse.soccer.ucl import *  # noqa: F401,F403,E402
from sportsdataverse.soccer.uel import *  # noqa: F401,F403,E402
from sportsdataverse.soccer.wc import *  # noqa: F401,F403,E402
from sportsdataverse.soccer.wwc import *  # noqa: F401,F403,E402
from sportsdataverse.baseball.college_baseball import *  # noqa: F401,F403,E402
from sportsdataverse.baseball.college_softball import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.mch import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.wch import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.echl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.sphl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.chl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.ushl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.bchl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.ajhl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.sjhl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.ojhl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.cchl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.gojhl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.mhl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.nojhl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.vijhl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.kijhl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.mjhl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.sihf import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.del_ import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.icehl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.eihl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.metal import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.elh import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.liiga import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.shl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.ha import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.nl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.magnus import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.khl import *  # noqa: F401,F403,E402
from sportsdataverse.hockey.vhl import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.fiba_hub import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.genius import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.atrium import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.nbl_au import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.feb import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.scb import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.lba import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.acb import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.ibba import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.wjbl import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.vtb import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.kbl import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.bleague import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.kzs import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.lkl import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.tbf import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.cebl import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.cibacopa import *
from sportsdataverse.basketball.plk import *
from sportsdataverse.basketball.hunbasket import *
from sportsdataverse.basketball.proa import *
from sportsdataverse.basketball.lnp import *
from sportsdataverse.basketball.laliganacional import *
from sportsdataverse.basketball.kls import *
from sportsdataverse.basketball.aba import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.easl import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.bnxt import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.tpbl import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.plg import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.cba import *  # noqa: F401,F403,E402
from sportsdataverse.basketball.dbl import *  # noqa: F401,F403,E402

# Top-level QoL helpers (0.0.51+).
#   * find_team / find_athlete / find_event — name-to-ID resolvers
#   * list_functions / function_count       — searchable function index
#   * load_field_descriptions               — what every returned column means
#   * set_cache_mode + clear_cache + cache_stats — tiered TTL response cache
from sportsdataverse.cache import (
    cache_stats,
    clear_cache,
    get_cache_mode,
    set_cache_mode,
    set_default_ttl,
)
from sportsdataverse.discover import function_count, list_functions, load_field_descriptions

# Play-by-play exactly as each source supplies it (the 16 source_*_pbp releases).
from sportsdataverse.source_pbp import load_source_pbp

# The per-game data-integrity gate (0.1.5+): one pure function every consumer --
# a release build stage, the Data API, Game on Paper -- calls on a processed game.
from sportsdataverse.validation import validate_game

# Rolling event-count windows (F3): one pure function every producer calls.
# Note: top-level sportsdataverse.rolling_windows is this FUNCTION (it shadows the old module
# alias); the module is sportsdataverse.analytics.rolling_windows -- import its constants with
# `from sportsdataverse.analytics.rolling_windows import WINDOWS`.
from sportsdataverse.analytics.rolling_windows import college_shot_events, football_events, rolling_windows, shot_events

# Metric-by-continuous-axis curves (F4): same pattern -- top-level sportsdataverse.metric_curves
# is the FUNCTION; import BUCKET_EDGES etc. from sportsdataverse.analytics.metric_curves.
from sportsdataverse.analytics.metric_curves import (
    college_shot_attempts,
    football_attempts,
    metric_curves,
    nflfastr_attempts,
    shot_attempts,
)

# Basketball team-game percentile ladders (NBA, WNBA, MBB, WBB).
from sportsdataverse.analytics.basketball_percentiles import basketball_percentiles, basketball_team_games

# Defense vs position (TFD-2d): same pattern -- top-level sportsdataverse.defense_vs_position
# is the FUNCTION; import PBP_COLUMNS etc. from sportsdataverse.analytics.defense_vs_position.
from sportsdataverse.analytics.defense_vs_position import defense_vs_position

# Chain maps: how a possession, drive, stretch, half-inning or at-bat moves from state to state.
from sportsdataverse.analytics.chain_adjust import chain_adjusted_splits
from sportsdataverse.analytics.chain_maps import (
    chain_game_check,
    chain_starts,
    chain_transitions,
    football_chain_steps,
    mlb_count_chain_steps,
    mlb_inning_chain_steps,
    nba_chain_steps,
    ncaa_basketball_chain_steps,
    nhl_chain_steps,
)

# Fantasy luck and playoff odds for a head-to-head points league on ESPN or Sleeper: top-level
# sportsdataverse.fantasy_luck is the FUNCTION; import the rest from sportsdataverse.analytics.fantasy_luck.
from sportsdataverse.analytics.fantasy_luck import (
    espn_fantasy_season,
    fantasy_luck,
    fantasy_playoff_odds,
    sleeper_fantasy_season,
)

# Paper Index deserved-win shares + season luck (CFBE-5d): ported from Game on Paper.
from sportsdataverse.analytics.paper_index import deserved_wins, paper_index_game, paper_index_games

# ESPN league-level injuries / depth-chart / transactions / coaches / futures / event-odds snapshots and the
# Yahoo second-host injuries / odds / transactions snapshots, stamped with as_of_date for append-only
# collection, and the as-of reader for valid_from / valid_to pregame snapshot tables.
from sportsdataverse.espn_daily_snapshots import (
    espn_coaches_snapshot as espn_coaches_snapshot,
    espn_event_odds_snapshot as espn_event_odds_snapshot,
    espn_futures_snapshot as espn_futures_snapshot,
    espn_transactions_snapshot as espn_transactions_snapshot,
)
from sportsdataverse.espn_snapshots import espn_depthcharts_snapshot, espn_injuries_snapshot, pregame_state_as_of
from sportsdataverse.yahoo_snapshots import (
    yahoo_injuries_snapshot,
    yahoo_odds_snapshot,
    yahoo_transactions_snapshot,
)
from sportsdataverse.find import (
    clear_team_cache,
    find_athlete,
    find_event,
    find_team,
)

# A dotted import can reuse a league attribute installed by a wildcard if the
# actual submodule was already cached. Resolve by fully qualified module name.
if _TYPE_CHECKING:
    import sportsdataverse.cache as cache
    import sportsdataverse.discover as discover
    import sportsdataverse.find as find
else:
    cache = _importlib.import_module("sportsdataverse.cache")
    discover = _importlib.import_module("sportsdataverse.discover")
    find = _importlib.import_module("sportsdataverse.find")
# isort: on

# ---------------------------------------------------------------------------
# Back-compat: leagues moved under sport-group packages (0.0.65+). The old
# top-level names (``sportsdataverse.epl``, ``.ahl``, ``.ufl``, …) still
# resolve — to their nested home — with a DeprecationWarning. ``_MOVED`` maps
# the legacy leaf -> nested dotted suffix and is the single source of truth;
# tests/test_namespace_backcompat.py asserts it matches the grouped leagues.
# ---------------------------------------------------------------------------
import importlib.abc as _ilabc  # noqa: E402
import importlib.util as _ilutil  # noqa: E402
import sys as _sys  # noqa: E402
import types as _types  # noqa: E402
import warnings as _warnings  # noqa: E402

_MOVED = {
    "epl": "soccer.epl",
    "laliga": "soccer.laliga",
    "bundesliga": "soccer.bundesliga",
    "seriea": "soccer.seriea",
    "ligue1": "soccer.ligue1",
    "mls": "soccer.mls",
    "ligamx": "soccer.ligamx",
    "ucl": "soccer.ucl",
    "uel": "soccer.uel",
    "nwsl": "soccer.nwsl",
    "wwc": "soccer.wwc",
    "wc": "soccer.wc",
    "mch": "hockey.mch",
    "wch": "hockey.wch",
    "ahl": "hockey.ahl",
    "ohl": "hockey.ohl",
    "qmjhl": "hockey.qmjhl",
    "whl": "hockey.whl",
    "echl": "hockey.echl",
    "sphl": "hockey.sphl",
    "chl": "hockey.chl",
    "ushl": "hockey.ushl",
    "bchl": "hockey.bchl",
    "ajhl": "hockey.ajhl",
    "sjhl": "hockey.sjhl",
    "ojhl": "hockey.ojhl",
    "cchl": "hockey.cchl",
    "gojhl": "hockey.gojhl",
    "mhl": "hockey.mhl",
    "nojhl": "hockey.nojhl",
    "vijhl": "hockey.vijhl",
    "kijhl": "hockey.kijhl",
    "mjhl": "hockey.mjhl",
    "ufl": "football.ufl",
    "xfl": "football.xfl",
    "cfl": "football.cfl",
    "college_baseball": "baseball.college_baseball",
    "college_softball": "baseball.college_softball",
    "nbl": "basketball.nbl",
    "fiba": "basketball.fiba",
    "olympics_mbk": "basketball.olympics_mbk",
    "olympics_wbk": "basketball.olympics_wbk",
    "nbasl_lv": "basketball.nbasl_lv",
    "nbasl_ut": "basketball.nbasl_ut",
    "nbasl_ca": "basketball.nbasl_ca",
    "nbasl_sac": "basketball.nbasl_sac",
    "nbasl_orl": "basketball.nbasl_orl",
    "nbasl_gs": "basketball.nbasl_gs",
    "euroleague": "basketball.euroleague",
    "cbs": "providers.cbs",
    "fox": "providers.fox",
    "yahoo": "providers.yahoo",
    "espn_content": "providers.espn_content",
    "thesportsdb": "providers.thesportsdb",
    "rolling_windows": "analytics.rolling_windows",
    "metric_curves": "analytics.metric_curves",
    "defense_vs_position": "analytics.defense_vs_position",
    "paper_index": "analytics.paper_index",
}


#: The release the ``_MOVED`` aliases are removed in (CONTRIBUTING: every deprecation names one).
_MOVED_REMOVED_IN = "0.4.0"


def _warn_moved(old: str, new: str, stacklevel: int) -> None:
    from sportsdataverse._deprecation import warn_deprecated

    warn_deprecated(
        f"sportsdataverse.{old}",
        replacement=f"sportsdataverse.{new}",
        removed_in=_MOVED_REMOVED_IN,
        stacklevel=stacklevel,
    )


def __getattr__(name: str) -> _types.ModuleType:  # PEP 562 module-level __getattr__
    target = _MOVED.get(name)
    if target is None:
        raise AttributeError(f"module 'sportsdataverse' has no attribute {name!r}")
    _warn_moved(name, target, stacklevel=2)
    mod = _importlib.import_module(f"sportsdataverse.{target}")
    globals()[name] = mod  # cache; __getattr__ won't fire for this name again
    return mod


def _moved_target(fullname: str) -> tuple[str, str] | None:
    """``sportsdataverse.<moved>[.<rest>]`` -> ``(old, new)`` dotted names under ``sportsdataverse``, else None."""
    if not fullname.startswith("sportsdataverse."):
        return None
    leaf, _, rest = fullname[len("sportsdataverse.") :].partition(".")
    if leaf not in _MOVED:
        return None
    old = f"{leaf}.{rest}" if rest else leaf
    return old, f"{_MOVED[leaf]}.{rest}" if rest else _MOVED[leaf]


class _MovedLeagueFinder(_ilabc.MetaPathFinder, _ilabc.Loader):
    """Make ``import sportsdataverse.<moved>`` AND ``import sportsdataverse.<moved>.<sub>`` resolve to the home.

    The old name is bound to the SAME module object as the new one, so a deep import never executes a
    module a second time (a monkeypatch on one copy would miss the other). The finder sits first on
    ``sys.meta_path``: the default path finder would otherwise resolve a deep name through the aliased
    package's ``__path__`` and load that second copy itself."""

    def find_spec(
        self, fullname: str, path: _Sequence[str] | None = None, target: _types.ModuleType | None = None
    ) -> _ModuleSpec | None:
        return _ilutil.spec_from_loader(fullname, self) if _moved_target(fullname) else None

    def create_module(self, spec: _ModuleSpec) -> _types.ModuleType:
        moved = _moved_target(spec.name)
        if moved is None:
            raise ImportError(spec.name)
        old, new = moved
        _warn_moved(old, new, stacklevel=2)
        return _importlib.import_module(f"sportsdataverse.{new}")

    def exec_module(self, module: _types.ModuleType) -> None:  # module already fully initialized
        pass


class _MovedModule(_types.ModuleType):
    """A pre-registered stand-in for an old module path whose top-level NAME is now a function.

    ``sportsdataverse.rolling_windows`` (and ``metric_curves`` / ``defense_vs_position``) is the function the
    package re-exports. Importing the old module path for the first time would make Python bind the loaded
    module onto the package under that name, replacing the function (``sdv.rolling_windows(...)`` then
    raises ``TypeError: 'module' object is not callable``). Registered in ``sys.modules`` up front, the old
    path is already "loaded", so nothing is rebound; attribute reads warn and forward to the home."""

    def __init__(self, old: str, new: str) -> None:
        super().__init__(f"sportsdataverse.{old}")
        self.__dict__["_sdv_moved"] = (old, new)

    def __getattr__(self, name: str) -> _Any:
        old, new = self.__dict__["_sdv_moved"]
        if name.startswith("__") and name.endswith("__") and name != "__all__":
            raise AttributeError(name)
        _warn_moved(old, new, stacklevel=2)
        return getattr(_importlib.import_module(f"sportsdataverse.{new}"), name)


for _leaf in ("rolling_windows", "metric_curves", "defense_vs_position"):
    _sys.modules.setdefault(f"sportsdataverse.{_leaf}", _MovedModule(_leaf, _MOVED[_leaf]))

if not any(isinstance(f, _MovedLeagueFinder) for f in _sys.meta_path):
    _sys.meta_path.insert(0, _MovedLeagueFinder())
