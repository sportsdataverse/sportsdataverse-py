"""Cross-sport analytics helpers: form windows, rate curves, percentiles, defense vs position, chain maps, fantasy luck,
Paper Index.

All but ``chain_maps``, ``chain_adjust`` and ``fantasy_luck`` moved here from the package top level;
``sportsdataverse.rolling_windows`` and the other old paths still import, with a DeprecationWarning.
"""

from sportsdataverse.analytics import (  # noqa: F401
    basketball_percentiles,
    chain_adjust,
    chain_maps,
    defense_vs_position,
    fantasy_luck,
    metric_curves,
    paper_index,
    rolling_windows,
)
