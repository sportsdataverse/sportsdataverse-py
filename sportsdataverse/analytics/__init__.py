"""Cross-sport analytics helpers: rolling form windows, rate curves, basketball percentiles, defense vs position, and the Paper Index.

They moved here from the package top level; ``sportsdataverse.rolling_windows`` and the other old paths still
import, with a DeprecationWarning.
"""

from sportsdataverse.analytics import (  # noqa: F401
    basketball_percentiles,
    defense_vs_position,
    metric_curves,
    paper_index,
    rolling_windows,
)
