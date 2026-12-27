"""Internal cross-league infrastructure (T7.2).

Shared, league-agnostic rating-engine math that the per-sport prediction
spines delegate into: NFL's dense-design opponent-adjusted ridge, CFB's
dropped-level (``model.matrix``-style) opponent-adjusted ridge, and the
MBB/NBA/WBB/WNBA iterative fixed-point opponent adjustment.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package;
per-sport wrappers import from here and keep their own public signatures.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Protocol, Union

import polars as pl

if TYPE_CHECKING:
    import numpy as np
    from xgboost import DMatrix

# Basketball rating and stats callbacks use the default Polars backend.
# Some callers normalize single years before passing them to a loader.
SeasonLoader = Callable[[Union[int, list[int]]], pl.DataFrame]
SeasonListLoader = Callable[[list[int]], pl.DataFrame]


class BoosterPredictor(Protocol):
    """The scoring operation shared by lazy model loaders, without importing XGBoost on startup."""

    def predict(self, data: DMatrix, /) -> np.ndarray: ...
