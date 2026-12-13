"""Dump every REML fit cfb_player_war makes on a fixture, for ``record_golden.R`` to refit with lme4.

Usage::

    uv run python tests/cfb/fixtures/cfb_player_war/dump_frames.py <tag> <out dir>

``<tag>`` names the fixture (``2024_w01_04``). Each fit, in call order, goes to ``<out dir>/<tag>_fit<i>.csv``:
``y``, the fixed-effect columns ``x0..x<p-1>`` (``x0`` the intercept) and one integer code column
``g0..g<K-1>`` per grouping factor, in the order the fitter receives them.
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import polars as pl

import sportsdataverse.cfb.cfb_player_war  # noqa: F401  (loads the module)

MODULE = sys.modules["sportsdataverse.cfb.cfb_player_war"]

HERE = Path(__file__).parent


def main(tag: str, out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    season = int(tag[:4])
    real = MODULE.fit_varying_intercepts
    calls: list[int] = []

    def spy(y: np.ndarray, X: np.ndarray, groups, **kw):  # noqa: ANN001, ANN003, ANN202
        frame = {"y": y, **{f"x{j}": X[:, j] for j in range(X.shape[1])}}
        frame |= {f"g{k}": g for k, g in enumerate(groups)}
        pl.DataFrame(frame).write_csv(out / f"{tag}_fit{len(calls)}.csv")
        calls.append(1)
        return real(y, X, groups, **kw)

    MODULE.fit_varying_intercepts = spy
    MODULE.cfb_player_war(
        pl.read_parquet(HERE / f"pbp_{tag}.parquet"),
        pl.read_parquet(HERE / f"rosters_{season}.parquet"),
        pl.read_parquet(HERE / f"schedule_{season}.parquet"),
    )
    print(tag, len(calls), "fits")


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
