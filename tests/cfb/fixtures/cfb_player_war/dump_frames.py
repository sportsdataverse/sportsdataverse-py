"""Dump every REML fit cfb_player_war makes on a fixture, for ``record_golden.R`` to refit with lme4.

Usage::

    uv run python tests/cfb/fixtures/cfb_player_war/dump_frames.py <tag> <out dir>

``<tag>`` names the fixture (``2024_w01_04``), or ``<season>_all_w01_<week>`` for every game of a season through
that week from ``load_cfb_pbp`` (with its rosters and schedule). Each fit, in call order, goes to
``<out dir>/<tag>_fit<i>.csv`` and ``.parquet``: ``y``, the fixed-effect columns ``x0..x<p-1>`` (``x0`` the
intercept) and one integer code column ``g0..g<K-1>`` per grouping factor, in the order the fitter receives
them.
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
    for old in out.glob(f"{tag}_fit*"):  # a refit with fewer fits must not leave a stale one behind
        old.unlink()
    season = int(tag[:4])
    real = MODULE.fit_varying_intercepts
    calls: list[int] = []

    def spy(y: np.ndarray, X: np.ndarray, groups, **kw):  # noqa: ANN001, ANN003, ANN202
        frame = {"y": y, **{f"x{j}": X[:, j] for j in range(X.shape[1])}}
        frame |= {f"g{k}": g for k, g in enumerate(groups)}
        pl.DataFrame(frame).write_csv(out / f"{tag}_fit{len(calls)}.csv")
        pl.DataFrame(frame).write_parquet(
            out / f"{tag}_fit{len(calls)}.parquet", compression_level=22, compression="zstd"
        )
        calls.append(1)
        return real(y, X, groups, **kw)

    MODULE.fit_varying_intercepts = spy
    if "_all_" in tag:
        from sportsdataverse.cfb import load_cfb_pbp, load_cfb_rosters, load_cfb_schedule

        week = int(tag.rsplit("_", 1)[1])
        pbp = load_cfb_pbp([season])
        inputs = (pbp.filter(pl.col("week") <= week), load_cfb_rosters([season]), load_cfb_schedule([season]))
    else:
        inputs = tuple(
            pl.read_parquet(HERE / f"{kind}_{name}.parquet")
            for kind, name in (("pbp", tag), ("rosters", tag), ("schedule", tag))
        )
    MODULE.cfb_player_war(*inputs)
    print(tag, len(calls), "fits")


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
