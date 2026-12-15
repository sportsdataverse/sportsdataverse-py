"""Bundle nflfastR's overtime win probability model into ``sportsdataverse/nfl/models/``.

Usage::

    Rscript tools/models/nfl_ot_wp/export_nflfastr_ot_wp.R <nflfastR checkout> <export dir>
    uv run python tools/models/nfl_ot_wp/build_ot_wp_tables.py <export dir> <nflfastR commit sha>

Copies the two boosters as ``ot_wp_out.ubj`` / ``ot_wp_dur.ubj`` and writes ``ot_wp_tables.npz``
(the dynamic program value tables, the field goal make probability table and the scalars) that
``sportsdataverse/nfl/_ot_wp.py`` reads. Nothing is fitted here: the model is nflfastR's (MIT,
``R/helper_add_ot_wp.R`` and ``data-raw/ot_wp_model.R``), exported byte for byte.
"""

from __future__ import annotations

import hashlib
import shutil
import sys
from pathlib import Path

import numpy as np

MODELS = Path(__file__).resolve().parents[3] / "sportsdataverse" / "nfl" / "models"
DP_DIMS = (2, 3, 5, 15, 91)
OUTCOMES = ("TD", "FG", "SAF", "OPPTD", "STOP")


def _read_doubles(path: Path, dims: tuple[int, ...]) -> np.ndarray:
    """A little-endian double vector written by R, reshaped in R's column-major order."""
    flat = np.frombuffer(path.read_bytes(), dtype="<f8")
    return flat.reshape(dims, order="F").astype(np.float64)


def main(export: Path, commit: str) -> None:
    """Build the npz and copy the boosters; print what was written."""
    meta = dict(line.split("=", 1) for line in (export / "meta.txt").read_text(encoding="utf-8").splitlines())
    keys = meta["dp_keys"].split(",")
    dp = np.stack([_read_doubles(export / f"dp_{k.replace('|', '_')}.bin", DP_DIMS) for k in keys])
    fg = _read_doubles(export / "fg_prob_table.bin", (99, 10))
    np.savez_compressed(
        MODELS / "ot_wp_tables.npz",
        dp_keys=np.array(keys),
        dp_q=dp,
        fg_prob_table=fg,
        fg_cols=np.array(meta["fg_cols"].split(",")),
        kick_start=np.array([float(x) for x in meta["kick_start"].split(",")]),
        shape=np.array([float(meta[f"shape_{o}"]) for o in OUTCOMES]),
        dur_unit=np.array(float(meta["dur_unit"])),
        source=np.array(f"nflfastR {meta['nflfastR_version']} @ {commit}; xgboost {meta['xgboost_version']}"),
    )
    for name in ("ot_wp_out.ubj", "ot_wp_dur.ubj"):
        shutil.copyfile(export / name, MODELS / name)
    for name in ("ot_wp_out.ubj", "ot_wp_dur.ubj", "ot_wp_tables.npz"):
        digest = hashlib.sha256((MODELS / name).read_bytes()).hexdigest()
        print(f"{name}: {(MODELS / name).stat().st_size} bytes, sha256 {digest}")


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2])
