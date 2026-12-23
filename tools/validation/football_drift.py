"""Reconcile #415 on downloaded football releases without fetching or changing them.

Run from a checkout with python -m tools.validation.football_drift ROOT.
Use the three GitHub release tag names as subdirectories of ROOT. The output
is JSON Lines, one record per input file plus one per finding. Point to a
complete set of seasons when comparing with validation-cron. This diagnostic
does not replace the validation gate.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path

from tools.validation.checks import definitional, schema_contract
from tools.validation.registry import DATASETS, _resolve_spec

RELEASES = {
    "nfl_model_pbp": ("nfl_model_pbp", "model_pbp"),
    "cfb_model_pbp": ("espn_cfb_model_pbp", "model_pbp"),
    "nfl_espn_adv_team": ("espn_nfl_adv_team", "adv_team"),
}


def replay(root: Path) -> Iterator[dict]:
    """Report even clean files and retain the exact keys for each sampled violation."""
    for dataset, (tag, stem) in RELEASES.items():
        paths = sorted((root / tag).glob(f"{stem}_[0-9][0-9][0-9][0-9].parquet"))
        if not paths:
            raise FileNotFoundError(f"No season assets for {tag} under {root}")
        for path in paths:
            spec = replace(DATASETS[dataset], parquet_glob=str(path))
            frame, ctx = _resolve_spec(spec)
            evidence = {"dataset": dataset, "asset": path.name}
            yield {**evidence, "rows": frame.height}
            for check in (schema_contract, definitional):
                for finding in check.run(dataset, frame, ctx):
                    yield {**evidence, **finding.to_dict()}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    for record in replay(parser.parse_args().root):
        print(json.dumps(record, default=str, allow_nan=False))


if __name__ == "__main__":
    main()
