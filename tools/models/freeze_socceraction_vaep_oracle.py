"""Freeze socceraction's own Wyscout actions, atomic actions, features, targets and values for the parity tests.

Run ONCE in a throwaway virtual environment (never sdv-py's):

    uv venv --python 3.12 /tmp/sa-oracle
    uv pip install --python /tmp/sa-oracle/bin/python "socceraction==1.5.3" "numpy<2" "multimethod<2" "pyarrow<20" xgboost
    /tmp/sa-oracle/bin/python tools/models/freeze_socceraction_vaep_oracle.py --dir tests/fixtures/wyscout --game 2058017

Reads ``events_<game>.json`` and ``matches_<game>.json`` (open Wyscout data, CC BY 4.0) and writes
``<game>_spadl.parquet``, ``<game>_atomic.parquet`` and ``<game>_minutes.parquet``. In the first two, ``act_*`` are the
actions (every one attacking left to right), ``f_*`` the default features, ``y_*`` the targets and ``v_*`` the values of
``socceraction.vaep.formula.value`` for made-up chances (``p_scores`` = i * 37 % 101 / 1000 and ``p_concedes`` =
i * 53 % 97 / 1500 for the i-th action), so no model is needed.

socceraction is MIT (c) 2019 KU Leuven Machine Learning Research Group.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import socceraction.atomic.spadl as atomic
import socceraction.spadl as spadl
from socceraction.atomic.vaep import AtomicVAEP
from socceraction.data.wyscout import loader
from socceraction.spadl import wyscout
from socceraction.vaep import VAEP


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", type=Path, required=True)
    ap.add_argument("--game", type=int, required=True)
    args = ap.parse_args()
    events = json.loads((args.dir / f"events_{args.game}.json").read_text())
    events = [{**e, "eventName": "", "subEventName": ""} for e in events]  # left out of the fixture; not read
    match = json.loads((args.dir / f"matches_{args.game}.json").read_text())[0]
    home = next(int(t) for t, d in match["teamsData"].items() if d["side"] == "home")
    actions = wyscout.convert_to_actions(loader._convert_events(pd.DataFrame(events)), home)
    for kind, model, words, x in (
        ("spadl", VAEP(), spadl, actions),
        ("atomic", AtomicVAEP(), atomic, atomic.convert_to_atomic(actions)),
    ):
        x = x.reset_index(drop=True)
        i = np.arange(len(x))
        chances = pd.Series(i * 37 % 101 / 1000.0), pd.Series(i * 53 % 97 / 1500.0)
        features = model.compute_features(SimpleNamespace(home_team_id=home), x).select_dtypes(exclude="category")
        frames = {
            "act_": words.add_names(words.play_left_to_right(x, home)),
            "f_": features.astype("float32"),
            "y_": model.compute_labels(None, x),
            "v_": model._vaep.value(words.add_names(x), *chances),
        }
        out = pd.concat([f.add_prefix(p) for p, f in frames.items()], axis=1)
        for c in ("act_original_event_id", "act_game_id", "act_team_id", "act_player_id"):
            out[c] = out[c].map(lambda v: None if pd.isna(v) else str(int(v)))
        out.to_parquet(args.dir / f"{args.game}_{kind}.parquet", compression="zstd")
    loader._get_minutes_played(match["teamsData"], events).to_parquet(args.dir / f"{args.game}_minutes.parquet")


if __name__ == "__main__":
    main()
