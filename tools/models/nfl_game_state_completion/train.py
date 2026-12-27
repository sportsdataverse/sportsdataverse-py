"""Fits the bundled play-text completion model: the ``words_and_hit`` model that ``study.py`` tested on 2026, unchanged.

It is fitted on nflverse's plays of 2006 to 2025, the seasons before the test, so the numbers in ``RESULT.md`` are this
file's own. A refit that adds 2026 is a new model: nothing would have tested it before 2027.

Usage::

    uv run python -m tools.models.nfl_game_state_completion.train --plays <nflverse dir>
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from sportsdataverse.nfl.nfl_play_text_cpoe import PLAY_TEXT_CP_FEATURES
from tools.models.nfl_game_state_completion import study

LAST_SEASON = 2025
MODEL = Path(__file__).resolve().parents[3] / "sportsdataverse" / "nfl" / "models" / "play_text_cp_model.ubj"


def main() -> None:
    """Fits the model and writes it with its card."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--plays", type=Path, required=True, help="folder of play_by_play_<season>.parquet")
    parser.add_argument("--out", type=Path, default=MODEL)
    args = parser.parse_args()
    contender = next(c for c in study.PARTS["play_text"].contenders if c.name == "words_and_hit")
    if list(contender.features) != PLAY_TEXT_CP_FEATURES:
        raise ValueError("the package scores other inputs than the study tested")
    seasons = range(study.FIRST_SEASON, LAST_SEASON + 1)
    rows, hashes = study.load(args.plays, seasons)
    trees = max(study.TREES)
    study.fit(rows, contender, LAST_SEASON + 1, trees).save_model(args.out)
    card = {
        "model_type": "play_text_cp_model",
        "features": PLAY_TEXT_CP_FEATURES,
        "num_boost_round": trees,
        "params": study.PARAMS,
        "sha256": hashlib.sha256(args.out.read_bytes()).hexdigest(),
        "training_seasons": list(seasons),
        "holdout_seasons": [LAST_SEASON + 1],
        "n_training_rows": rows.height,
        "training_files_sha256": hashes,
        "fitting_script": "tools/models/nfl_game_state_completion/train.py",
        "source": "nflverse play-by-play. Held-out test on 2026 in tools/models/nfl_game_state_completion/RESULT.md.",
    }
    args.out.with_suffix(".card.json").write_text(json.dumps(card, indent=2) + "\n", encoding="utf-8")
    print(f"{args.out.name}: {rows.height} throws, sha256 {card['sha256']}")


if __name__ == "__main__":
    main()
