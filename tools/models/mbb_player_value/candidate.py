"""Recovered player-value trainers must never write into the package."""

import argparse
import json
from pathlib import Path


def save_artifact(name: str, artifact: dict) -> None:
    parser = argparse.ArgumentParser(description="Write a new candidate into an external directory")
    parser.add_argument("output", type=Path)
    out = parser.parse_args().output.resolve()
    if out.is_relative_to(Path(__file__).resolve().parents[3] / "sportsdataverse"):
        parser.error("Choose a directory outside the package")
    payload = json.dumps(artifact, indent=2, allow_nan=False)
    out.mkdir(parents=True, exist_ok=True)
    with (out / f"{name}.json").open("x", encoding="utf8") as dest:
        dest.write(payload + "\n")
