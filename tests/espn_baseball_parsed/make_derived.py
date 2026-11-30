"""Write the derived payloads under tests/fixtures/espn_baseball_parsed/derived/ (run from the repo root).

Each is a committed ESPN response with one deliberate change, for a code path no captured response
reaches; record_r.R runs baseballr's helper over it and the tests run sdv-py's.

    uv run python -m tests.espn_baseball_parsed.make_derived
"""

from __future__ import annotations

import gzip
import json

from tests.espn_baseball_parsed._fixtures import FIXTURES, summary_payload


def away_first() -> dict:
    """401569534 (STL at CHC) with the header's competitors listed away team first.

    ESPN lists the home team first in every captured game; baseballr's play-by-play helper reads the
    team columns by position, with a separate branch for an away-first list.
    """
    payload = summary_payload("mlb", 401569534)
    comp = payload["header"]["competitions"][0]
    comp["competitors"] = list(reversed(comp["competitors"]))
    assert comp["competitors"][0]["homeAway"] == "away"
    return payload


def main() -> None:
    out = FIXTURES / "derived"
    out.mkdir(exist_ok=True)
    with gzip.open(out / "mlb_summary_401569534_away_first.json.gz", "wt", encoding="utf-8", newline="\n") as fh:
        json.dump(away_first(), fh)


if __name__ == "__main__":
    main()
