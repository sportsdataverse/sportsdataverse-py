"""Flatten ESPN football drive groups without choosing a league's type or deduplication policy."""

from __future__ import annotations

from collections.abc import Mapping

import pandas as pd
import polars as pl

_Drive = dict[str, object]

_DRIVE_META = [
    "id",
    "displayResult",
    "isScore",
    ["team", "shortDisplayName"],
    ["team", "displayName"],
    ["team", "name"],
    ["team", "abbreviation"],
    "yards",
    "offensivePlays",
    "result",
    "description",
    "shortDisplayResult",
    ["timeElapsed", "displayValue"],
    ["start", "period", "number"],
    ["start", "period", "type"],
    ["start", "yardLine"],
    ["start", "clock", "displayValue"],
    ["start", "text"],
    ["end", "period", "number"],
    ["end", "period", "type"],
    ["end", "yardLine"],
    ["end", "clock", "displayValue"],
]


def flatten_drives(drives: Mapping[str, _Drive | list[_Drive]], *, current_last: bool) -> pl.DataFrame:
    """Return the plays in feed order, optionally placing the live snapshot last.

    The current drive can be a single object while previous drives are a list.
    CFB keeps the last copy of repeated plays. NFL consumes the supplied order.
    Keep the incremental pandas concatenation so sparse groups infer the same
    columns and nullable dtypes before each league applies its own casts.
    """
    keys = sorted(drives, key=lambda key: key == "current") if current_last else drives.keys()
    plays = pd.DataFrame()
    for key in keys:
        group = pd.json_normalize(
            data=drives[key], record_path="plays", meta=_DRIVE_META, meta_prefix="drive.", errors="ignore"
        )
        plays = pd.concat([plays, group], ignore_index=True)
    return pl.from_pandas(plays)
