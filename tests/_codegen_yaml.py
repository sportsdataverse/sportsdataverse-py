"""Read a large codegen YAML file once per process: PyYAML's Python parser takes seconds for each read."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

_LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)


@lru_cache(maxsize=None)
def read_yaml(path: Path) -> Any:
    """The parsed file, shared by every caller: don't change what it returns."""
    return yaml.load(path.read_text(encoding="utf-8"), Loader=_LOADER)
