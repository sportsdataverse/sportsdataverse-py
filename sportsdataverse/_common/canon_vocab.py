"""The shared play-by-play record's vocabulary, source registry and source value maps, read from ``data/canon``.

* :func:`sources` -- the sources a record can hold (``sources.yaml``).
* :func:`canonical_vocab` -- a sport's event families, types, outcomes and roles (``vocab_{sport}.yaml``).
* :func:`source_values` -- what a source's own values mean in that vocabulary (``map_{sport}.yaml``).

PyYAML is not a dependency of the base package, so it is imported when a file is first read.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package.
"""

from __future__ import annotations

from functools import lru_cache
from importlib.resources import files
from typing import Any, NamedTuple

__all__ = ["EventType", "canonical_vocab", "event_type", "source_values", "sources"]


class EventType(NamedTuple):
    """What a source value means: the canonical type, its outcome, and what the value settles about the play."""

    family: str
    type: str
    subtype: str | None
    outcome: str | None
    facts: dict[str, bool]
    needs_text: bool
    status: str


#: A value no map row covers: kept as ``unknown``, flagged ``type_unmapped``.
UNMAPPED = EventType("unknown", "unknown", None, None, {}, False, "unmapped")


@lru_cache(maxsize=None)
def _load(name: str) -> dict[str, Any]:
    try:
        import yaml
    except ImportError as exc:  # pragma: no cover - PyYAML is in every development install
        raise ImportError(
            "The shared play-by-play record reads its vocabulary with PyYAML. Install it with "
            "`pip install pyyaml` or `pip install sportsdataverse[all]`."
        ) from exc
    path = files("sportsdataverse._common").joinpath("data", "canon", f"{name}.yaml")
    if not path.is_file():
        raise ValueError(f"no {name}.yaml in the shared play-by-play data")
    loaded: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return loaded


def sources() -> dict[str, dict[str, Any]]:
    """The source registry: name to its ``bit`` in ``events.source_mask``, its ``sports`` and whose ``ids`` it uses.

    Returns:
        One entry per source.

    Example:
        >>> from sportsdataverse._common.canon_vocab import sources
        >>> sources()["espn"]["bit"]
        0
    """
    return _load("sources")


def canonical_vocab(sport: str) -> dict[str, Any]:
    """A sport's vocabulary file: ``families`` (with subtypes, outcomes and roles), ``roles`` and the smaller lists.

    Args:
        sport: The sport, for example ``"football"``.

    Returns:
        The file as it stands.

    Raises:
        ValueError: The sport has no vocabulary yet.

    Example:
        >>> from sportsdataverse._common.canon_vocab import canonical_vocab
        >>> canonical_vocab("football")["families"]["scrimmage"]["pass"]["outcomes"]
        ['complete', 'incomplete', 'intercepted', 'sacked']
    """
    return _load(f"vocab_{sport}")


def source_values(sport: str, source: str, field: str) -> dict[str, Any]:
    """The map from one source field's values to the vocabulary.

    Args:
        sport: The sport, for example ``"football"``.
        source: A source of :func:`sources`.
        field: The source's field, for example ``"type.text"`` or ``"drive.result"``.

    Returns:
        The source's value (as text) to its map row, or to the canonical value where a row is a single word.

    Example:
        >>> from sportsdataverse._common.canon_vocab import source_values
        >>> source_values("football", "espn", "drive.result")["PUNT"]
        'punt'
    """
    return {str(value): row for value, row in _load(f"map_{sport}")[source][field].items()}


def event_type(sport: str, source: str, field: str, value: str | None) -> EventType:
    """What one source value says about a play.

    Args:
        sport: The sport.
        source: The source.
        field: The source's field.
        value: The source's value.

    Returns:
        The canonical type; :data:`UNMAPPED` for a value with no row, or no value.

    Example:
        >>> from sportsdataverse._common.canon_vocab import event_type
        >>> event_type("football", "espn", "type.text", "Sack").outcome
        'sacked'
    """
    return UNMAPPED if value is None else _event_types(sport, source, field).get(value, UNMAPPED)


@lru_cache(maxsize=None)
def _event_types(sport: str, source: str, field: str) -> dict[str, EventType]:
    return {value: _event_type(row) for value, row in source_values(sport, source, field).items()}


def _event_type(row: dict[str, Any]) -> EventType:
    family, _, rest = row["type"].partition(".")
    kind, _, subtype = rest.partition("/")
    return EventType(
        family,
        kind,
        subtype or None,
        row.get("outcome"),
        row.get("facts", {}),
        row.get("needs_text", False),
        row["status"],
    )
