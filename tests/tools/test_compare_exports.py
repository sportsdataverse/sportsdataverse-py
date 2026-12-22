"""Exercise signature comparisons against the public download helper."""

import inspect

from sportsdataverse import download
from tools.compare_exports import _signature


def test_unordered_retry_codes_compare_by_value(monkeypatch):
    original = _signature(download)
    sig = inspect.signature(download)
    statuses = sig.parameters["retry_statuses"].default

    def with_default(value):
        parameters = [p.replace(default=value) if p.name == "retry_statuses" else p for p in sig.parameters.values()]
        monkeypatch.setattr(download, "__signature__", sig.replace(parameters=parameters), raising=False)
        return _signature(download)

    assert with_default(frozenset(reversed(sorted(statuses)))) == original
    assert with_default(statuses - {408}) != original
    assert with_default(set(statuses)) != original
