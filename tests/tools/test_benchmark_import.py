"""Exercise the wheel probe against real captures, with no dependency on a prebuilt wheel."""

import json
from pathlib import Path

import pytest

from tools.benchmark_import import _decode_sample, _report, _sample, _version


_ROOT = Path(__file__).resolve().parents[2]


def test_checkout_cannot_be_mistaken_for_a_wheel() -> None:
    with pytest.raises(ValueError, match="installed sportsdataverse wheel"):
        _version(_ROOT)


def test_fresh_process_checks_real_load_and_rejects_parity_drift() -> None:
    # Exercise the child process directly using the source under test. The CLI separately
    # requires an installed target, so the timings below are never used as a wheel baseline.
    sample = _sample(_ROOT)
    assert sample["parity"]["mbb_rows"] == 284
    assert sample["parity"]["package_handlers"] == ["NullHandler"]
    assert sample["imported_modules"] > 0
    report = _report([sample], "checkout")
    assert report["median_import_ms"] == round(sample["import_ms"], 3)
    assert report["median_first_load_ms"] == round(sample["first_load_ms"], 3)

    assert sample["parity"]["team_box"]
    for key in ("box_ms", "peak_rss_bytes"):
        assert report[f"median_{key}"] > 0
        assert report["ranges"][key] == [report[f"median_{key}"]] * 2

    encoded = json.dumps(sample).encode("utf-8")
    assert _decode_sample(encoded) == sample
    with pytest.raises(ValueError, match="JSON"):
        _decode_sample(encoded[:-1])
    incomplete = sample.copy()
    incomplete.pop("box_ms")
    with pytest.raises(ValueError, match="fields"):
        _decode_sample(json.dumps(incomplete).encode())
    for key, value in (
        ("import_ms", float("nan")),
        ("first_load_ms", -sample["first_load_ms"]),
        ("box_ms", True),
        ("import_ms", 10**400),
        ("peak_rss_bytes", 0),
        ("imported_modules", False),
        ("parity", None),
        ("parity", {"mbb_rows": sample["parity"]["mbb_rows"]}),
    ):
        with pytest.raises(ValueError, match="benchmark"):
            _decode_sample(json.dumps({**sample, key: value}).encode())

    for key, value in (
        ("mbb_rows", None),
        ("mbb_rows", sample["parity"]["mbb_rows"] - 1),
        ("eager_names", True),
        ("discovery_sha256", ""),
        ("team_box", "z" * 64),
        ("package_handlers", [None]),
        ("polars_config", []),
    ):
        damaged = {**sample, "parity": {**sample["parity"], key: value}}
        with pytest.raises(ValueError, match="benchmark"):
            _decode_sample(json.dumps(damaged).encode())

    changed = sample.copy()
    changed["parity"] = {**sample["parity"], "discovery_sha256": ""}
    with pytest.raises(RuntimeError, match="Parity differs"):
        _report([sample, changed], "checkout")
