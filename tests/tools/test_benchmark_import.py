"""Exercise the wheel probe against real captures, with no dependency on a prebuilt wheel."""

from pathlib import Path

import pytest

from tools.benchmark_import import _report, _sample, _version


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

    changed = sample.copy()
    changed["parity"] = {**sample["parity"], "discovery_sha256": ""}
    with pytest.raises(RuntimeError, match="Parity differs"):
        _report([sample, changed], "checkout")
