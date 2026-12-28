from pathlib import Path

import pytest

from tools.pillow_status import resolution_report, tomllib


def test_both_pillow_paths_are_checked_against_alert_161():
    # GitHub response projection on 2026-12-23. Do not pin the live lock to affected versions.
    alert = {
        "state": "open",
        "dependency": {"package": {"name": "pillow"}},
        "security_vulnerability": {"first_patched_version": None, "vulnerable_version_range": "<= 13.0.0"},
    }
    with (Path(__file__).resolve().parents[2] / "uv.lock").open("rb") as stream:
        packages = tomllib.load(stream)["package"]
    report = resolution_report(alert, packages)
    assert not report["alert_fixed_and_lock_clear"]
    assert {p["version"] for p in report["resolutions"]} == {p["version"] for p in packages if p["name"] == "pillow"}
    assert report["first_patch"] is None
    captured = [dict(name="pillow", version=v) for v in ("12.3.0", "13.0.0")]
    assert not resolution_report(dict(alert, state="fixed"), captured)["alert_fixed_and_lock_clear"]
    with pytest.raises(ValueError):
        resolution_report(alert, [])


def test_wheel_compatibility_is_independent_of_alert_status():
    # PyPI release JSON on December 24, projected to x64 Windows and manylinux wheels.
    import json

    from tools.pillow_status import wheel_matrix

    captures = json.loads((Path(__file__).parents[1] / "fixtures/ci/pillow-wheels.json").read_bytes())
    older = wheel_matrix(captures["12.3.0"])
    newer = wheel_matrix(captures["13.0.0"])
    assert all(older["3.10"].values())
    assert not any(newer["3.10"].values())
    assert all(newer["3.13"].values())
    with pytest.raises(ValueError, match="unexpected Pillow wheel"):
        wheel_matrix(dict(captures["13.0.0"], urls=captures["12.3.0"]["urls"]))


def test_wheel_gaps_cover_both_platforms_even_when_a_lane_is_absent():
    import json
    from tools.pillow_status import missing_wheels, wheel_matrix

    releases = json.loads((Path(__file__).parents[1] / "fixtures/ci/pillow-wheels.json").read_bytes())
    lanes = wheel_matrix(releases["13.0.0"])
    gaps = missing_wheels(lanes)
    assert {"3.10/linux_x86_64", "3.10/windows_x86_64"} <= set(gaps)
    assert not any(lane.startswith("3.13/") for lane in gaps)
    del lanes["3.13"]
    assert set(missing_wheels(lanes)) - set(gaps) == {"3.13/linux_x86_64", "3.13/windows_x86_64"}


def test_lock_lanes_are_evaluated_on_the_target_not_the_host():
    import json
    from tools.pillow_status import locked_wheel_gaps, wheel_matrix

    captures = json.loads((Path(__file__).parents[1] / "fixtures/ci/pillow-wheels.json").read_bytes())

    def lookup(version):
        return wheel_matrix(captures[version])

    # The two resolution families in the Dec 25 lock, projected to the x64 lanes.
    legacy = {"version": "12.3.0", "markers": ["python_full_version < '3.11'"]}
    current = {
        "version": "13.0.0",
        "markers": [
            "python_full_version >= '3.11' and sys_platform == 'win32'",
            "python_full_version >= '3.11' and sys_platform != 'win32'",
        ],
    }
    assert not locked_wheel_gaps([legacy, current], lookup)
    assert locked_wheel_gaps([current], lookup)["3.10/linux_x86_64"] == "missing resolution"
    assert locked_wheel_gaps([legacy, legacy, current], lookup)["3.10/windows_x86_64"] == "ambiguous resolution"
    assert locked_wheel_gaps([dict(current, markers=[])], lookup)["3.10/windows_x86_64"] == "missing wheel for 13.0.0"


def test_locked_files_require_matching_hashes_and_names():
    from tools.pillow_status import locked_release

    with (Path(__file__).parents[2] / "uv.lock").open("rb") as stream:
        package = next(p for p in tomllib.load(stream)["package"] if p["name"] == "pillow")
    first, second = package["wheels"][:2]
    record = dict(
        packagetype="bdist_wheel", filename=first["url"].split("/")[-1], digests={"sha256": first["hash"].split(":")[1]}
    )
    release = {"urls": [record]}
    assert locked_release(release, [first]) == release
    for field in ("hash", "url"):
        assert not locked_release(release, [dict(first, **{field: second[field]})])["urls"]
