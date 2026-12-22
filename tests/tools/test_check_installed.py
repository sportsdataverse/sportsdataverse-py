"""Check actual resource paths and report the missing path precisely."""

from pathlib import Path
import shutil

import pytest

from tools.check_installed import RESOURCES, check_files


def test_wheel_resources(tmp_path):
    root = Path(__file__).resolve().parents[2] / "sportsdataverse"
    for item in RESOURCES:
        path = tmp_path / item
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / item, path)
    check_files(tmp_path)
    (tmp_path / RESOURCES[-1]).unlink()
    with pytest.raises(FileNotFoundError, match="espn_summary"):
        check_files(tmp_path)
