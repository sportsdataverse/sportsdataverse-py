"""A partial replay must require the requested dataset and identify it by tag."""

import pytest

from tools.validation.football_snapshot import snapshot


def test_college_scope_still_requires_college_seasons(tmp_path):
    with pytest.raises(FileNotFoundError, match="espn_cfb_model_pbp"):
        snapshot(tmp_path, college_only=True)
