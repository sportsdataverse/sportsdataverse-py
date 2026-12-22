"""Run with mypy --follow-imports=silent, separately from the curated path list.

These expressions are never executed. The assertions reject Any, including
a skipped import on either side of an otherwise valid call.
"""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import polars as pl
    from typing_extensions import assert_type

    from sportsdataverse.mbb.torvik_timemachine import _read_bundle
    from sportsdataverse.nfl.nfl_field_position import load_nfl_fp_curve

    assert_type(_read_bundle(b"", "https://example.org"), pl.DataFrame)
    assert_type(load_nfl_fp_curve(), pl.DataFrame)
