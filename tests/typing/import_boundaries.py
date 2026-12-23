"""Run with mypy --follow-imports=silent, separately from the curated path list.

These expressions are never executed. The assertions reject Any, including
a skipped import on either side of an otherwise valid call.
"""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pandas as pd
    import polars as pl
    from typing_extensions import assert_type

    import sportsdataverse as sdv
    from sportsdataverse import nfl
    from sportsdataverse.mbb.torvik_timemachine import _read_bundle
    from sportsdataverse.nfl.nfl_field_position import load_nfl_fp_curve

    assert_type(_read_bundle(b"", "https://example.org"), pl.DataFrame)
    assert_type(load_nfl_fp_curve(), pl.DataFrame)

    def check_frame_selection(as_pandas: bool) -> None:
        assert_type(sdv.load_nfl_receiving(2026), pl.DataFrame)
        assert_type(nfl.load_nfl_receiving(2026, True), pd.DataFrame)
        assert_type(sdv.load_nfl_receiving(2026, as_pandas), pl.DataFrame | pd.DataFrame)
        assert_type(nfl.load_nfl_adv_rushing(2026, False), pl.DataFrame)
        assert_type(sdv.load_nfl_adv_rushing(2026, return_as_pandas=True), pd.DataFrame)
        assert_type(nfl.load_nfl_adv_rushing(2026, as_pandas), pl.DataFrame | pd.DataFrame)
