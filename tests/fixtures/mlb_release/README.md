<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [mlb_release fixtures](#mlb_release-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# mlb_release fixtures

`season_type_urls.json`: the asset URLs each MLB model-table loader reads per `season_type`
(`regular` reads `{stem}_{season}`, `postseason` reads `{stem}_postseason_{season}`, both under the
table's release tag on sportsdataverse-data). It is the R parity contract: sdv-py
`tests/mlb/test_mlb_loaders_season_type.py` asserts the `parquet_url` column and baseballr
`tests/testthat/test-mlb_model_loaders_season_type.R` asserts the `rds_url` column from a copy of this
file. Written by hand from the producer's stem layout (baseballr-data `python/mlb_model_publish`), not
captured from the network; edit both copies together.
