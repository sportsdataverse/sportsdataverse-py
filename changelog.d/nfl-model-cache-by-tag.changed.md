- **NFL models:** download-on-demand models are now cached under `<cache_dir>/models/<release tag>/`; the old flat
  `<cache_dir>/models/` copies of `fd_model.ubj`, `wp_model.ubj` and `xyac_model.ubj` are ignored, so each downloads
  once again (fetch `xyac_model.ubj` before going offline). A `models_dir=` override still wins. (#1469)
