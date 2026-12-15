- **Codegen:** a flat-API endpoint YAML takes the same `deprecated: {replacement, note}` block the ESPN families do:
  the generated wrapper warns `DeprecationWarning` on every call and its docstring leads with the notice.
