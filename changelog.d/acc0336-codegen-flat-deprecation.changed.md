- **Codegen:** a flat-API endpoint YAML takes the same `deprecated: {replacement, note}` block the ESPN families do,
  checked the same way (known keys, a replacement that exists and is not deprecated); the generated wrapper warns
  `DeprecationWarning` on every call and its docstring leads with the notice. (#1676)
