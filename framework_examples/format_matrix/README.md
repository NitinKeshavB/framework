# Format matrix: quarantine style x schema evolution

154 specs for one source system, `fmtdemo`, in `sources/fmtdemo/finance/`, named
`fmtdemo_<format>_<quarantine style>_<evolution>.yaml`. They are plain volume files (no zip). To
take the same table in a zip, add the `source.zip` block from [zip_formats](../zip_formats/README.md).
`build_specs.py` writes them; `framework_tests/test_format_matrix.py` validates every one, checks
the Auto Loader options, generates the job, and fails if a file differs from what the builder writes.

| Quarantine style | What the spec has | A failing row |
| --- | --- | --- |
| `noquar` | no rules, no `quarantine:` block | no quarantine table; loads with a warning |
| `quarblock` | `quarantine:` block, no rules | table exists; only the framework's own checks use it |
| `rules_quar` | rules, default action | quarantine; good rows load |
| `rules_drop` | `on_fail: drop` | kept nowhere, counted in `rows_dropped` |
| `rules_warn` | `on_fail: warn` | loads; file is `WARNING` |
| `rules_fail` | `on_fail: fail` | blocks its whole file; bad rows to quarantine |
| `rules_mixed` | a per-rule `on_fail` (quarantine and fail) | each rule by its own action |

| Format | `rescue` | `add_new_columns` | `fail` | `none` |
| --- | --- | --- | --- | --- |
| `text` | yes | no: one `value` column, nothing to add | yes | yes |
| `fixed_width` | yes | no: refused, a new column needs a start and length | yes | yes |
| `csv`, `parquet`, `avro`, `excel` | yes | yes | yes | yes |

Fixed width is read as text and cut by `fixed_columns`, so its evolution is the `new_columns`
check, not an Auto Loader mode: `rescue` keeps text past the last column and warns, `fail` blocks
the file, `none` ignores it.
