# Zip examples, every format with every recon

One source system, `zipdemo`, with one table per file format and recon style. The specs are in
`sources/zipdemo/finance/`, named `zipdemo_<format>_<recon>.yaml`. Copy the one closest to your
delivery and change the names. This folder is not part of a deployed bundle;
`framework_tests/test_zip_examples.py` validates every spec, generates the job, and unpacks a zip
for each.

| Format | `ctl` | `manifest` | `none` | `first` | `last` |
| --- | --- | --- | --- | --- | --- |
| `csv` (`.csv`) | yes | yes | yes | yes | yes |
| `delimited` (`.dat`, `\|`) | yes | yes | yes | yes | yes |
| `text` (`.txt`) | yes | yes | yes | yes | yes |
| `fixed_width` (`.txt`) | yes | yes | yes | yes | yes |
| `json` | yes | yes | yes | no | no |
| `parquet` | yes | yes | yes | no | no |
| `avro` | yes | yes | yes | no | no |
| `excel` (`.xlsx`) | yes | yes | yes | no | no |

- `ctl`: a control file per data file, paired by `{token}` (`csv_{token}.csv` with `csv_{token}.ctl`).
- `manifest`: one control file in the zip with a row per data file; `file_column` names the column
  that holds the data file's name. These examples also set `on_fail: block_zip` and
  `next_run: hold`.
- `none`: no recon record; the rows loaded are the recon.
- `first` / `last`: the recon is the first or last line of the data file, and is left out of the
  file that is loaded. Only line formats can take it. `count` and `sum` are a field number (from
  1) or a header name; csv and delimited split the line on the table's delimiter, text and fixed
  width on spaces (or `control.delimiter`).

`text` has a single `value` column, so its examples reconcile the count only. The others also
reconcile a sum of `amount`. The grain folder comes from the delivery's schedule in `source.yaml`.
See [Zipped deliveries](../../framework_docs/END_TO_END.md#zipped-deliveries) for the contract.
