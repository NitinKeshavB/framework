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

`control` is optional in every spec: left out, it is `where: none` and every member just loads.

## Acknowledgement files and plain inbound files

A second source system, `ackdemo` (`sources/ackdemo/finance/`), shows the `acknowledge` and
`inbound` combinations. Each spec opens with a comment drawing the files that land in `inbound/`.

| Spec | Delivery | Recon | Acknowledged by |
| --- | --- | --- | --- |
| `ackdemo_bpc_ctl_ok` | zip `BPC_GRP_*.ZIP` | `.ctl` per `.dat`, count and sum of `TWBTRG` | `<zip name>.OK` beside the zip |
| `ackdemo_zip_delivery_ok` | zip, csv members | none | `<zip>.OK` (`of: delivery`, the default) |
| `ackdemo_zip_data_ok` | zip, csv members | trailer line, checked before the file is placed | `<zip name>.OK` beside the zip |
| `ackdemo_zip_manifest_done` | zip, json members | one manifest `.ctl` | `<zip>.done` (`suffix: .done`) |
| `ackdemo_zip_regular` | zip | none | nothing: a regular delivery |
| `ackdemo_ti_csv_ok` | plain `TI_*AU.csv` | none | `<file>.OK` |
| `ackdemo_ti_csv_trailer_ok` | plain `TI_*NZ.csv` | trailer line, count and sum | `<file>.OK` |
| `ackdemo_inbound_fixed_first` | plain fixed width | header line, count | nothing |
| `ackdemo_inbound_parquet_ok` | plain parquet; change `format` for any type | row count only | `<file>.ok` is the cue to start |
| `ackdemo_inbound_regular` | plain csv | row count only (`where: none`) | nothing: taken when the file arrives |
| `ackdemo_inbound_rowcount` | plain parquet; change `format` for any type | row count only, plus quarantine rules | nothing: taken when the file arrives |
| `ackdemo_finmwbnr_csv_last` | plain csv, no extension (`finmwbnr.20260425.160032`) | last row | `<file>.OK` |
| `ackdemo_finmwbnr_csv_first` | plain csv, no extension | first row | `<file>.OK` |
| `ackdemo_finmwbnr_delimited_last` | plain delimited, no extension | last row | `<file>.OK` |
| `ackdemo_finmwbnr_delimited_first` | plain delimited, no extension | first row | `<file>.OK` |

The spec decides four things, and each is independent of the others. The file type is `format`.
The same choices apply to csv, delimited, text, fixed_width, json, parquet, avro, and excel.

| What you decide | Where in the spec | When you leave it out |
| --- | --- | --- |
| What the file is | `format`, plus `delimiter`, `quote`, `escape`, `escape_any`, `fixed_columns`, or excel's `header_rows` and `data_address` | A format is required. Quote and escape are left at the reader's default |
| How to recon | `control` | No recon record. The ledger `recon_count` is the number of rows loaded. No sum |
| Whether a bad row is quarantined | `rules` and `quarantine`. `on_fail` is `quarantine` (default), `drop`, `warn`, or `fail` | No quarantine table is used |
| The cue to start | `acknowledge` | The file is taken on the run that finds it |

`quote`, `escape`, and `escape_any` are commented on every example and left unset, so each reader keeps its default. On `csv` and `delimited` they change the load. On `text` and `fixed_width` they split a control or inline recon line, and the bronze line stays as written. On `json`, `quote: "'"` allows single-quoted strings and `escape_any` allows a backslash before any character. `parquet`, `avro`, and `excel` refuse them.

`zipdemo_<format>_none` is a zip of every format with row-count recon and no cue. `ackdemo_inbound_rowcount` is the same for a plain file, with quarantine rules, written as parquet: change `format` for another type. `ackdemo_inbound_parquet_ok` is that row-count recon with a `.ok` as the cue.

A recon row inside the file (`control.line` `first` or `last`) exists only for csv, delimited, text, and fixed_width. json, parquet, avro, and excel have no such row: use a control file in a zip, or row-count recon. The `.OK` cue works for every format. `finmwbnr.20260425.160032` with `finmwbnr.20260425.160032.OK` is one sender's names for it. Copy the matching finmwbnr spec and set `glob` to `finmwbnr.????????.??????`. For text or fixed_width, start from the csv spec and change `format`. The four samples use a longer stem only so they can share one folder.

How to use one:

1. Copy the closest spec into your source's folder and set `pipeline_id`, `raw_path`, the globs,
   the columns and the bronze table. Keep `delivery` and `job_name` pointing at your source's
   delivery.
2. Use `zip` for an archive and `inbound` for a single plain file. Add `control` only if the sender
   gives a recon figure, and `acknowledge` only if it sends a companion file. Without them the
   delivery loads as it lands.
3. With `sum`, make sure `sum_column` is a column of every data file (it is checked on the first
   line or the schema before anything loads) and is declared under `raw_to_bronze.columns`.
4. Set `acknowledge.wait` to how late the sender may be, measured from the delivery's arrival.
   Give the delivery a `schedule` in `source.yaml` (here every 30 minutes) so a missing `.OK` is
   failed on time.
5. Watch the ledger: `archive: waiting: ...` (WARNING) while the `.OK` is due,
   `archive: extracted ...; acknowledged by ...` (PROCESSED) when taken, and
   `archive: acknowledgement missing: ...` (FAILED) when it never came. Reload a failed delivery
   with a backfill naming it (`TI_20261101060000AU.csv` or `BPC_GRP_..._1.ZIP`).

`framework_tests/test_zip_examples.py` validates these specs, generates their job, and runs each
one's sample delivery: first without its `.OK` (a WARNING), then with it (PROCESSED).
