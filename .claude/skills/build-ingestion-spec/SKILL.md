---
name: build-ingestion-spec
description: Build, explain, or fix a bronze file-ingestion table spec for this framework (csv, delimited, text, fixed_width, json, parquet, avro, excel; plain or inside a zip; quarantine, rules, schema evolution, recon). Use when someone asks how to ingest a file, what an option does, what is mandatory, or gets a ./run.sh generate validation error.
---

# Build an ingestion spec

The full reference is `framework_examples/SPEC_GUIDE.md`. Read it first: it lists every option,
when to use it, and what is mandatory. Do not answer from memory; the options change with
`framework_lff_lib/lakeflow_framework/config.py`, which is the source of truth.

## 1. Find out what the delivery is

Ask only what you cannot tell from the user's message or a sample file:

1. Format: csv, delimited (`.dat` with a separator), text, fixed_width, json, parquet, avro, excel.
2. Format, any of the eight. Then three choices that do not depend on it: where the recon figure
   lives (a control file, the first or last row of a line format, or none, meaning the row count
   loaded is the recon); whether bad rows are quarantined (`rules` and `on_fail`); and the cue to
   start (a companion `.OK`, or none, meaning take the file when it arrives). Do not add `control`
   or `acknowledge` when the sender gives neither.
3. Should a bad row be kept aside (quarantine), dropped, only warned about, or block its file?
   Or no quarantine at all?
4. What should happen when the sender adds a column: rescue, add_new_columns, fail, none?
5. Append only, or keep the latest row per key (scd1) or history (scd2)?
6. Are fields quoted? `quote` is `"`, `'`, `none`, `double`, or `single`. `escape` is the one
   character that escapes a quote, or `none` so the quote is written twice (`""` or `''`).
   `escape_any: true` makes that character escape whatever follows it, on every text format
   including json. Leave both unset and the reader keeps its default. `parquet`, `avro`, and
   `excel` do not take them.

## 2. Copy the nearest example, do not write from scratch

| Need | Copy from |
| --- | --- |
| Format x quarantine style x schema evolution | `framework_examples/format_matrix/sources/fmtdemo/finance/fmtdemo_<format>_<style>_<evolution>.yaml` |
| Zip with a recon record | `framework_examples/zip_formats/sources/zipdemo/finance/zipdemo_<format>_<recon>.yaml` |
| Zip or plain file with a `.OK`, or a plain file with a trailer | `framework_examples/zip_formats/sources/ackdemo/finance/`. A zip waits for `<zip name>.OK` and a plain file waits for `<file name>.OK`. The README table names which spec matches a companion, a custom suffix, or no companion at all |
| A source with several tables | `framework_examples/ingestion/sources/` |

Styles: `noquar`, `quarblock`, `rules_quar`, `rules_drop`, `rules_warn`, `rules_fail`, `rules_mixed`.
Recons: `ctl`, `manifest`, `none`, `first`, `last` (first and last only for csv, delimited, text,
fixed_width).

Rename `pipeline_id` (it must start with the source system name), the bronze table, `raw_path`,
the columns, and the globs. Keep the example's comments: they list each option and what is required.

## 3. Mandatory checks before saying it is done

- `format` is set. `csv`/`delimited` have `delimiter`. `fixed_width` has `fixed_columns`. `excel`
  has `header_rows` (0 or 1) and `data_address`. `quote`, `escape`, and `escape_any` are optional;
  leave them out and the reader keeps its default. `parquet`, `avro`, and `excel` refuse them.
- `on_fail` appears only with `rules`, and in one place (the table or each rule), never both.
- `add_new_columns` is not used with `fixed_width` or `text`.
- File-name patterns are globs (`*`, `?`, `{token}` once), not regex. Rule patterns are Java regex
  with no backslashes: write `[0-9]`, not `\d`, and anchor with `^...$`.
- Bronze has no `NOT NULL`, no partitions, no table properties. Nullability is a rule
  (`col IS NOT NULL`); clustering is `bronze.cluster_by` (at most 4, and `_ingest_timestamp` is
  always first, so a fourth key is dropped).
- Zip: `zip.glob` ends `.zip`; `control` is optional (left out, it is `where: none`); `file` needs
  `file` and `count`; `inline` needs `line` and `count` and a line format; `sum` needs `sum_column`,
  a declared column that is in every data file; the table is `append`, with its own `raw_path`.
- `acknowledge` only when a companion file is sent: `wait` (`30m`, `2h`, `1d`), `of` (`delivery`,
  `control`, `data`; a plain file is `delivery` only), `suffix` (default `.OK`). `source.inbound`
  for a plain file: `glob` names the data file, and `control.where` is `inline` or `none`. Never set
  `zip` and `inbound` together.

Folder names are the team's choice, so ask for them and never write `inbound` as if it were fixed:
the volume (`source.volume`), where deliveries land (`zip.folder` or `inbound.folder`, default
`inbound` only when unset) and where extracted files go (`raw_path`). The last two must differ.

## 4. Validate, then report what you did not verify

```
./run.sh generate
./run.sh check:rules <profile> <warehouse-id>     # needs a workspace; skip if none
venv/bin/python -m pytest framework_tests/test_format_matrix.py framework_tests/test_zip_examples.py
```

Tell the user plainly which of these you ran. `generate` and the tests check the spec and the
generated job; they do not read real parquet, avro, or excel files. Only a run on the workspace does.

## 5. Explaining an error

Look the message up in the "Errors and the fix" table of `SPEC_GUIDE.md`. If it is not there, find
its text in `config.py`, say what rule it enforces, and add the row to the guide.

## 6. After the table is live

For reloading files, putting rescued values back, or retrying failed files, use
`framework_docs/BACKFILL_GUIDE.md`: pick the mode, dry-run first, then check the ledger.

## 7. Keeping the guide current

When a connector or option is added (Lakeflow Connect SFTP, SharePoint, JDBC and others), update
`SPEC_GUIDE.md` section 0 and 8, `.schemas/table-spec.v1.json`, and add an example. Run
`framework_tests/test_spec_guide.py`: it fails while any is missing.

## Scope

This skill covers bronze ingestion specs, which are built. Silver, gold, and data products
(ROADMAP phase 2) have no config format yet; when they do, add a section here rather than a
second skill.
