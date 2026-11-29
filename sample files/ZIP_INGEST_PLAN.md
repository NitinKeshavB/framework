---
name: Zip ingest phases
overview: Extract zips onto the existing file path. Every format uses the same spec-defined schema, rules, quarantine, and schema evolution. Recon figures are columns on ledger_detail. No new metadata table.
todos:
  - id: formats
    content: Widen schema evolution, quarantine, and load type so text, fixed width, delimited, json, parquet, avro, and excel use the same engines as csv
    status: pending
  - id: extract
    content: Unpack into a schedule date folder under raw_path and _unpacked; zip name stays in the member file name; never overwrite a path already there
    status: pending
  - id: recon
    content: Pair a data file to its recon file by pattern, fail immediately when a declared ctl is missing, and honor next_run hold or proceed
    status: pending
  - id: reprocess
    content: Backfill a zip from _unpacked or _failed in its original date folder through the existing modes, and delete that file's earlier bronze and quarantine rows before the new rows stay
    status: pending
  - id: read-once
    content: Keep the pipeline checkpoint and lexical date folders so a successful file is not listed or read again; limit the regular-run volume walk to the current grain
    status: pending
  - id: zip-policy
    content: zip_on_fail continue loads the other members; block_zip keeps none of that zip; both fail the job and write ledger rows
    status: pending
  - id: track
    content: Add recon columns to ledger_detail and its archive twin, and write expected value, actual value, and where the recon was read from on every member row
    status: pending
isProject: false
---

# Zip extract, recon, and every file type

The samples are in `sample files/`. Each table says where recon lives. A delivery can mix the three. The file layouts are in [Samples](#samples).

- `control.where: file` — a second file in the same zip, chosen by a name pattern (`*.ctl`, `*_recon.csv`). A ctl has a header. The spec names the count column and any sum column from that header. The data file is loaded whole. The ctl is not loaded.
- `control.where: inline` — recon is inside the data file. The spec says `first` or `last`. That line is removed before load. The spec says which field on that line is the count and which, if any, is the sum.
- `control.where: none` — there is no recon record. The ledger count of the rows loaded is the recon.

One zip may hold one file or many. A control file is never a bronze file.

The bronze schema is the spec. `raw_to_bronze.columns` is the structure for every format: csv, delimited, text, fixed width, json, parquet, avro, and excel. A zip member is not a new kind of table. After extract, it is a file on the volume, and it goes through the same `stage_frame`, the same rules, the same `on_fail`, and the same `schema_evolution` as a file that was never zipped. There is no second quality path and no format-specific rule language.

Quarantine stays optional. A spec with no `rules` and no `quarantine` block still has none, for every format. A recon mismatch is a file failure on `ledger_detail`, not a new table and not a quarantined row.

No new metadata table. Recon is stored by adding columns to `ledger_detail` and `ledger_detail_archive` (same column order through `archived_at`), and by selecting them in `v_ledger_detail`. `load_ledger` is unchanged. The history tables stay insert-only.

```mermaid
flowchart TD
  land[zip in raw inbound] --> unpack[unpack task]
  unpack --> shape{ctl or recon file?}
  shape -->|yes| ctl[expected count and sum from control file]
  shape -->|no inline line| strip[strip first or last line]
  shape -->|neither| ledgerOnly[recon is the loaded row count]
  strip --> members
  ctl --> members
  ledgerOnly --> members[members named zip__file]
  members --> refresh[existing refresh_pipeline]
  refresh --> reconTask[recon task]
  reconTask --> policy{zip_on_fail}
  policy -->|continue| rest[other members stay loaded]
  policy -->|block_zip| none[no member of that zip stays in bronze]
  rest --> ledger[ledger row per zip and per member]
  none --> ledger
```

## File types: one schema, one set of rules

The gaps below are choices in this framework, not Databricks limits. Quarantine, drop, warn, fail, and backfill already run on whatever rows the reader returns. They are not csv-only. `schema_evolution` is wired only for csv, delimited, and json because [`load.py`](framework_lff_lib/lakeflow_framework/load.py) sets `cloudFiles.schemaEvolutionMode` only for those. Excel is forced to `none` in that same function. `fixed_width` is refused on a volume in [`config.py`](framework_lff_lib/lakeflow_framework/config.py) because the volume read uses `file_columns()` and never the `substring` cut that [`projection_exprs`](framework_lff_lib/lakeflow_framework/load.py) already has. Databricks has no fixed-width format. A `.dat` file is a name: the spec says `delimited` or `fixed_width`.

Every format uses the same rules, the same quarantine choice, the same backfill modes, and the same four `schema_evolution` values. No second engine. What "a new column" means follows the file:

- `csv`, `delimited`, `json`, and a `.dat` declared as `delimited`: the same path csv uses today, including `_rescued_data` and backfill `mode=rescue`.
- `text` (a `.txt` that is not delimited): one column, `value`. Rules and quarantine apply to it. There is no header to evolve.
- `fixed_width`: allowed on a volume. The volume read and the backfill read use the existing `substring` cut, and the hash stays the hash of the raw line. Characters past the last declared column follow `schema_evolution` (`rescue` keeps them, `fail` stops that file).
- `parquet` and `avro`: the same four modes. They carry their own types. Quarantine and backfill apply to those columns. `add_new_columns` is registered by `infer_columns_refresh`, which today skips these two.
- `excel` (xlsx): the same four modes, instead of a hardcoded `none`. `header_rows` and `data_address` stay required.

A value that does not fit a declared column follows `on_fail` for every format that has declared columns. Nothing is left csv-only.

## Same engines: schema evolution, quarantine, backfill

A member under `raw_path/<grain>/` is an ordinary file. These behaviors stay in the code that already has them. This build does not add a second copy of them.

Schema evolution, from [`load.py`](framework_lff_lib/lakeflow_framework/load.py) and [`quality.py`](framework_lff_lib/lakeflow_framework/quality.py):

- `rescue`, the default: the new values stay in `_rescued_data`. The `new_columns` check only warns, so the row loads and the file is `WARNING`.
- `add_new_columns`: the new field becomes a column. `infer_columns_refresh` registers it. The file is `WARNING`, with the added column and its type.
- `fail`: the update stops on that file. The file is `FAILED` with an `error_message` that starts `schema drift`, and the existing park task moves it to `_failed/<grain>/`.
- `none`: the extra field is ignored.
- A value that does not fit a column the table already has (`schema_conformance`) follows `on_fail`.

`on_fail` is still one of `quarantine`, `drop`, `warn`, or `fail`. The staging table stores `_dq_result` once (`pass`, `quarantine`, `drop`, or `fail`). A warn-only row passes and loads. A drop row is kept nowhere and counts in `rows_dropped`. A quarantine row goes to the quarantine table; the good rows load. A `fail` rule blocks the whole file: the bad rows stay in quarantine, the other files load, and the check that fails the update runs after bronze, so the checkpoint is not left behind and the next run does not read that file again. A spec with no rules and no quarantine block still has no quarantine table.

Backfill keeps its five modes (`files`, `dates`, `failed`, `rescue`, `full_refresh`):

- `failed` reloads only a path whose latest ledger row is `FAILED`. The read is limited to those file names, then to the exact path, so the same name in another grain is not loaded.
- `rescue` still requires `_rescued_data`. Columns the table does not have yet go back into that column, and the file is `WARNING`.
- `files` reloads the paths named. `dates` reloads by the processed grain, not by reading every file's contents.
- `full_refresh` is the one mode that reads every file again. It still requires `confirm`, still restores `_backfilled` first, and still leaves `_failed` where it is. Append file tables use the other four modes. A table that keeps history by key, or a database table, still uses only `full_refresh`.

## Read once, and keep the reads and writes narrow

A file that loaded successfully stays at `<raw_path>/<grain>/<zip>__<member>`. The pipeline checkpoint is what stops the next refresh from reading it. `allowOverwrites` stays false. The checkpoint stays owned by the pipeline. A successful member is not moved to a new path, because a new path would look unread.

The grain name is a zero-padded time (`20261101`, `202611011805`, `202611`), so it sorts in the order the files were processed. Auto Loader's incremental listing then moves forward. Older grains are not listed again on a regular run. Nothing in this build turns that listing off or points a new checkpoint at the parent folder.

The regular-run arrival check lists only the current grain folder. It does not `os.walk` every historical grain under `raw_path`. `expect_file` still judges this run's files. A named backfill stats the path it was given and does not walk every grain. `mode=dates` walks only the grain folders inside the requested range, because the folder name is the processed date.

Writes stay appends. Staged, bronze, and quarantine stay clustered on `_ingest_timestamp`. Bronze keeps the spec's `cluster_by` (at most four keys, ingest time first). Change data feed stays on. `maxFilesPerTrigger` stays. A regular load does not delete or rewrite older rows. The only delete of existing rows is the backfill `_remove` of that one `_src_file_path`, and `full_refresh`.

## Step 1 and step 6 — extract, one or many members, by pattern

Zips land in `source.zip_path` on the raw volume (default `<volume>/inbound/`). They are not in the table's `raw_path`, so Auto Loader never reads the zip.

- `source.zip_glob` selects the archive name (`ABS_CM_*.zip`).
- `source.path_glob` selects which members are data for this table (`cm*.csv`, `*.dat`, `*.parquet`).
- A second table in the same delivery may use another member glob against the same zip glob. Two tables whose globs can match one member name are refused at generate.

The date folder is the run clock in UTC, the same timezone the job schedule already uses. A date inside the zip or member name is not used. This is the processed date. The delivery's own schedule picks the grain:

- More than once in a calendar day, including `trigger: file_arrival`: `yyyymmddhhmi` (hour and minute).
- Once a day: `yyyymmdd`. A delivery whose cron fires once a day stays on this grain even when another delivery of the same source fires later the same day.
- Once a month: `yyyymm`. A schedule that fires on several days in the month, each day only once, stays on `yyyymmdd`.

That folder is the processed date. It is part of the member path and part of the archive path:

- Members: `<raw_path>/<grain>/<zip file name>__<member file name>`
- Success archive: `<volume>/_unpacked/<grain>/<zip file name>`
- Failed or corrupt archive: `<volume>/_failed/<grain>/<zip file name>`

Example, daily job on 2026-11-01: `cm_files_20261101.zip` holding `cm_20261101.csv` lands as `<raw_path>/20261101/cm_files_20261101.zip__cm_20261101.csv`, and the zip moves to `_unpacked/20261101/cm_files_20261101.zip`. The same zip on an intraday job at 18:05 lands under `202611011805` in both places. Bronze `_src_file_name` still shows the archive, because the zip name is in the file name. `allowOverwrites` stays false.

Each arrival is extracted once. A second scheduled run looks only in `inbound/`. The zip is no longer there, so it is not extracted again. A path that already exists under that grain is not overwritten and is not loaded again. The new copy is recorded `FAILED` with `error_message` `already processed: <path>` and moved to `_failed/<grain>/` with a timestamp suffix, so both copies stay on the volume and both have a ledger row.

A corrupt, truncated, encrypted, or nested zip is that archive only. It is recorded `FAILED`, moved to `_failed/<grain>/`, and its members are not written. Other zips in the same `inbound/` still extract and load. The pipeline starts when at least one member was written. When none were, the job fails on those ledger rows and does not refresh an empty pipeline.

## Samples

`sample files/abs_sample.dat` is a delimited file, not plain text and not fixed width. The separator is `|`, the first line is the header, and the values are padded with spaces. The spec says `format: delimited` and `delimiter: "|"`. A `.dat` with no separator, cut by `fixed_columns`, is the fixed-width case. The extension does not decide.

`sample files/ABS_BCAB_GRP_PRD_260427_01730.ctl` is the recon file for that data file. It is also `|`-delimited and has a header: `FS`, `DLV_DATE`, `DLV_NO`, `P_DLV_NO`, `RECSUM`, `RECCOUNT`. It has one data row. `RECCOUNT` is the count and `RECSUM` is the sum. It does not name the data file, so the spec pairs them by the shared token in the file names (`01730`). That row applies to the one paired data file.

`sample files/cm_file_sample.csv` is a comma-delimited data file whose last line is the recon line, not a data row. `control.where: inline` and `control.line: last`.

## Step 2, 3, and 4 — the table says where recon is

`control.where` is required on a zip table. It is exactly one of `file`, `inline`, or `none`.

- `file`: `control.file_glob` is the ctl name pattern (`cm_*.ctl`, `*.recon`). The ctl is read as a delimited file with a header. `control.count` is the header name of the row count. `control.sum` is optional: the header name in the ctl, and the bronze column to add. The data members are not stripped.
- Pairing is by pattern, not by one exact name. `control.pair` is the token both names share, so `cm_{token}.csv` attaches to `cm_{token}.ctl` and to no other ctl. Inside the ctl, `control.file_column` may itself be a pattern; a row attaches to the data file whose name matches it. A data file that matches no ctl row, or a ctl that matches no data file, is not loaded.
- `inline`: `control.line` is `first` or `last`. That line is taken off the data file before it is written into `raw_path/<grain>/`, and kept under `_unpacked/<grain>/` next to the archive. `control.count` and optional `control.sum` name the field on that line (a header name when the line has names, otherwise the field number the spec gives). The rest of the file is the data.
- `none`: nothing is stripped and nothing is compared except the count the load already writes to `ledger_detail`.

A sum uses the bronze column's type (integer, decimal, or double). A ctl with no header, a missing named column, or an inline line that is not where the spec said, fails that zip's recon. The ctl itself never reaches bronze.

## A declared recon file that is not there

When `control.where` is `file` and the zip has no member matching `control.file_glob` for a data file, that load fails before the pipeline. The data file is not written into `raw_path`, so nothing from that zip is read into bronze. The zip stays out of `_unpacked` and is moved to `_failed/<grain>/`, where a corrected copy can be resubmitted. `ledger_detail` gets a `FAILED` row with `recon_where=file`, `recon_source` set to the pattern that missed, counts 0, and `error_message` `recon file missing: <pattern>`.

`control.next_run` says what the following run does. It is `hold` or `proceed`.

- `hold`: the next run loads nothing newer while that failure is still the latest row for the file. The unpack task reads `ledger_detail` for it. There is no new table. The run writes `held: waiting for <file>` and fails. The only file it will accept is a resubmitted zip that pairs to the failed one. When that resubmission loads and recon matches, the hold ends and later runs continue.
- `proceed`: later zips load on the next run. The failed zip stays in `_failed/<grain>/`. After the file is fixed and reshared, `framework_backfill` with `mode=failed` reloads it. That mode already selects files whose latest `ledger_detail` status is `FAILED`. The backfill re-extracts that zip into the same grain folder, then uses the existing reload path. It does not change how a row is judged.

## Step 7 — one bad member, or the whole zip

`source.zip_on_fail` is `continue` or `block_zip`.

- `continue`: the other members of that zip load. The bad member is `FAILED` in `ledger_detail` and, when a `fail` rule or schema drift caused it, the existing park task moves that member to `_failed`. The job still fails, so the problem is not a green run.
- `block_zip`: after the refresh, if any member of that zip is `FAILED` or its recon does not match, every member of that zip is removed from bronze and quarantine for this batch and recorded `FAILED`. The archive stays in `_unpacked/<grain>/` with that outcome. The job fails.

Recon runs after `refresh_pipeline`, comparing the control figure with the ledger counts for that member (and the column sum when declared). A mismatch is a failure of that member. It uses the same `zip_on_fail` choice. Good files are not quarantined to represent a mismatch.

## Step 5 and step 8 — recon values on ledger_detail

No new `detail_kind` (the check allows only `file` and `input`). The view keeps the latest row per file within an update. A recon row is a full detail row, so the view does not drop the load counts when it keeps the latest.

Add these columns to `ledger_detail` and `ledger_detail_archive`, and to `v_ledger_detail`. Files that are not in a zip leave them null.

- `recon_where` — `file`, `inline`, or `none`, copied from the spec.
- `recon_source` — the ctl file name, or `first`, or `last`. Empty when `recon_where` is `none`.
- `recon_count` — the count value read from the ctl column, or from the inline line. It is the sender's number, copied onto this row. The ctl is not loaded to bronze.
- `recon_sum` — the sum value read from the ctl column, or from the inline line. Null when the spec names no sum.
- `recon_actual_count` — our count of that data file: `rows_read`. This is every row taken from the file, before quarantine or drop. `rows_inserted`, `rows_quarantined`, and `rows_dropped` stay on the same row, so you can see what landed and what did not.
- `recon_actual_sum` — our sum of the bronze column the spec names, over that file's rows in bronze and in quarantine. Rows a `drop` rule removed are not stored, so a sum cannot include them and the row says so. Null when the spec names no sum.

The ctl is matched to the data file by `control.file_column` when the ctl has one row per file (that header holds the data file name). A ctl with a single data row and no file column applies to the one data file in the zip. More than one data file and no file column fails the recon, because the row cannot be tied to a file.

Check, after the load, on that same detail row:

- Count passes when `recon_count = recon_actual_count`.
- A declared sum passes when `recon_sum = recon_actual_sum`.
- Either miss appends a later `FAILED` row for that same path. Both the ctl value and our value are on it. `error_message` reads `recon count: ctl 1000, file 998` or `recon sum: ctl 50000.25, file 49900.25`.
- A match leaves the hook's status (`PROCESSED` or `WARNING`) and still fills the ctl value and our value, so a clean recon is visible too.

Example. The ctl `cm.ctl` has a header and one row, `row_count=1000`, `premium_sum=50000.25`, for `cm.csv`. The load read 1000 rows, quarantined 2, and inserted 998. The detail row shows `recon_source=cm.ctl`, `recon_count=1000`, `recon_actual_count=1000`, `recon_sum=50000.25`, `recon_actual_sum` equal to the sum of `premium` on those 1000 rows, `rows_inserted=998`, `rows_quarantined=2`. The count matches. The 2 quarantined rows do not by themselves fail recon.

- One row for the zip: `src_file_name` is the zip name, `src_file_path` is its path under `_unpacked/<grain>/` or `_failed/<grain>/`, status `PROCESSED`, `WARNING`, or `FAILED`. Its message starts with `archive:` so the park task does not treat it as a blocked data file. Its recon columns summarise the members (how many matched, how many did not).
- One row per data member, written by the existing hook when the pipeline read it. The file name contains the zip name. The recon task appends the row that carries the six columns.
- A zip that never extracts (corrupt, no member matched, control file unreadable) still gets the zip row and a `FAILED` member row for each file that was expected and not loaded. Counts are 0, never null. `recon_source` says what could not be read.
- Warnings already produced by the hook (rescued values, added columns, warn rules) stay warnings. A recon that matches does not clear them.

`src_object` on the zip row is the zip path. Member rows keep the path the pipeline read, including the grain folder. Park, backfill, and `expect_file` keep using that path.

## Nothing missed, nothing loaded twice

Every zip and every member ends the run in exactly one place, and that place has a `ledger_detail` row.

- Loaded member: under `raw_path/<grain>/`, status `PROCESSED` or `WARNING`.
- Failed member: under `_failed/<grain>/` when a fail rule or schema drift parked it, status `FAILED`.
- Corrupt, truncated, encrypted, nested, or already-processed zip: under `_failed/<grain>/`, status `FAILED`, counts 0.
- Successful zip: under `_unpacked/<grain>/`, with its own archive row.

A member written to `raw_path` that the pipeline did not read gets a `FAILED` row in the same run (`error_message` `not loaded: <path>`). A zip left in `inbound/` after the unpack task is the same kind of failure. Counts on those rows are 0. The job fails. No file stays on the volume without a ledger row, and no ledger row points at a path the run did not place.

A scheduled run does not load a path that is already in bronze. The first load of a new path appends, which is the tested path. A second load happens only through backfill. Backfill already deletes the earlier bronze and quarantine rows for that `_src_file_path` and keeps the new batch (`_remove` in [backfill.py](framework_lff_lib/lakeflow_framework/backfill.py)). The new rows are the only copy of that file. Other files and other dates stay. A load does not clear the whole table, or a whole date, because one file arrived. This build does not add a second delete.

## Reprocess from `_unpacked` or `_failed`

`framework_backfill` accepts the zip path, not only the extracted member.

- `mode=failed` reloads a zip whose latest ledger row is `FAILED`, from `_failed/<grain>/`.
- `mode=files` reloads a zip that succeeded, from `_unpacked/<grain>/`, or a member already extracted.

The grain folder on the zip's path is the one used again. Reprocess does not stamp a new processed date. Extract writes the members back to `<raw_path>/<same grain>/<zip>__<member>`. The existing reload then deletes that path's earlier rows and loads the file through the same rules. On success the zip sits in `_unpacked/<same grain>/`. A zip that fails again sits in `_failed/<same grain>/`. Both moves write a new ledger row, so the reprocess is accounted the same way as the first run.

## What is not in this build

Passwords, nested zips, and a new load method. SFTP fetch stays out. The frozen `cloud_files` methods stay frozen. No new registry writer and no new metadata table. The only DDL change is the six recon columns on `ledger_detail`, its archive twin, and `v_ledger_detail`. The schema-evolution modes, the quarantine actions, the backfill modes, the checkpoint, and the clustering are not rewritten.
