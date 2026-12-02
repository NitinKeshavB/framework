# Backfill, rescue, and failed-file guides

One job, `framework_backfill`, does all three. This page says which mode to pick, what to type,
and what to check after. The rules behind it are in
[QUALITY_RULES.md](../framework_ingestion/QUALITY_RULES.md#reloading-files-backfill); if the two
disagree, that page and `framework_lff_lib/lakeflow_framework/backfill.py` are right.

**Always dry-run first.** `dry_run` starts as `true`: it lists the files and changes nothing.
Read the list, then run again with `dry_run=false`.

## Job parameters

| Parameter | Mandatory? | Values | Meaning |
| --- | --- | --- | --- |
| `table` | **required** | `catalog.schema.table`, the pipeline id, or a bare table name that is unique | The bronze table. Left as the `<...>` pattern it is refused |
| `mode` | **required** | `files` `dates` `failed` `rescue` `full_refresh` | See the next section |
| `files` | **required for `files` and `rescue`**; optional for `failed`; ignored otherwise | full volume paths, comma-separated. A zip can be named by its name | Which files |
| `date_from`, `date_to` | **required for `dates`** | `YYYY-MM-DD` or `YYYY-MM-DD HH:MM`, UTC. A date alone is the start of its day; an end date includes that day | Arrival time range. For a zip table it is the processed-date folder |
| `dry_run` | optional, `true` | `true` `false` | `true` changes nothing |
| `confirm` | optional, `false` | `true` `false` | **Required `true`** for `full_refresh`, and for no selector at all (every file) |
| `on_fail` | optional, empty | `quarantine` `drop` `warn` `fail` | Judge the reloaded files by this action for this run only. Empty keeps the table's own. Refused for `full_refresh` |

```
./run.sh backfill <target> <profile> table=<id> mode=files files=/Volumes/.../a.csv,/Volumes/.../b.csv dry_run=false
./run.sh backfill <target> <profile> table=<id> mode=dates date_from=2026-11-01 date_to=2026-11-03 dry_run=false
./run.sh backfill <target> <profile> table=<id> mode=failed dry_run=false
./run.sh backfill <target> <profile> table=<id> mode=rescue files=/Volumes/.../a.csv dry_run=false
./run.sh backfill <target> <profile> table=<id> mode=full_refresh confirm=true dry_run=false
```

## Which mode?

| Situation | Mode |
| --- | --- |
| A named file was loaded wrongly, or a rule or the spec changed and some files should be judged again | `files` |
| Everything that arrived in a time window | `dates` |
| A file was blocked or failed and is now fixed | `failed` (see the third guide) |
| Rows hold values in `_rescued_data` and the table now has the column | `rescue` (see the second guide) |
| The table's structure or types changed, or everything must be rebuilt | `full_refresh` |
| The table keeps history by key (`scd1`, `scd2`) or is loaded from a database | `full_refresh` only |

What every file-level mode (`files`, `dates`, `failed`, `rescue`) does:

- **Deletes that file's earlier rows from bronze and quarantine first**, so a reload never
  duplicates. Other files and dates are untouched. Running the same backfill twice gives the same data.
- Judges the file through the table's own rules, audit columns and ledger, labelled `load_kind = backfill`.
- Moves a file the pipeline had not read yet to `<volume>/_backfilled/`, so the next regular run does
  not load it twice. A blocked file goes to `_failed/`.
- Records a missing file, an empty file, or a range with no file as `FAILED` and warns. The job still
  succeeds. Look at the task output and `v_load_failures`.

---

## Guide 1: backfill (reload files)

1. **Find the files.** The ledger lists them: `framework_meta.v_ledger_detail`, filtered on the
   table (`dataflow`) and the status or date you care about.
2. **Dry run.** Use `mode=files files=<full paths>` or `mode=dates date_from=... date_to=...`.
   The output lists what would be reloaded. A path must be inside the table's own folder; another
   table's file is refused. A bare file name matches that name in any folder of the table.
3. **Decide the action for this run, if different.** Set `on_fail=quarantine` to load a file that a
   `fail` rule blocked: its good rows load, its bad rows go to quarantine. Nothing is written to the
   registry; the next regular load judges its files as the spec says.
4. **Run with `dry_run=false`.**
5. **Check.** `v_ledger_detail` for those files: `PROCESSED` or `WARNING`, `load_kind = backfill`,
   and `rows_read ≈ rows_inserted + rows_quarantined + rows_dropped`. Spot-check bronze by
   `_src_file_path`.

`full_refresh` is different. It refreshes the table's own pipeline with a full refresh, deletes the
table's data, and reads every file again under the current rules. Use it through the backfill job,
which first brings back everything in `_backfilled`. A refresh started from the pipeline UI does not.
It also resets the change feed history, so a silver table that reads it must be rebuilt. Blocked
files are judged again and fail again unless the rule or the file changed. It needs `confirm=true`
and the job waits for the update, up to 6 hours.

A zip or inbound table: name the delivery (`files=ABS_20261101.zip`, or `files=TI_20261101060000AU.csv`
for a plain file) to take it again into the grain it was first processed in. Only that delivery's
files are replaced, its recon is checked as in a regular run, and it ends in `_archive/<grain>/`
when it reconciles or `_failed/<grain>/` when not. A backfill does not wait for a `.OK` file.

---

## Guide 2: rescue (put rescued values back into columns)

A row with something in `_rescued_data` loaded, but that part is not in a column. There are two
causes, and only one is fixed by a reload.

| Cause | What you see | Fix |
| --- | --- | --- |
| **A column the table did not have** (a new column in the file) under `schema_evolution: rescue` | `WARNING`; the new name in `_rescued_data` and in the ledger message | The steps below |
| **A value that did not fit its column's type** | `_rescued_data` holds the value; the column is NULL; `schema_conformance` fired | A reload gives the same result. Change the column to `string` in bronze and cast downstream, or fix the type in the spec, deploy, and `full_refresh` |

Steps for a new column:

1. **Give the table the column.** Declare it under `raw_to_bronze.columns` with its type, or set
   `schema_evolution: add_new_columns` (keep `infer_schema: strings` for a table with no declared
   columns). Fixed width cannot use `add_new_columns`: add the column to `fixed_columns` with a start
   and length.
2. **Deploy**, then run the regular job once so the table gains the column.
3. **Dry run:** `mode=rescue files=<full paths of the files with rescued values>`.
4. **Run with `dry_run=false`.** Each file's rows are replaced, now with the column filled and
   `_rescued_data` empty.

If the table still lacks a column the file has, the run does not stop: the file is read again, the
column goes back into `_rescued_data`, the file shows `WARNING`, and the output names the column.
Add the column and run again. A file no longer in the volume is recorded as not found.

`mode=rescue` needs a table that has `_rescued_data` (every format except `yaml`; fixed width builds
it from the line). It is not supported for `scd1`/`scd2` tables: use `full_refresh`.

---

## Guide 3: failed-file backfill

A file is `FAILED` in `ledger_detail` for one of these reasons. Fix the cause first, or it fails again.

| `error_message` starts | Cause | Fix before backfill |
| --- | --- | --- |
| `blocked by fail rule(s): <rules>` | a `fail` rule, or `on_fail: fail`, hit a row | Correct the data and resubmit, or change the rule. Or backfill with `on_fail=quarantine` to load the good rows |
| `schema drift: ...` | `schema_evolution: fail` and the file has a new column. The message gives the lines to add | Add the columns under `raw_to_bronze.columns` with their types, deploy |
| `file has no rows` | an empty file | Resubmit a file with rows |
| `recon count: ...` / `recon sum: ...` / `recon file missing: ...` | a delivery's recon did not match, or its control file was missing | Get a corrected delivery; put it back in the inbound folder (default `inbound/`) |
| `recon sum column ... is not in ...` | a data file has no column named by `sum_column` | Send the file with that column, or correct `sum_column` |
| `archive: acknowledgement missing: ...` | the `.OK` did not arrive within `wait` | Confirm with the sender, then backfill the delivery by name. A backfill does not wait for the `.OK` |
| `already processed: ...` | the same delivery name arrived twice | Rename or confirm it is a true duplicate |
| `archive: corrupt or truncated zip` / `encrypted zip` / `zip inside a zip` | the zip cannot be read | Get a good zip |

Where a failed file sits: a blocked or drifted file is moved by the `park_failed_files` task to
`<volume>/_failed/`, keeping its path below the volume. Auto Loader skips folders starting with `_`,
so it is not read again. A failed zip is in `_failed/<grain>/`. A file the pipeline already read
stays marked as read, so **the next regular run does not pick it up again**. Only a backfill does.

Steps:

1. **Fix the cause** (table above), and deploy if the spec changed.
2. **Dry run:** `mode=failed`. It selects every file whose *latest* ledger row is `FAILED`. To retry
   only some, add `files=<paths>`. For a zip table with no files named, it takes every zip whose
   latest row is `FAILED`. The dry run lists the files that would come back out of `_failed`.
3. **Run with `dry_run=false`.** Each file moves back, loads through the rules, and moves into
   `_failed` again if it is still blocked. The backfill goes on to the next file and ends
   successfully with a `WARNING:` line naming any still blocked.
4. **Check** `v_ledger_detail` and `v_load_failures`: the files should now be `PROCESSED` or
   `WARNING` with `load_kind = backfill`. `mode=failed` with nothing failed is not an error.

Notes:

- `mode=failed` is the only mode (with `mode=files` by name) that looks in `_failed`. `dates`, no
  selection, and `full_refresh` never do, so a blocked file is not run again by accident.
- A delivery taken whole can be reprocessed by name: `mode=failed files=ABS_20261101.zip`, or
  `files=TI_20261101060000AU.csv` for a plain inbound file. A corrected copy in the inbound folder is
  used first. It is taken into the grain it was first processed in, and a file the new delivery no
  longer has is taken out of the table. The `.OK` is not waited for again.
- A zip still waiting for its acknowledgement (`archive: acknowledgement missing`) stays in `inbound/` and the regular run takes it when the `.OK` arrives. `mode=failed` with no files leaves it out, so a backfill never releases a delivery without its acknowledgement; name it with `files=` if you mean to.
- With a zip table under `next_run: hold`, other zips wait until the failed one loads and reconciles.
- A job has no "succeeded with warning" status. The warning is in the task output and the ledger.

## After any backfill

| Check | Where |
| --- | --- |
| Status and counts per file | `framework_meta.v_ledger_detail`, `load_kind = backfill` |
| The run | `framework_meta.v_ledger`; `v_load_failures` for what is left |
| Rows and why they were set aside | `<bronze table>_qrntn`, column `failed_rules` |
| Where files sit | `_failed/`, `_backfilled/`, `_archive/` under the volume |
