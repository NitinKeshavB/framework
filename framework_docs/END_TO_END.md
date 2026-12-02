# Lakeflow framework, end to end

The whole path in this repository, from a spec to a registry row. A team adding a table needs only the first section. The rest is for maintainers. The same flows are drawn, with every table's columns and keys, in [ARCHITECTURE.md](ARCHITECTURE.md#flows) and [its data model](ARCHITECTURE.md#data-model).

## What a team does

1. Add a table spec under `framework_ingestion/sources/<source_system>/<project>/`, or directly under `sources/<source_system>/` when no project is bringing it in. `./run.sh new-table` writes it from a template. A new source system needs its `source.yaml` first (`./run.sh new-source`).
2. Replace every `TODO`, then run `./run.sh generate`.
3. Open a pull request. The source system's owner reviews it, since every table in a delivery shares one pipeline.
4. Silver, gold, or a data product: add it to a project's `project.yaml` under `framework_curation` and run `./run.sh projects:generate`.

CI runs `./run.sh lint:ci` (Ruff `E,F,I,B,S,UP` plus hygiene and local generate hooks), mypy on `framework_lff_lib/lakeflow_framework/`, `test:quick`, `generate:check`, and `projects:check`. See [MAINTAINERS.md](MAINTAINERS.md#pre-commit). None of them start a cluster.

## What `generate` produces

For each delivery of each source system, from the specs alone:

- `.build/pipelines/<source_system>_<delivery>.py` calls `build_pipelines([...])` once, with every table in that delivery. The specs come from the delivery's manifest; only a pipeline without one reads the registry, in one query.
- `.build/resources/<source_system>_<delivery>.pipeline.yml` is one serverless Lakeflow pipeline (regenerated on deploy; not committed).
- `.build/resources/<source_system>_<delivery>.job.yml` is one job (see [What a delivery job does](#what-a-delivery-job-does) for its tasks). A delivery with a schedule uses its cron. A file delivery without one fires on files landing in its volume.
- `.build/manifests/<source_system>_<delivery>.json` is the compiled delivery config the pipeline reads via `lff.manifest`.
- `SOURCE_MAP.md` shows the same model as a diagram and tables (committed; `generate:check` drifts this only).

Generated files start with a marker line. `generate` rewrites them, deletes ones no source asks for, and never touches a file without the marker. `bundle:validate` and `bundle:deploy` run it first, so the map, the pipelines, and the jobs cannot disagree with the specs.

## What deploy does

Definitions change only when specs change, and specs change only at deploy, so the registry is written then.

1. `bundle:deploy framework_bundle` runs `framework_ddl`, which creates or migrates `framework_meta` and the run tables and views, then `framework_system_views`, which creates the cost and observed lineage views only when the target sets `system_views` to `true`.
2. `bundle:deploy framework_ingestion` regenerates, uploads the bundle, and runs `registry_sync`. Its one task validates every spec under the target catalog and:
   - writes each source system, schema, workflow, pipeline, dataflow, flow, securable, link, and column into `asset_registry` and `asset_registry_current`, and retires what the bundle no longer defines. An unchanged definition is not a new history row. A table or pipeline another owner holds is refused and recorded in `ownership_refusals`;
   - sets the column comments in Unity Catalog, and would set the schema, table, and column tags (see [Unity Catalog tags](#unity-catalog-tags)), but phase 1 parks the tags: tag policies on the same keys refuse the deploy identity. Declared tags stay in the registry and in `v_metadata_drift`. Set `APPLY_TAGS` in `unity.py` once the account grants assignment (or drops the policies).

If `registry_sync` fails, the deploy command fails.

Every framework job task writes timestamped log lines to its run's output: the arguments it ran with, each step with its start, end, seconds taken, and the error that ended it, and what it decided. `framework_ddl` logs each statement and its time, or that the SQL was already applied. `registry_sync` logs the definitions it found by kind, each new or changed one, each refusal with the owner that holds the name, each retired definition, each Unity Catalog change, and each schema or table not yet created. `framework_runs` logs the read window, the runs read per job, and any registered workflow whose job it cannot see. `framework_optimize` logs the files each `OPTIMIZE` removed and added, and how many hot rows each archive move transferred. `framework_backfill` logs the request and its outcome (a dry run lists the files), with a `WARNING:` line for each problem. The delivery job's own `park_failed_files` and `infer_columns` tasks log plain lines (no timestamps): the ledger rows they wrote, the files each table moved, and what each table's columns did.

## What a delivery job does

A delivery job's main task is **refresh_pipeline**. `generate` adds another task only when a table in the delivery needs it, so a job may have just this one:

| Task | Added when | What it does |
| --- | --- | --- |
| `refresh_pipeline` | Always | Runs one update of the delivery's pipeline. |
| `park_failed_files` | A file table has a `fail` rule, or `schema_evolution: fail` | Runs even when the refresh failed (`run_if: ALL_DONE`). It first writes this update's ledger rows if the event hook was cut off, then moves each blocked or drifted file to `<volume>/_failed/` (see [Blocked and parked files](#blocked-and-parked-files)). |
| `infer_columns` | A table declares no `columns` | Registers bronze's columns in the registry after the first load, marked `source = inferred`. It never fails the job; a table already registered costs one `SELECT`. |
| `infer_columns_refresh` | A table declares no `columns` and sets `schema_evolution: add_new_columns` | The same, after every run, so the registry follows the columns bronze gains. |
| `batch_load` | A frozen `copy_into` or `ctas` table | Runs before the refresh. Validation rejects these methods today. |
| `unpack_zips` | A table has a `source.zip` block | Runs before the refresh. Extracts each waiting zip into `<raw_path>/<grain>/` and records it (see [Zipped deliveries](#zipped-deliveries)). When zips failed and none could be taken, it fails and the pipeline does not run. |
| `reconcile_zips` | A table has a `source.zip` block | Runs after the refresh and `park_failed_files`, whatever happened (`run_if: ALL_DONE`). Compares each file's control count and sum with what the pipeline read, records it, and fails the job when any zip of the run failed. |

The pipeline records its own loads: an event hook inside it writes, once per update, one `load_ledger` row per registered dataflow and one `ledger_detail` row per file (or curated input), from that update's events (AUTO CDC upserts/deletes when `num_output_rows` is absent). A table with no progress, or one whose spec could not be registered, is **FAILED** with the error. Every count is a number: a load that failed or read nothing has 0, never NULL. If the pipeline is shut down before the hook finishes, the job's `park_failed_files` task (when the job has one) or the hourly `framework_runs` writes the missing update from the event log. All of it is insert-only (no MERGE); `v_ledger` / `v_job_runs` keep the latest `recorded_at` per key. Use `v_ledger` for recon, `ledger_detail` for what happened to each file, and `v_load_failures` for what failed and why. To resume after a failure: fix the cause, then **Repair** the failed Databricks job run (failed tasks only); Auto Loader continues from its checkpoint, so **a file that was read is not read again**: to load a blocked file, fix it and run `./run.sh backfill`. The job writes no definitions to the registry, except the inferred columns of a table whose spec declares none (`infer_columns`, through the same `append_definitions` as `registry_sync`).

The pipeline reads its delivery from the deployed bundle. The generated pipeline sets `lff.manifest` to a compiled JSON under `.build/manifests/` (legacy `lff.specs` still works) and `lff.catalog` to the target catalog; `build_pipelines` validates with `validate_configs`. A pipeline id missing from the delivery is an error. A pipeline without either setting falls back to reading `framework_meta.v_asset_registry_current`.

Whether a run succeeded and how long it took come from the Jobs API and the pipeline event log. The hourly `framework_runs` (its schedule is deployed paused in phase 1; see [MAINTAINERS.md](MAINTAINERS.md#deploy)) records them into `job_runs`, `job_task_runs`, and `pipeline_updates`. Read them through `v_job_runs`, `v_job_task_runs`, `v_pipeline_updates`, and `v_job_status`. Row counts for recon are in `v_ledger`. Cost needs the optional system views.

## How each kind loads

Each table reads its source once, into a private `<pipeline_id>_staged` table that is not published to Unity Catalog. A pipeline cannot send one read to two tables, and a temporary view runs again for every dataset that reads it, so the staging table is what lets bronze and quarantine share one read. It adds `_dq_failed_rules`, the names of the rules the row failed, so each rule is evaluated once per row, and (for files) `_dq_result`, what those failures mean for the row: `fail`, `quarantine`, `drop` or `pass`. Both are stored with the row, so changing a rule affects only files read from then on. Nothing is dropped with `expect_or_drop`. A rule with `enabled: false` is registered but not evaluated.

- **Bronze** holds the rows whose result is `pass`, without the two rule columns, and without any row of a file that broke a `fail` rule. An append table with no `fail` rule reads the staging table directly. Auto CDC (`dedup: true`, `scd1`, `scd2`, or a database `merge`) needs a named source, and a table with a `fail` rule must leave a blocked file out, so those tables read the `<pipeline_id>_valid` temporary view, which also casts the sequence column.
- **Quarantine** holds the rows whose result is `quarantine` or `fail`, with the rule names in `failed_rules`. A blocked file's good rows are not here: they are read and dropped. Quarantine is optional: a spec with no `rules` and no `quarantine:` block has no quarantine table, and the framework's own checks then only warn (a row with a null key in an Auto CDC table is dropped). See [QUALITY_RULES.md](../framework_ingestion/QUALITY_RULES.md#what-happens-to-a-row-that-fails-a-rule).
- **`ledger_detail` per file.** The event hook writes one row per file. For a table with no `fail`, `drop` or `warn` rule of its own it counts each file's rows from bronze and quarantine (by `_batch_id` and `_src_file_path`), so no extra table is needed. A table with any of those rules gets the published `<pipeline_id>_files` dataset (`pipeline.has_file_counts`), one row per file of the run, because a dropped row, a blocked file's good rows, and a row a `warn` rule kept cannot be counted from bronze. A file with rows kept by a `warn` rule, or with values in `_rescued_data`, is `WARNING`.
- **A `fail` rule blocks the whole file.** One row that breaks it keeps every row of that file out of bronze. Its bad rows are in quarantine, the file is `FAILED` in `ledger_detail` with exact counts (80,000 read, 3 quarantined, 79,997 dropped), the table's `load_ledger` row is `FAILED`, and the update and job fail. The other files load and are `PROCESSED`. `<pipeline_id>_files` holds the file back, and `<pipeline_id>_blocked_check` (private, only for a table with a `fail` rule) fails the update after bronze and quarantine finish, so the file is already marked read and is not picked up again. The `park_failed_files` task then moves the blocked file to `<volume>/_failed/`, which no table reads.
- When `source.expect_file` is on, the hook also lists the volume and compares it with the run, so a run with no file, or a file with no rows, is recorded `FAILED` in the ledger while the job succeeds.

The cost is one extra Delta write of every row, the staging table's storage, and a small grouped read of this run's rows for the per-file view. It is cheaper than listing and parsing the files, or querying the database, a second time.

Each rule is also a warn expectation on the staging table, `NOT array_contains(_dq_failed_rules, '<rule>')`, so pass and fail counts reach the pipeline event log without evaluating the rule again.

**Reloading files.** The `framework_backfill` job (`./run.sh backfill`) reloads files of one table, or refreshes the whole table. It loads the table's spec from the registry and runs the same staging step as the pipeline (`pipeline.stage_frame`), so rules, rule actions, audit columns and ledger match a normal load. A reloaded file's earlier rows are removed from bronze and quarantine first, so nothing is duplicated. `table` is the bronze table's full name (or its pipeline id). It lists what it would do and changes nothing until `dry_run=false`. The modes:

| Mode | Reads |
| --- | --- |
| `files` | The named files, by full volume path or bare name. With no files it reads every file in the table's folder, which needs `confirm=true`. A named file parked in `_failed` or `_backfilled` is moved back first. |
| `dates` | Files that arrived between `date_from` and `date_to` (UTC). Never looks in `_failed`. |
| `failed` | Every file whose latest `ledger_detail` status is `FAILED`, or only the named ones. A named file that did not fail refuses the whole run. |
| `rescue` | The named files again, once the table has gained the columns they had rescued into `_rescued_data`. A column the table still lacks goes back into `_rescued_data`, with a warning. |
| `full_refresh` | Every file, through a full refresh of that table in its own pipeline. Needs `confirm=true`. Files in `_backfilled` are moved back first. The job waits for the update (up to 6 hours), then parks what it blocked. |

`on_fail` (`quarantine`, `drop`, `warn` or `fail`) judges the reloaded files by that one action instead of the table's own, for this run only; `full_refresh` refuses it. A file still blocked is recorded `FAILED`, parked again, and the run goes on with the next file and ends successfully with a `WARNING:` line. A named file that is not there, a file with no rows, and a date range with no file are recorded `FAILED` the same way. A backfill writes `load_kind = backfill`. Backfill by file needs an append `volume_files` table: a table that keeps history by key, or a database table, takes only `full_refresh`. A backfill does not touch the pipeline's checkpoint, so a file it loaded that the pipeline has not read yet is moved to `<volume>/_backfilled/`, where the next regular run does not see it. The full rules are in [QUALITY_RULES.md](../framework_ingestion/QUALITY_RULES.md#reloading-files-backfill).

| Kind and method | Reads | Quarantine | Bronze |
| --- | --- | --- | --- |
| Files, `volume_files` | Auto Loader on the raw volume path, once, into a private staging streaming table. No checkpoint or `schemaLocation` is set; the pipeline owns that state. | Streaming table of failing rows | Streaming table of passing rows, or Auto CDC on the keys when `dedup: true` |
| Database, `snapshot` | The foreign-catalog table, in batch, once, into a private staging materialized view | Materialized view of failing rows | Materialized view of passing rows |
| Database, `merge` | The same | Materialized view of failing rows | Streaming table updated by `create_auto_cdc_from_snapshot_flow` on `primary_keys` |
| Cloud files, `autoloader` | Auto Loader once into a raw streaming table. The projection, including `_src_file_path`, `_src_file_name`, `_src_row_hash` and `_ingest_timestamp`, is applied on that read. | Streaming table, read from the raw table | Streaming table read from the valid view, or Auto CDC from that view when `dedup: true` |
| Cloud files, `copy_into` | `COPY INTO` a raw table (`force = false`) before the pipeline | Streaming table | Streaming table |
| Cloud files, `ctas` | `CREATE OR REPLACE TABLE` raw | Materialized view | Materialized view |

The three cloud-files rows are frozen. The code is kept and tested, but validation rejects these methods until they run end to end on serverless.

Every published table gets a comment, `table_properties` (`quality` and `lakeflow_framework.pipeline_id`), and liquid clustering: `cluster_by_auto`, unless the spec sets `raw_to_bronze.bronze.cluster_by` (up to four columns). An Auto CDC bronze clusters on its first four primary keys by default. Turn on predictive optimization for the catalog once (`ALTER CATALOG <catalog> ENABLE PREDICTIVE OPTIMIZATION`, which needs the catalog owner); it runs `OPTIMIZE` and `VACUUM` on these tables.

Auto Loader on CSV, delimited text, and JSON gets `cloudFiles.schemaHints` from `columns`, so the declared columns land typed and the first run does not sample files to infer them. A value that does not parse lands in `_rescued_data`, and the `schema_conformance` check judges the row by `on_fail` (quarantine by default; only a warning for a table with no quarantine). With no `columns`, `source.infer_schema` chooses: `typed` (the default) lets Auto Loader infer types, `strings` keeps every column a string. Without file events Auto Loader lists the directory; point `raw_path` at the narrowest folder. Once file events are enabled on the external location behind the volume, set `source.file_events: true` to use `cloudFiles.useManagedFileEvents`.

Excel works with Auto Loader and CTAS but not `copy_into`. `dedup: true` (or `raw_to_bronze.load_type: scd1` or `scd2`) needs `primary_keys` and `watermark_column`. `scd1` and `dedup` use `stored_as_scd_type` integer `1`: the latest row for each key wins. `scd2` uses `2` and keeps every version. The watermark must be in `columns` with its type. Files land it as a string, so the valid view casts it before Auto CDC orders on it, and a null or uncastable watermark goes to quarantine. Keys also generate not-null rules when dedup is off.

### Blocked and parked files

Two folders at the root of each volume hold files the pipeline must not read: `_failed` (a file a `fail` rule blocked, or a file `schema_evolution: fail` stopped) and `_backfilled` (a file a backfill loaded). A file keeps its path below the volume: `<volume>/invoices/a.csv` is parked as `<volume>/_failed/invoices/a.csv`, and a second file of the same name gets a timestamp suffix. Auto Loader and `volume_listing` skip a folder whose name starts with an underscore, and validation refuses a spec that would read one. The pipeline sets `ignoreMissingFiles`, so a file moved after Auto Loader listed it does not fail the next run.

`park_failed_files` moves a file when its latest `ledger_detail` row is `FAILED` with `blocked by fail rule` or `schema drift` (last 30 days), or when the table's `<pipeline_id>_files` says the latest run blocked it. Running it again moves nothing more. It needs write access to the volume.

To recover a parked file:

1. Find it: `SELECT * FROM framework_meta.v_load_failures` or `v_ledger_detail WHERE status = 'FAILED'`. The `error_message` says which rule blocked it, or which columns were new and what to add to the spec.
2. Fix the cause: the data (the file where it sits in `_failed`), the rule, or the spec. Deploy if the spec changed.
3. Run `./run.sh backfill <target> <profile> table=<table> mode=failed dry_run=true` (add `files=<path>` for one file; the path in `_failed` or the one it had before both work). Check the list, then run it again with `dry_run=false`.
4. To load a blocked file's good rows without fixing the bad ones, add `on_fail=quarantine`: its bad rows go to quarantine, the rest load.

A file that is still blocked is parked again and the job output names it.

### Zipped deliveries

A file table whose files arrive inside zips sets `source.zip`:

```yaml
source:
  raw_path: gl/
  format: delimited
  delimiter: "|"
  # quote: "'"                 # " | ' | none | double | single. Omit: the reader keeps its default
  # escape: none               # one character, or none ("" or '' writes the quote twice)
  # escape_any: false          # true: that character escapes the next character
  zip:
    glob: "ABS_*.zip"                       # the zips, in <volume>/<folder>/
    members: "ABS_BCAB_GRP_PRD_{token}.dat" # this table's files in a zip
    folder: inbound                         # the default
    on_fail: continue                       # or block_zip
    control:
      where: file                           # file, inline, or none
      file: "ABS_BCAB_GRP_PRD_{token}.ctl"  # {token} pairs a file with its control file
      count: RECCOUNT                       # header names in the control file
      sum: RECSUM
      sum_column: amount                    # the bronze column summed for sum
      delimiter: "|"
      next_run: proceed                     # or hold
```

- **Where each file goes.** `unpack_zips` writes each member to `<raw_path>/<grain>/<member>`, to a hidden name first and renamed when complete. The zip moves to `<volume>/_archive/<grain>/` with `<zip>.json`, which holds each file's recon. The grain is the run's clock in UTC: `yyyymmddhhmi` for a delivery that runs more than once a day or on file arrival, `yyyymmdd` for one that runs daily, and `yyyymm` for one that runs monthly. The table reads only files that match `<members>`, so a control file is never loaded. A delivery of only zip tables watches the zip folder, so the files it extracts do not start the job again.
- **What fails a zip before the pipeline.** A corrupt, truncated, or encrypted zip, or one that holds a zip, fails. So do a missing control file (`recon file missing: <name>`), a control file with no data file, several control rows that `control.file_column` does not tie to files, and a count or sum that is not a number. Nothing from that zip is written, for any table, and it moves to `<volume>/_failed/<grain>/`. A zip whose name was extracted before is never extracted again (`already processed`): reload it with backfill.
- **The sum column must be there.** With `control.sum`, a data file without `sum_column` (looked for in the header line, the declared position, the first json record, or the parquet/avro schema) fails the whole delivery before anything is written: `recon sum column <name> is not in <file>`.

Which combination to copy is in [zip_formats](../framework_examples/zip_formats/README.md#acknowledgement-files-and-plain-inbound-files). Each spec there opens with the files that land in `inbound/` and how to use it:

| Sender gives | Spec |
| --- | --- |
| Zip, a `.ctl` per data file, and `<zip name>.OK` beside the zip; the sum is `TWBTRG` | `ackdemo_bpc_ctl_ok` |
| Zip, no recon, one `<zip>.OK` | `ackdemo_zip_delivery_ok` |
| Zip, a trailer line, and one `.OK` per data file | `ackdemo_zip_data_ok` |
| Zip, one manifest `.ctl`, acknowledged by `<zip>.done` | `ackdemo_zip_manifest_done` |
| Zip, no control file and no companion | `ackdemo_zip_regular` |
| Plain `TI_*AU.csv` and `TI_*AU.csv.OK` | `ackdemo_ti_csv_ok` |
| Plain csv, a trailer line, and a `.OK` | `ackdemo_ti_csv_trailer_ok` |
| Plain fixed-width file, a header recon line, no companion | `ackdemo_inbound_fixed_first` |
| Plain parquet and a `.ok` | `ackdemo_inbound_parquet_ok` |
| Any format, no recon record and no companion: the recon is the row count. Quarantine is the rules on the same spec | `ackdemo_inbound_rowcount` (parquet; change `format`) |
| Plain csv, no recon record and no companion | `ackdemo_inbound_regular` |
| Plain csv with no extension, recon on the last row, and `<file>.OK` (`finmwbnr.20260425.160032`) | `ackdemo_finmwbnr_csv_last` |
| The same, recon on the first row | `ackdemo_finmwbnr_csv_first` |
| The same as a delimited file, recon on the last row | `ackdemo_finmwbnr_delimited_last` |
| The same as a delimited file, recon on the first row | `ackdemo_finmwbnr_delimited_first` |

- **Acknowledgement files.** `zip.acknowledge` waits for `<zip name>.OK` beside the zip. `inbound.acknowledge` waits for `<data file name>.OK`. The companion is never inside the zip. `suffix` changes `.OK` and is matched in any case. While it is missing and less than `wait` (`30m`, `2h`, `1d`) has passed since the delivery arrived, each run writes a WARNING row `archive: waiting: ...` and leaves the delivery in place. After `wait`, the row is FAILED `archive: acknowledgement missing: ...` and the delivery moves to `_failed/<grain>/`. A delivery taken moves with its `.OK` and its row ends `acknowledged by ...`. A backfill does not wait. With no `acknowledge` nothing waits.
- **Recon before the write.** A control count or sum is compared to the file before the file is renamed into the path the pipeline reads. A miss moves the delivery to `_failed/<grain>/`, writes nothing to bronze, and records FAILED on `load_ledger` and `ledger_detail` with both figures. A `string` sum column is cast to decimal for the check and is still stored as text. Zip, member, and control-file names match in any case.
- **Quotes and escapes.** `quote` is `"`, `'`, `none`, `double`, or `single`. `escape` is one character, or `none` so a quote inside a field is written twice (`""` or `''`). `escape_any: true` makes that character escape the next character, not only a quote. Omit them and each reader keeps its default. On `csv` and `delimited` they change the load and the recon split. On `text` and `fixed_width` they split a control or inline line, and the bronze line stays as written. On `json`, `quote: "'"` allows single-quoted strings and `escape_any` allows a backslash before any character. `parquet`, `avro`, and `excel` refuse them. The same settings apply to a plain file, a zip member, and an inbound file, and to the control file.
- **Plain files with the same checks.** `source.inbound` takes plain files (no zip) from the inbound folder: `glob` names the files, and `control` (`inline` or `none`) and `acknowledge` work as for a zip. A file is renamed into `<raw_path>/<grain>/<file name>`, not copied (copied only when an inline line is left out), and recorded like a zip, with its manifest at `_archive/<grain>/<file name>.json`. A file two inbound tables match is refused and left in place.
- **`control.where`.** `file`: a control file in the zip, with a header. `inline`: the `first` or `last` line of the data file (csv, delimited, text, or fixed width), which is left out of the file written; `count` and `sum` are a field number from 1, or a header name. `none`: the rows loaded are the recon.
- **`next_run`.** `proceed` takes the next zips as usual. `hold` takes no other zip for that table while a zip's latest row is FAILED. The others stay in the zip folder with `held: waiting for <zip>`, and the job fails until the failed zip is reloaded and reconciles.
- **`on_fail`.** `continue` keeps the files that reconciled. `block_zip` takes every file of a zip with any failed file out of bronze and quarantine and records each one FAILED.
- **Every zip and file has a row.** The zip tasks write to `ledger_detail` under an update id starting `zip-`. A zip's row has `error_message` starting `archive:`. A file's recon row keeps the pipeline's update id, so in `v_ledger_detail` it replaces the hook's row and carries the counts and the recon together: `recon_where`, `recon_source`, `recon_count`, `recon_sum`, `recon_actual_count`, `recon_actual_sum`. A file the pipeline never read is `not loaded: <path>`.
- **Reprocess.** Run backfill with `files=<zip name or path>` (mode `files` or `rescue`), or mode `failed` with no files to take every zip whose latest row is FAILED. A corrected copy put back in the zip folder is used first, then the copy in `_failed`, then the one in `_archive`. The zip is extracted again into the grain it was first processed in, so the files keep their paths; the reload deletes those paths' earlier rows first, and only those. A file the earlier extraction had and the zip no longer has is taken out. The zip ends in `_archive/<grain>/` when it reconciles and in `_failed/<grain>/` when it does not.
- A zip table is an append load without `dedup`, so a zip can be reloaded or taken out whole. Two tables of one delivery may take different files from the same zips. `generate` refuses two whose `members` can match the same file.

### A new column in a file

`source.schema_evolution` (csv, delimited, text, fixed width, json, parquet, avro, and excel) sets what Auto Loader does with a column the table does not have (`cloudFiles.schemaEvolutionMode`):

- `rescue` (the default): its values go to `_rescued_data`, the row loads, and the file is `WARNING` in `ledger_detail`, naming the columns (`new_columns`, a warn-only check whatever `on_fail` says). To make them real columns later, add them to the spec, deploy, run the regular job once, then backfill the files with `mode=rescue`.
- `add_new_columns`: the table gains the column, and the run's files are `WARNING`, naming each added column and its type. `infer_columns_refresh` registers it. `generate` warns unless the table sets `infer_schema: strings` or declares its columns.
- `fail`: the update stops and nothing of the run loads. The load is `FAILED` with `schema drift: ...`, which lists the new columns with the types the file was read as. The job parks the file. Add the columns to the spec, deploy, and backfill with `mode=failed`.
- `none`: the column is ignored.

A value that does not fit a column the table has also goes to `_rescued_data`, and the `schema_conformance` check judges it by `on_fail`. A reload does not fix that: change the type and run `full_refresh`, or keep the column a string. See [QUALITY_RULES.md](../framework_ingestion/QUALITY_RULES.md#a-column-that-appears-in-a-file).

## Data quality

Rules in the spec become SQL predicates before a cluster starts.

- A declared rule is the expression you wrote.
- Each primary key gets `column IS NOT NULL`.
- Each declared type gets `TRY_CAST(column AS type) IS NOT NULL OR column IS NULL`, so a null is not also a cast failure.
- Auto Loader on CSV, delimited text, JSON, and text adds `schema_conformance`: nothing in `_rescued_data` belongs to a column the table has.
- With `schema_evolution: rescue` (CSV, delimited text, JSON), `new_columns` adds: nothing in `_rescued_data` is a column the table lacks. It only ever warns.

A declared rule takes the action its spec gives (`on_fail` on `raw_to_bronze` or on the rule, `quarantine` by default). The checks the framework adds follow `raw_to_bronze.on_fail`, or only warn when the table has no quarantine. A rule with `enabled: false` is not compiled into the run. A NULL predicate counts as a failure: `COALESCE((predicate), false)`. Quarantine rows carry `failed_rules`, the names of every predicate that failed.

## The registry

Core registry tables in `<catalog>.framework_meta`: SCD2 `asset_registry` (every version, with stable `asset_id`), `asset_registry_current` (one row per key), and insert-only `ownership_refusals` for definitions another owner already holds. `registry_sync` writes them at deploy, and the deploy fails if it fails, so the deployed configuration is always in the tables. The DDL lives in [framework_bundle/sql/framework_meta.sql](../framework_bundle/sql/framework_meta.sql) and ships as package data for wheel installs. Until go-live, a table change means dropping the schema and deploying again. See [MAINTAINERS.md](MAINTAINERS.md) and [META_MODEL_REVIEW.md](META_MODEL_REVIEW.md).

`framework_ddl` records the hash of the SQL it applied in `framework_meta.ddl_applied`. A deploy that brings the same SQL finds the hash and stops after that one lookup. A deploy that changes the SQL file runs every statement again; they are all idempotent. To reapply unchanged SQL, for example after a view was dropped by hand, delete the rows from `ddl_applied` or run `apply_ddl.py` with `force` as its third argument. `framework_system_views` uses the same table for its own file.

`asset_registry` catalogs every definition the job syncs. Each row keeps the definition as `config_json`, the text its `content_hash` covers, and as `config`, the same document parsed to `VARIANT`; the views read `config:path`.

| Kind | What it is |
| --- | --- |
| `source_system` | One `source.yaml`: domain, owner email, source kind, engine, foreign catalog, raw volume, and each delivery with its schedule or trigger and job name. |
| `schema` | A `<catalog>.<schema>` the source reads or writes, with its layers and the tags set on it. |
| `workflow` | The delivery job. `config_json` lists every `pipeline_id`, every requester, the source system and kind, and the delivery's schedule or trigger. |
| `pipeline` | One table load. Holds the canonical spec and compiled quality rules. |
| `dataflow` | Raw path or table, bronze, and quarantine for that load. |
| `flow` | One layer: raw (volume path or table), bronze, or quarantine. |
| `streaming_table`, `table`, `materialized_view` | The securable the flow writes or rejects into. |
| `link` | Edge from the pipeline to a securable. |
| `column` | One column of a securable, with type, description, classification, and PII. |

A new version is written when that object's own hash changes. The job name is a table tag, so a job rename versions the workflow, the pipeline, and its tables, and leaves an unchanged column alone. `parent_full_name` and `relation` (`owns`, `contains`, `reads`, `writes`, `rejects_to`, `column_of`) are the edges. The layout is drawn in [ARCHITECTURE.md](ARCHITECTURE.md#registry-logical).

Every row has an **owner**: `owner_kind` is `source_system` or `project`, and `owner` is its name. Bronze rows are owned by the source system. `requested_by` is the team that asked for the table and `delivery` is how its source delivers. They are for the maps and do not affect ownership.

`ownership_refusals` holds each refused definition: the refused owner, the holder, `failure_reason`, and `content_hash`. Delivery jobs do not write registry steps.

A table whose spec declares no `columns` registers only the framework's audit columns at deploy. After its first load, the job's `infer_columns` task reads bronze's columns from `information_schema` and registers them with `source = inferred`. The next deploy keeps them (`keep_inferred_columns`), and a spec that starts declaring columns replaces them. Inferred columns are documentation: they never change how Auto Loader reads a file.

### Ownership

A pipeline or table has one owner. Before inserting, `registry_sync` looks up the current owner of each pipeline and table it deploys. If another owner holds it, the row is not inserted and a row goes to `ownership_refusals`, with the holder named in `failure_reason`. The other definitions are still written. Flows, links, workflows, dataflows, and columns follow their pipeline or table. `v_ownership_conflicts` lists a name that has two rows in `asset_registry_current`; it should be empty. Moving a table to another owner is a deliberate manual change, not something `registry_sync` allows.

### Views

| View | What it answers |
| --- | --- |
| `v_asset_registry_current` | The current definition for every object, read from `asset_registry_current`. This is what the pipeline loads. |
| `v_asset_registry_history` | Every version, with `valid_from`, `valid_to`, `is_current`, and `is_deleted`. A point in time is `valid_from <= t AND (valid_to IS NULL OR valid_to > t) AND NOT is_deleted`. |
| `v_source_systems` | Each current source system as its `source.yaml` declares it, with its deliveries. |
| `v_schemas` | Each schema a source uses, its layers, and the tags set on it. |
| `v_workflows` | Each delivery job, its pipeline ids, every requester, its source, and its schedule or trigger. |
| `v_pipelines` | Owner, requester, delivery, domain, team, technical owner, mail lists. |
| `v_dataflows` | Raw path or table, bronze, and quarantine for each table load. |
| `v_flows` | Each layer flow with relation, path, or table. |
| `v_tables` | Each securable's domain, team, technical owner, classification, PII, layer, pipeline, job, and load method. |
| `v_columns`, `v_column_history` | Current and past columns of raw, bronze, and quarantine. |
| `v_rules`, `v_rule_history` | One row per data quality rule of each table: `rule_name`, `origin` (`declared`, or `key`, `type`, `schema` for the checks the framework adds), `action`, the SQL `expression`, and `enabled` (false for a rule the spec switched off with `enabled: false`; it is registered but not run). `v_rules` has every rule the table has ever had, in its latest state: a rule removed from the spec, or commented out, stays with `enabled = false`. Filter on `enabled` for the ones that run. The history view adds `valid_from`, `valid_to` (NULL while the rule is defined as shown), `is_current` and `is_active` (defined now and enabled). Results (how many rows passed each rule) are not here; they are in the pipeline's event log. |
| `v_lineage` | Latest link per parent, child, and relation. |
| `v_ownership_refusals` | Every definition `registry_sync` refused because another owner holds the name, with the holder in `failure_reason`. |
| `v_job_status` | Each workflow and its latest run from `v_job_runs`: `RUNNING`, `SUCCEEDED`, `FAILED`, or `SKIPPED`, with the termination code. Recorded hourly by `framework_runs`. |
| `v_ownership_conflicts` | Names with more than one owner. Empty when the rules hold. |
| `v_ledger`, `v_ledger_detail`, `v_load_failures` | Per-load recon (with `source_kind` / `run_as` / `load_kind`), child file/input drill-down, and failure reasons for repair. |
| `v_metadata_drift` | Each declared schema, table, or column tag, or column comment, that Unity Catalog (`<catalog>.information_schema`) lacks or holds differently. `securable` says which. Empty once `registry_sync` has run after the schemas and tables exist. |

Example: the latest status for every billing job.

```sql
SELECT job_name, status, termination_code, run_id, started_at, run_seconds
FROM framework_meta.v_job_status
WHERE owner = 'billing'
ORDER BY job_name
```

The Jobs API and the event logs are the source for job runs and pipeline updates, and the system tables, where granted, for cost and observed lineage. The registry adds the owner, the requester, the flow graph, and the declared columns. Analysts query `framework_meta` only.

## Metrics

Pipeline event logs give row and rule counts and pipeline update states, the Jobs API gives job runs, the system tables, when granted, give cost and observed lineage, and `DESCRIBE` gives table size. Everything lands in, or is viewed from, `framework_meta`:

| Table or view | Built by | What it holds |
| --- | --- | --- |
| `<job_name>_event_log` | Each ingestion pipeline (`event_log` on the generated resource) | The pipeline's own event log, published to Unity Catalog |
| `load_ledger`, `v_ledger` | The pipeline's event hook (`pipeline_metrics`), once per update; `framework_backfill`; the job's `park_failed_files` task and the hourly `framework_runs` for an update whose hook was cut off | Central recon SoR: one row per registered dataflow; `source_kind`, `run_as`, `load_kind` (regular\|backfill\|catchup); counts always numbers (`rows_read`, `rows_inserted`, `rows_updated`, `rows_deleted`, `rows_quarantined`, `rows_dropped`, `files_read`, `files_failed`); FAILED with the error when a table fails, cannot register, has a blocked file, stopped on a new column, got no file, or got an empty file. `v_ledger` reads the hot table (about 90 days); `archive_hot` moves older rows to `load_ledger_archive` |
| `ledger_detail`, `v_ledger_detail` | The same writers | Child unit-of-work (`detail_kind=file` or `input`): status (`PROCESSED`, `WARNING`, `FAILED`), counts, rules, `error_message` (`blocked by fail rule(s): ...`, `schema drift: ...`, `file has no rows`, `file not found`, or the warning for a file with rescued values or added columns), and `load_kind` |
| `v_load_failures` | Views over loads + job/task runs | What failed and why (`failure_reason`, task, run page) for repair |
| `job_runs`, `v_job_runs`, `v_job_status` | The hourly `framework_runs` job | Append-only run events; `v_job_runs` keeps latest per `(job_id, run_id)` |
| `job_task_runs`, `v_job_task_runs` | Hourly `framework_runs` | Append-only task events; view keeps latest per `(job_run_id, task_run_id)` |
| `pipeline_updates`, `v_pipeline_updates` | Hourly `framework_runs` from `update_progress` in each `<job>_event_log` | Each pipeline update: start, end, last state, and status |
| `v_job_costs`, `v_pipeline_costs` | `framework_system_views`, only when `system_views` is `true` | DBUs and list cost per job run and per pipeline update, from `system.billing.usage` and `list_prices` |
| `v_observed_lineage` | `framework_system_views`, only when `system_views` is `true` | What `system.access.table_lineage` saw each bronze and quarantine table read, next to the declared raw source: `declared`, `undeclared`, or `not_observed`. The registry's link and flow rows stay the declared intent. |

Quality rules are checked on the private staging table. Pass and fail counts per rule are in the pipeline's event log (`flow_progress`), not in the ledger; the ledger has the row counts per action. Recon SoR is `load_ledger` / `v_ledger`, written by the pipeline itself.

**Reading the ledger when a job is green.** A job can succeed and its load still be `FAILED`: a table that expects a file got none, or got one with no rows (`source.expect_file`, on by default in a scheduled delivery), and a backfill that hit a blocked, missing or empty file. A job fails only when a file breaks a `fail` rule, or when something is really broken. Watch `v_load_failures` (or `v_ledger WHERE target_status = 'FAILED'`), not only the job status. The pipelines run with their own restart of a failed update turned off (`pipelines.numUpdateRetryAttempts = 0`), because a restart would find a blocked file already read and finish, hiding the failure.

Deployed job and pipeline names carry a prefix (`[dev <user>] ` in dev, `[fdh] ` in prod). `framework_runs` matches a job on its `lakeflow_framework_workflow` tag, which the generator sets to the job name, and a pipeline update on the name of the event log it is in. Prefer granting that identity `SELECT` on `system.lakeflow` so catch-up is one MERGE; without it the Jobs API fallback needs `CAN_VIEW` on the delivery jobs. The Jobs API keeps 60 days of runs, and `job_runs` keeps them after that.

**Trust model for quality rules.** Rule names are identifiers. Rule expressions are boolean SQL over that table's columns, literals, and an allow-listed function set — subqueries, comments, and DDL/DML are rejected. They still execute as the pipeline's `run_as` identity. Set `run_as` on each `source.yaml` to that source's service principal and grant it only its own raw volume, foreign catalog, and bronze schema so a careless expression cannot reach another team's data. Without `run_as`, the job runs as the deploying human.

**Per-spec isolation.** `build_pipelines` validates and registers each table on its own. One bad or missing spec is logged and skipped; healthy tables in the same delivery still load. The event hook then records that table as `FAILED` with the error that stopped it, in the same update's rows.

```sql
-- rows read and loaded for any layer (append-only ledger, not a table scan)
SELECT job_name, layer, target_table, quarantine_table, load_kind, started_at,
       rows_read, rows_inserted, rows_updated, rows_quarantined, rows_dropped, failure_reason
FROM framework_meta.v_ledger
WHERE target_table ILIKE '%finance_abs'
ORDER BY started_at DESC;
```

A delivery's pipeline does not touch the registry, so the number of jobs running at once is limited only by the workspace's pipeline quota. Its follow-up tasks (`park_failed_files`, `infer_columns`) read the table's spec from the registry, and `infer_columns` writes column rows for a table that declares none.

### Cost and observed lineage, optional

These need grants a metastore admin gives: `USE CATALOG` on `system`, and `USE SCHEMA` and `SELECT` on `system.billing` for cost and `system.access` for lineage. Hourly job-run catch-up separately prefers `SELECT` on `system.lakeflow` (falls back to the Jobs API without it). Once billing/access are granted to the deploying identity, set the bundle variable on that target and deploy `framework_bundle` again:

```yaml
targets:
  dev:
    variables:
      system_views: "true"
```

`framework_system_views` then creates `v_job_costs`, `v_pipeline_costs`, and `v_observed_lineage`. While `system_views` is `false`, its condition task skips the DDL and the run succeeds. Cost is usage at list price. Anyone who can read `framework_meta` can read these views, cost included.

## Physical layout

The tables use liquid clustering:

- `asset_registry`: `CLUSTER BY (owner, object_kind, full_name)`
- `asset_registry_current`: `CLUSTER BY (owner, object_kind, full_name)`
- `ownership_refusals`: `CLUSTER BY (full_name, recorded_at)`

Each table clusters on at most three keys.

All set `delta.autoOptimize.optimizeWrite`, and the registry tables also set `autoCompact`: they are written once per deploy, so compacting after that commit is cheap. Predictive optimization, once the catalog owner enables it, also compacts these tables in the background. A daily job, `framework_optimize`, runs `OPTIMIZE` as well, which skips files that are already a good size (its schedule is deployed paused in phase 1). `VACUUM` is not scheduled, so process history is never removed. Bloom-filter indexes are not created; liquid clustering is the prune path, and a bloom filter on every small commit is a second write.

`v_asset_registry_history` reads `valid_from` and `valid_to` from `asset_registry`, so a filter on `owner` or on the dates prunes files directly. `asset_registry_current` keeps one row per `object_kind` and `full_name`, so a pipeline id resolves to one document even when the caller does not pass the owner.

`registry_sync` writes a version when `asset_registry_current` has no row or a different hash. One `MERGE` closes the current version (`valid_to`, `is_current = false`) and inserts the new one; then the object's row in `asset_registry_current` is replaced. A retried deploy finds the same hash current and writes nothing to the history. A definition the bundle no longer deploys is retired: its version is closed, a deletion version (`is_deleted = true`) becomes current, and it leaves `asset_registry_current`. Retirement is scoped to the owners this bundle deploys (so ingestion can shard per source); a deploy with no definitions retires nothing. Deploys of one bundle run one at a time, so the last deploy wins. A run joins the definition that was active on `owner`, `object_kind`, and `full_name`, with `started_at` inside `[valid_from, valid_to)`.

To see the registry as it was at a moment:

```sql
SELECT object_kind, full_name, config, valid_from, valid_to
FROM framework_meta.v_asset_registry_history
WHERE owner = 'billing'
  AND valid_from <= TIMESTAMP '2026-11-08 00:00:00'
  AND (valid_to IS NULL OR valid_to > TIMESTAMP '2026-11-08 00:00:00')
  AND NOT is_deleted
```

Deploying the same document again does not insert. Putting an older document back in force does insert, so the days in between still resolve to the version that was active then.

## Unity Catalog tags

`registry_sync` sets the column comments (the spec descriptions) at every deploy, after it writes the registry, and is built to set the tags too. Phase 1 leaves `APPLY_TAGS` false, so tags wait for tag-policy grants, while `APPLY_COMMENTS` is true. It reads `information_schema` first and changes only what differs (with tags parked it reads only the columns view). A comment lives on the table, so a full refresh drops it: run `databricks bundle run registry_sync` to put it back.

- Each schema the source uses: `domain`, `owner`, `owner_email`, `source_kind`, `layer`, `foreign_catalog`, and `engine`, from `source.yaml`.
- Each table: `classification`, `domain`, `pii`, `data_domain`, `team`, `technical_owner`, `layer`, `pipeline_id`, `job_name`, `load_method`, `owner`, `requested_by`, and `delivery`.
- Each column: `classification` and `pii`, and `description` as its comment.
- Each generated job carries `lakeflow_framework_workflow` and the source's `domain`, `owner`, `owner_email`, `source_kind`, `delivery`, `requested_by`, and `data_domain`. The bundle deploy sets these; they are in the generated `<job>.job.yml`.

A schema or table that does not exist yet, because its pipeline has not run, is tagged at the next deploy. A tag the spec no longer gives is unset; other tags are left alone. Owner email addresses are tags, and Databricks stores tags as plain text that may be replicated across regions.

## Checked on a real workspace

Run on the development workspace, with the `abs` CSV tables (append `volume_files` loads on a schedule):

- `from pyspark import pipelines` in a serverless Lakeflow pipeline, with `expect`, the private staging table, and the event hook (`on_event_hook`) reading `flow_progress`. A pipeline's `spark.sql` accepts only `SELECT`, `DESCRIBE`, `SHOW` and `USE`, so the hook writes with the DataFrame writer.
- Auto Loader on a volume path with `_metadata.file_path`, the manifest read from `${workspace.file_path}` through `lff.manifest`, and the wheel as a dependency of the pipeline and of job tasks on serverless `environment_version` 4.
- Regular loads and backfills of CSV files, a file blocked by a `fail` rule, the backfill job with a quarantine rule, and `schema_evolution` with a rescue backfill.

None of the following has run on Databricks yet. The code assumes them:

- `create_auto_cdc_flow` and `create_auto_cdc_from_snapshot_flow`, and `stored_as_scd_type` as an integer.
- A streaming view read by name from a downstream streaming table.
- A file-arrival trigger on a Unity Catalog volume path.
- `performance_target: STANDARD` on generated and framework jobs. Every job runs `PERFORMANCE_OPTIMIZED` until go-live.
- Federated tables as a pipeline source, and `merge` as a snapshot flow.
- COPY INTO as a job statement before the pipeline.
- Excel `headerRows` and `dataAddress` without `schemaLocation`, and Excel with `rescuedDataColumn` and a `cloudFiles.schemaEvolutionMode` other than `none`.
- Parquet and avro with `rescue` as the default `schema_evolution` (Auto Loader's own default for them is `addNewColumns`), and fixed-width files sliced by `substring` with bad values and a tail kept in `_rescued_data` (run on local Spark only).
- The zip tasks on a volume: `unpack_zips` and `reconcile_zips` reading and writing through the `/Volumes` FUSE path from serverless job tasks, `{{job.run_id}}` as a task parameter, a file-arrival trigger on the zip folder, and `ledger_detail` gaining the six recon columns by `ALTER TABLE ... ADD COLUMN ... AFTER`. Unpack, pairing, inline lines, hold, reprocess and recon are tested with real zips on a local folder and the sample ABS and Club Marine files.
- `DESCRIBE DETAIL` `numRecords` on streaming tables and materialized views.
- Workspace concurrency if many pipelines run together.
- A streaming read of an event log table.
- `databricks-sdk` on serverless environment version 4 without listing it as a dependency, `WorkspaceClient()` with the job's own credentials, and `jobs.list` returning `settings.tags` without `expand_tasks`.
- The Jobs API run fields `framework_runs` reads: `state.life_cycle_state` and `result_state`, `status.termination_details.code`, `setup_duration`, `queue_duration`, `execution_duration`, and `run_duration`.
- `details:update_progress.state` on the published event log, and `dlt_update_id` in `usage_metadata` for the optional cost view.
- A condition task with a bundle variable as its left operand, and a job whose only other task is excluded finishing as succeeded.
- `ALTER STREAMING TABLE` and `ALTER MATERIALIZED VIEW` with `SET TAGS`, `UNSET TAGS`, and `ALTER COLUMN ... COMMENT` on pipeline-owned tables, and whether a later pipeline update keeps column comments it does not define.
- `ALTER SCHEMA ... SET TAGS` and `UNSET TAGS`, and `information_schema.schemata` and `schema_tags`, run as the deploy identity.
- The SCD Type 2 `MERGE` with a `UNION ALL` source and a null merge key, `LEFT ANTI JOIN` against a temporary view inside `MERGE`, and `DELETE ... WHERE NOT EXISTS` on `asset_registry_current`. The statements parse and behave as intended on DuckDB, not yet on Databricks.

If one fails, record the observed syntax here and change the single strategy or DDL statement. Do not spread a workaround across the bundles.

## Read next

- [README.md](README.md) for every YAML contract
- [MAINTAINERS.md](MAINTAINERS.md) for versioning and deploy
- [ARCHITECTURE.md](ARCHITECTURE.md) for the package boundaries
- [ROADMAP.md](ROADMAP.md) for what is next
