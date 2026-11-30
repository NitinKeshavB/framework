# Roadmap

What is built, what phase 1 covers, and what has not been verified.

## Built (MVP)

| Area | State |
| --- | --- |
| Platform bundle | Registry DDL in `framework_bundle/sql/framework_meta.sql`, daily `OPTIMIZE` / `archive_hot`, hourly `framework_runs` (both schedules deployed paused in phase 1), and the unscheduled `framework_backfill`. Recon SoR is `load_ledger` / `v_ledger` from each delivery job. Ownership columns and checks. Serial `table_health` DESCRIBE loop removed — file stats are UC / predictive optimization territory. |
| Ingestion kinds | `sftp_files` and `sharepoint_files` (raw volume to bronze), `database` (PostgreSQL, Azure SQL, SQL Server, DB2 through a foreign catalog, to bronze), and the original `cloud_files` path, which is frozen: the code is kept but validation rejects `autoloader`, `copy_into`, and `ctas` until they run end to end on serverless |
| Config-driven output | One pipeline and one job per delivery, plus committed `SOURCE_MAP.md`. Job/pipeline YAML and per-delivery `manifest.json` land under gitignored `.build/` at validate/deploy. Pipeline reads `lff.manifest` (legacy `lff.specs` still works). Specs support `spec_version`, JSON Schema, `extends` profiles, and `tables:` groups. `PipelineConfig` carries a discriminated `source_options` union (`FileSourceOptions` \| `DatabaseSourceOptions`). |
| Registry | SCD2 `asset_registry` + current snapshot with stable `asset_id` (SHA-256 of source coordinates), informational PK/CHECK constraints, and `ref_*` enum tables. Ownership refusals in `ownership_refusals` (not run_ledger). Load recon: `load_ledger` (`pipeline_id` = spec, `update_pipeline_uuid` = Lakeflow UUID) written only to `load_ledger`; `v_ledger` / `v_ledger_detail` / `v_load_failures`. Job/task runs append-only. Event logs in `framework_events`. `v_metadata_drift` short-circuits while `APPLY_TAGS` is false. `archive_hot` bounds the anti-join by age. |
| Quality rules | Rule actions `quarantine`, `drop`, `warn` and `fail`, set by `on_fail` in one place (the table or each rule). A `fail` rule blocks its whole file. `enabled: false` keeps a rule registered but not run. Quarantine is optional: a spec with no rules and no `quarantine:` block has none, and the added checks only warn. `v_rules` and `v_rule_history` list every rule with its origin, action and state. A `fail` rule and a quarantine rule were run on the workspace with CSV tables; `drop` and `warn` are unit-tested. |
| File handling | `park_failed_files` moves a blocked or drifted file to `<volume>/_failed/`. `framework_backfill` reloads by `files`, `dates`, `failed`, `rescue`, or `full_refresh`, with `dry_run`, `confirm`, and a per-run `on_fail`; a file it loads before the pipeline does is set aside in `_backfilled`. `schema_evolution` is `rescue`, `add_new_columns`, `fail`, or `none` for every volume format (fixed width takes all but `add_new_columns`). Zipped deliveries: `unpack_zips` extracts members into `<raw_path>/<grain>/`, pairs control files, strips inline recon lines, holds or proceeds after a failure, and accounts for every zip in `ledger_detail`; `reconcile_zips` checks count and sum after the load, with `block_zip`; backfill reprocesses a zip in its first grain. `control` is optional. `acknowledge` waits for `.OK` companion files (of the delivery, each control file, or each data file), writes a WARNING each run until `wait` from arrival, then fails the delivery; a data file without the recon `sum_column` fails its delivery before load; `source.inbound` gives plain files the same gate, recon, and ledger rows, moved by rename. Regular loads, backfills, a backfill with a quarantine rule, schema evolution and a rescue backfill were run on the workspace with CSV tables. |
| Ledger | Per-file `ledger_detail` with exact counts from `<pipeline_id>_files` for tables with `fail`, `drop` or `warn` rules; `WARNING` for rows kept by a `warn` rule, rescued values, and added columns; `schema drift` and missing-file reasons; `load_kind` `backfill` for a full refresh that reads a file again. A cut-off update is recorded by the job's `park_failed_files` task or hourly by `framework_runs`. |
| Inferred columns | A table that declares no `columns` gets bronze's columns registered after its first load (`infer_columns`), and after every load with `add_new_columns` (`infer_columns_refresh`). |
| Unity Catalog metadata | `registry_sync` at each deploy sets schema tags from `source.yaml`, table tags from the spec and its source, column tags, and column comments, changing only what differs. Generated jobs carry the source's tags. `v_metadata_drift` and `v_observed_lineage` compare the registry with Unity Catalog and `system.access`. |
| Ownership | Bronze is owned by its source system. `requested_by` and `delivery` are recorded. `registry_sync` refuses a second owner. `v_ownership_conflicts` is empty when the rules hold. |
| Curation structure | `framework_curation/<domain>/<project>/project.yaml` with silver, gold, and data products, reference and ownership checks, `PROJECT_MAP.md` and `PROJECTS_INDEX.md` |
| Scaffolding and tools | `new-source`, `new-table`, `new-project`; `expand` writes the Python and SQL one append table's pipeline builds, for review; `check:rules` runs every rule on a SQL warehouse |
| Checks | Package tests (no Spark); pre-commit (Ruff `E,F,I,B,S,UP`, pragmatic mypy, hygiene, local generate checks); GitHub `checks` also runs `lint:ci`, mypy, `test:quick`, and the two generate checks |
| Deploy scale | Staged-view registry lookups; owner-scoped retirement + `bundle_id`; event logs in `framework_events`; per-log `pipeline_updates`; `system.lakeflow` job-run catch-up; per-spec isolation in `build_pipelines`; optional `run_as` per source + constrained rule expressions. Physical split of `framework_ingestion` into per-source bundles is the next ops step when teams need independent deploys. |

## Phase 1

**1. Lakeflow Connect ingestions.** Today the framework reads files from the raw volume and does not put them there. Phase 1 adds the managed ingestions that do: SharePoint first, then the others in scope, and SFTP with a copy job or a connector. The target is the raw volume for file kinds and bronze for managed database ingestion. The `fetch` setting in `source.yaml` is rejected until this exists; it is where a delivery will name its ingestion. Each connector should be a load strategy and a `source.yaml` rule set, as in [MAINTAINERS.md](MAINTAINERS.md#adding-a-source-kind).

**2. Silver, gold, and data products.** The structure exists: projects under `framework_curation`, references, ownership, deadlines, and maps. What does not exist is the config for a transform and a builder:

- how a silver table states its transform (SQL, columns, keys, history);
- how a gold table or data product does;
- the pipeline and job generated per project, with triggers on the tables it waits for (`table_update` with `ALL_UPDATED`), and what happens at a `deadline`;
- the registry rows for project-owned tables (`owner_kind` is already `project`).

Start with one silver and one gold example and review the shape before building. A Claude Code skill, `.claude/skills/build-ingestion-spec`, already guides users through bronze specs; extend it with the silver and gold format once it exists.

**3. Deliberately outside the framework (owned by each domain).** Schemas and the raw volume exist before a deploy. The framework does not create them. The catalog, the foreign catalogs, and the external locations also exist already.

## Write-path redesign (after append-only job runs)

**Done (A).** `job_runs` / `job_task_runs` are append-only; views dedupe by `recorded_at`. Removes MERGE conflicts under 1000 concurrent NRT writers. Keep this regardless of B/C.

**Done (B, a different way) — no bookkeeping tasks.** `record_load_metrics` and `record_this_run` are gone from every delivery job. Each pipeline records its own loads with an event hook (`pipeline_metrics`), once per update, into `load_ledger`, `ledger_detail`; the hourly `framework_runs` writes job runs and pipeline updates, and the ledger row of any update whose hook was cut off. That removes the cold start and commits of two tasks per run. A single consolidated consumer is no longer needed for recon. A job adds a task after the refresh only where a table needs it: `park_failed_files` (a `fail` rule or `schema_evolution: fail`; it also records a cut-off update at once) and `infer_columns` (a table with no declared columns).

**Optional (C) — Zerobus if per-job push stays.** If B is deferred and jobs must still report, push a few records via Zerobus Ingest instead of a Delta commit per job (~150 ms durable, ~5 s queryable). At-least-once → duplicates OK (views already dedupe). Pre-create UC managed Delta targets; grant MODIFY+SELECT **directly on the table** to the SP (schema inheritance is not enough). Check region availability first.

**Read path (requirement #5).** Materialize leaf definition views (`v_workflows`, `v_pipelines`, `v_tables`, `v_columns`) and hot ops views (`v_job_status`, `v_ledger`) as Lakeflow materialized views; keep plain views as the compatibility API. Highest-leverage read change with no API break.

**Control plane (not MVP).** Prototype Lakebase Postgres for registry lookups / concurrent small writes (real PKs, FKs, check constraints) with Delta for history/analytics. Postgres→Delta Lakehouse sync is Beta; DABs `postgres_synced_tables` not ready — drive sync from the CLI for now. Prototype before committing to Delta-only for the control plane.

## Still open from the framework review

- **Production settings.** Every bundle's `prod` target still uses the `aal_dev_fdh` catalog. Set the prod catalog before a production deploy. Set each source's `run_as` (service principal) in `source.yaml` and grant that SP only its raw volume / foreign catalog / bronze schema. The framework bundle's `prod` jobs run as a named user until phase 2 replaces it with an admin service principal; the `framework_runs` and `framework_optimize` schedules stay paused until that identity is a direct workspace member.
- **system.lakeflow grant.** Hourly `framework_runs` prefers `system.lakeflow`; grant the job identity `SELECT` on it (or keep the Jobs API fallback). Freshness of job runs is typically up to ~1 hour; load recon does not depend on it.
- **File handling not built yet.** Backfill by file name or date does not cover tables that keep history by key (`scd1`, `scd2`) or database loads (use `full_refresh` for those). The regular run's `expect_file` listing and backfill `mode=dates` still walk every grain folder of a zip table; pruning them to the current grain is not built. A "fail when more than N% of rows are bad" limit does not exist. A cut-off update's per-file counts are recovered from the run's `_batch_id`, but not when the run loaded nothing or two batches fall in its time window. A job has no "succeeded with warning" status, so a backfill's warning is in its task output and the ledger. A full refresh started outside the backfill job (the pipeline UI) does not bring back the files in `_backfilled`. `infer_columns` does not retire a column bronze has lost, and does not refresh parquet or avro tables. `expand` does not write out Auto CDC tables.
- **Large database tables.** An `incremental_column` would let a `database` load read only rows newer than the last load instead of the whole table. Not decided.
- **Archiving loaded files.** Auto Loader's `cleanSource` could move or delete files after they load. Not decided; the raw volume currently keeps every file.

## Next after phase 1

- Turn Unity Catalog tag and comment assignment back on. Set `APPLY_TAGS = True` in `unity.py` once the deploy identity can assign tags under any tag policies on the framework keys (or those policies are removed). Until then the tags are only in the registry and in `v_metadata_drift`.
- At go-live, stop dropping `framework_meta` for table changes. From then on, each change is an `ALTER` in `framework_meta.sql` that is safe to repeat, as [MAINTAINERS.md](MAINTAINERS.md) describes.
- **Before go-live:** all jobs (hand-written and generated) are temporarily `performance_target: PERFORMANCE_OPTIMIZED`. At go-live, revert to `STANDARD`: `PERFORMANCE_TARGET` in `sources.py`, the six hand-written jobs (five in `framework_ops.job.yml`, one in `registry_sync.job.yml`), and the test assertions in `test_hygiene.py`, `test_ingestion.py` and `test_metrics.py`. Then regenerate. Override per source in `source.yaml` as needed.
- **At go-live:** start bumping the wheel version (held at `0.1.19` until then) on every deploy that changes code, as [MAINTAINERS.md](MAINTAINERS.md#deploy) describes.
- Coverage reporting in CI.
- Publish the framework wheel once to a UC volume (or feed) so sharded bundles stop rebuilding it on every deploy wave.
- Dropping the legacy `project:` spelling for `requested_by` in the original example.

## Not verified on a workspace

Listed in [END_TO_END.md](END_TO_END.md#checked-on-a-real-workspace). The append CSV path (regular loads, blocked files, backfills, schema evolution) has run on the development workspace. The ones most likely to need a change are the Auto CDC calls (`dedup`, `scd1`, `scd2`, database `merge`), the file-arrival trigger on a volume, and a database source, none of which has run yet.

## Decisions already made

- The raw layer of a file source is a volume of files, not a table.
- A database loads straight to bronze; no raw table.
- The source system owns bronze. The team that asked for a table is recorded, not the owner.
- A delivery is one pipeline and one job. A second schedule is a second delivery in `source.yaml`.
- A table has one owner. Another project or team reads it.
- Specs carry no catalog; jobs pass the environment's.
- Silver, gold, and data-product transforms are phase 1, not MVP.
- Each source is read once, into a private staging table. Bronze holds only clean rows; quarantine keeps the failing rows with `failed_rules`.
- Row counts and pipeline update states come from pipeline event logs, job runs from the Jobs API, and cost, where granted, from the system tables. The registry holds definitions, owners, and job steps.
- Unity Catalog tags are plain tags, and column comments are applied with `ALTER` by `registry_sync` at deploy.
- A delivery job refreshes its pipeline, then only parks blocked files and registers inferred columns where a table needs it. A job with zip tables also extracts them first and reconciles them after.
- A zip is extracted once per name. Its files are written under the run's grain with the zip's name in front, and a reprocess writes them back to the same paths, so no new metadata table is needed: `ledger_detail` carries the recon columns. Definitions are written at deploy, and run outcomes are copied hourly by `framework_runs`.
- A blocked file is moved out of the way (`_failed`), not deleted, and comes back only through a backfill that asks for it.
