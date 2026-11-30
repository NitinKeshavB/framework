# Lakeflow framework

Config-driven ingestion and a metadata registry for Databricks Lakeflow. Teams add YAML, run one command, and the framework produces the pipelines, jobs, and a map. Source ingestion is shared by a domain. Silver, gold, and data products belong to projects.

## How it fits together

```mermaid
flowchart LR
  subgraph domain["Source / domain team"]
    yaml["source.yaml + table specs"] --> gen["./run.sh generate"]
    gen --> build[".build/ pipelines · jobs · lff.manifest"]
  end
  subgraph platform["Platform · framework_bundle"]
    ddl["framework_ddl → framework_meta"]
    runs["framework_runs hourly"]
    opt["framework_optimize daily"]
  end
  subgraph project["Project · framework_curation"]
    proj["project.yaml"] --> pgen["projects:generate"]
    pgen --> maps["PROJECT_MAP · jobs"]
  end
  build --> unpack["unpack_zips (zip tables)"]
  unpack --> refresh["refresh_pipeline"]
  build --> refresh
  refresh --> bronze["bronze + quarantine"]
  refresh --> recon["reconcile_zips → recon_* on ledger_detail"]
  refresh --> hook["event hook → load_ledger / ledger_detail"]
  bronze --> maps
  ddl --> registry["asset_registry"]
  hook --> views["v_ledger · v_load_failures"]
  runs --> jobViews["v_job_status · v_job_runs"]
```

Config → generate (`.build/` + `lff.manifest`) → deploy (DDL / `registry_sync`) → run (`unpack_zips` for zipped deliveries, `refresh_pipeline` + event-hook ledgers, `reconcile_zips`) → hourly `framework_runs` / daily archive (both schedules are paused until requested). Editable diagrams: [Lucidchart](https://lucid.app/lucidchart/4713f75e-9ce7-407b-a31c-5444a17b9ec9/edit).


| Folder | Role | Owner |
| --- | --- | --- |
| `framework_lff_lib` | The wheel: config validation, pipeline graph, generators, registry rows. Public names are `build_pipelines`, `build_pipeline`, `validate_configs`, `PipelineConfig`, `ConfigValidationError`, `MetadataNotFound`, and `LoadMethod`. | Platform team |
| `framework_bundle` | The deployed framework: the wheel, frozen `framework_meta` DDL, hourly `framework_runs`, daily `OPTIMIZE` / archive, and the `framework_backfill` job (reload files of any table, or refresh it) | Platform team |
| `framework_ingestion` | Source to bronze. Specs, and the pipelines and jobs generated from them. | Domain, per source system |
| `framework_curation` | One bundle per project for silver, gold, and data products, with ownership checks and maps | One project each |
| `framework_examples/ingestion` | Specs for each MVP ingestion kind: SFTP files in a raw volume, SharePoint, and a database. There is no cloud files example, because validation rejects its methods | None |
| `framework_examples/zip_formats` | Zipped deliveries: one spec per file format and recon style (control file, manifest, inline first or last line, none). Not deployed; tested | None |
| `framework_examples/format_matrix` | One spec per file format (csv, text, fixed width, parquet, avro, excel) x quarantine style x schema evolution. Not deployed; tested | None |
| `framework_examples/consumer` | The original single-bundle example. Reference only. | None |
| `framework_tests` | Package tests. They do not start Spark. | Platform team |
| `framework_docs` | Contract, end-to-end path, architecture, maintainers, roadmap | Platform team |

## What each source kind does

| Kind | Data arrives as | Raw layer | Bronze load |
| --- | --- | --- | --- |
| `sftp_files`, `sharepoint_files` | Many files | A Unity Catalog volume of files as delivered | Auto Loader reads the volume into bronze |
| `database` | Tables in PostgreSQL, Azure SQL, SQL Server, or DB2 | None. A foreign catalog exposes the database | Each table loads into bronze: `snapshot` or `merge` |
| `cloud_files` | Files on ADLS or S3 | A raw table | Auto Loader, COPY INTO, or CTAS, then bronze. Not in the MVP: validation rejects these methods |

Rows that fail a quality rule go to a quarantine table, unless the rule's `on_fail` says to drop them, only warn, or fail the load ([quality rules](framework_docs/README.md#quality-rules)). A table with no rules and no `quarantine` block has no quarantine table. Getting SFTP and SharePoint files into the raw volume is not built; it is the first phase 1 item ([ROADMAP](framework_docs/ROADMAP.md)).

## Who owns what

- A **source system** belongs to a domain. Its bronze tables are owned by the source system, never by the team that asked for them. The registry records `requested_by` beside the owner.
- A **project** owns its silver, gold, and data-product tables. A table name is owned once; another project reads it as `<project>.silver.<name>` or `<project>.product.<name>`.
- `registry_sync` refuses a definition for a table another owner holds and records a failed `ownership_check` step. `v_ownership_conflicts` stays empty.

## Add a table to a source system

```bash
./run.sh new-source finance erp erp.owner@jll.com database nightly   # new source system only
./run.sh new-table finance erp customers billing                      # 4th: the requesting project (omit it to put the spec next to source.yaml); 5th: the delivery, when the source has several
# edit sources/erp/billing/erp_customers.yaml and replace every TODO
./run.sh generate
```

`generate` validates every source and spec, then writes committed `SOURCE_MAP.md` and gitignored `.build/` artifacts (pipelines, jobs, delivery manifests). Details are in [framework_ingestion/README.md](framework_ingestion/README.md).

The generated pipeline file is one line (`build_pipelines([...])`), because the datasets are built when the pipeline runs. To read what a table's pipeline builds, run `./run.sh expand <spec.yaml> <catalog> [out-folder]`. It writes `<pipeline_id>_pipeline.py` and `<pipeline_id>_pipeline.sql` to `framework_ingestion/.build/expanded/` by default, for review only (they are not deployed). It handles append tables read from a volume that have a quarantine table. It refuses a table that keeps history by key (Auto CDC), a table with a `fail` rule, and a table with no quarantine.

## Add a project, silver, gold, or data product

```bash
./run.sh new-project finance billing_reporting reporting.owner@jll.com
# edit framework_curation/finance/billing_reporting/project.yaml
./run.sh projects:generate
```

`projects:generate` checks every reference against the ingestion bundle and the other projects, then writes `PROJECT_MAP.md` and `PROJECTS_INDEX.md`. Details are in [framework_curation/README.md](framework_curation/README.md). The transforms themselves are phase 1.

## Prerequisites before a deploy

- The catalog exists, and you can create objects in it.
- The schemas the specs name exist, for every source system: its raw, bronze, and quarantine schemas.
- For `sftp_files` and `sharepoint_files`, every raw volume the specs read exists. The file-arrival trigger needs it when the job is created.
- For `database`, the foreign catalog exists and can read the source tables.
- Something delivers the files into the raw volume.
- You are logged in: `databricks auth login --host <host> --profile <name>`.

## Deploy order

1. `./run.sh bundle:deploy framework_bundle <target> <profile>`. After the upload it runs `framework_ddl`, so the registry tables and views exist when the command returns. It then runs `framework_system_views`, which does nothing unless the target sets `system_views` to `true`; see [cost and observed lineage](framework_docs/END_TO_END.md#cost-and-observed-lineage-optional). Nothing else needs system table grants.
2. `./run.sh bundle:deploy framework_ingestion <target> <profile>`. After the upload it runs `registry_sync`, which writes every deployed spec into the registry and applies the specs' column comments in Unity Catalog (tags are not applied yet). It is the only writer of definitions, apart from the inferred columns a job's `infer_columns` task adds.
3. `./run.sh bundle:deploy framework_curation/<domain>/<project> <target> <profile>`, once projects have silver and gold resources.

`bundle:validate` and `bundle:deploy` regenerate the maps and resources first, so an invalid spec stops the run before Databricks is contacted. Both bundles use the same catalog per target, because ingestion reads the registry in the platform bundle's catalog. A delivery job refreshes its pipeline (`refresh_pipeline`), which records its own load metrics: the pipeline reads its delivery from `lff.manifest`. A job may add two tasks after it. `infer_columns` (or `infer_columns_refresh`) registers the columns of a table that declares none. `park_failed_files` runs even when the refresh failed, for a table with a `fail` rule or `schema_evolution: fail`: it records the run in the ledger if the event hook did not, and moves each blocked file to `<volume>/_failed/`. The pipeline itself does not write the registry.

## `framework_meta` data model

Editable Lucidchart (source of truth): [framework_meta ERD + taxonomy](https://lucid.app/lucidchart/4713f75e-9ce7-407b-a31c-5444a17b9ec9/edit).  
Pages: [1 · ERD](https://lucid.app/lucidchart/4713f75e-9ce7-407b-a31c-5444a17b9ec9/edit?page=page1#) · [2 · table/view lookup](https://lucid.app/lucidchart/4713f75e-9ce7-407b-a31c-5444a17b9ec9/edit?page=ejCNub9Z7cfa#). Offline catalog: [framework_meta_data_dictionary.html](framework_docs/framework_meta_data_dictionary.html).

**How ops use this:** `v_ledger` / `v_load_failures` = did last night’s tables load? `v_ledger_detail` = which file blocked? `v_flow_checkpoint` = how far has this job safely read its source? Raw facts stay in `load_ledger` / `ledger_detail` / `flow_checkpoint` / `job_runs`. After ~90 days, older load and job history moves to `*_archive` (kept for audit). Event logs live in `framework_events`.

```mermaid
erDiagram
  asset_registry ||--|| asset_registry_current : "current version"
  asset_registry_current ||--o{ ownership_refusals : "refused name"
  job_runs ||--o{ job_task_runs : "job_run_id"
  job_runs ||--o{ pipeline_updates : "job delivery"
  pipeline_updates ||--o{ load_ledger : "update_id"
  load_ledger ||--o{ ledger_detail : "update_id, dataflow"

  load_ledger {
    string layer PK
    string job_name PK
    timestamp started_at
    string update_id PK
    string dataflow PK
    string load_kind
    string target_status
    date load_date
    timestamp ended_at
    timestamp recorded_at
    string batch_id
    string job_run_id
    string update_pipeline_uuid
    string source_kind
    string run_as
    string target_table
    bigint rows_read
    bigint rows_inserted
    bigint rows_updated
    bigint rows_deleted
    bigint rows_quarantined
    bigint rows_dropped
    bigint files_read
    bigint files_failed
    string failure_reason
  }
  ledger_detail {
    string update_id PK
    string dataflow PK
    timestamp recorded_at
    string detail_kind
    string status
    date load_date
    string job_name
    string layer
    string src_file_path
    string src_object
    bigint rows_read
    bigint rows_inserted
    string error_message
    string recon_where
    bigint recon_count
    decimal recon_sum
    bigint recon_actual_count
    decimal recon_actual_sum
  }
  flow_checkpoint {
    string reader_table
    string source_table
    timestamp recorded_at
    string status
    string load_kind
    string progress_kind
    string watermark_column
    timestamp watermark_ts
    string watermark_id
    string job_name
    string pipeline_id
    string update_id
    string batch_id
  }
  ddl_applied {
    string sql_hash PK
    timestamp applied_at
  }
```

## Query views by usage

All live under `<catalog>.framework_meta`. Filter by `owner` where present. Definitions are SCD Type 2 (changed specs close the old version; removed specs get a deletion version). Events (`load_ledger`, `ledger_detail`, `job_runs`) are insert-only. A job can be green while its load is `FAILED` — watch recon, not only job status.

### Load health and repair (recon SoR)

Use these after a delivery run, before trusting bronze. Written by the pipeline event hook (near real time); not the job green light.

| View | Use for |
| --- | --- |
| `v_ledger` | Latest outcome per table load — counts, status, error (dashboards / “what failed?”) |
| `v_flow_checkpoint` | How far each incremental job has safely read its source — next run starts here |
| `v_ledger_detail` | Which file or input failed in that load — drill from a failed row in `v_ledger` |
| `v_load_failures` | Failed loads joined to job/task reasons — repair work queue |

```mermaid
flowchart LR
  fails["v_load_failures"] --> decide{"checkpoint OK?"}
  decide -->|yes| repair["Jobs Repair"]
  decide -->|reload / refresh| bf["framework_backfill · load_kind=backfill"]
  bf --> stage["same stage_frame + rules"]
  stage --> ledgers["load_ledger / ledger_detail"]
```

### Job and pipeline run status

Recorded hourly by `framework_runs` (Jobs API / `system.lakeflow` + event logs). Lag up to ~1h for run status; recon does not wait on this.

| View | Use for |
| --- | --- |
| `v_job_status` | Each workflow’s latest run: `RUNNING` / `SUCCEEDED` / `FAILED` / `SKIPPED`, termination code, run page |
| `v_job_runs` | Append-only job run history (latest per job/run via the view) |
| `v_job_task_runs` | Per-task outcomes (e.g. `refresh_pipeline`) and task `failure_reason` |
| `v_pipeline_updates` | Lakeflow update start/end/state/status + `run_as` |

### Definitions and ownership

Written only by `registry_sync` at deploy. Look up what is supposed to exist and who owns it.

| View | Use for |
| --- | --- |
| `v_asset_registry_current` | Current definition for every object kind, with owner |
| `v_asset_registry_history` | SCD2 time travel: `valid_from` / `valid_to` / `is_current` / `is_deleted` |
| `v_source_systems`, `v_schemas` | Source.yaml declaration and schemas/tags |
| `v_workflows` | Delivery jobs, pipeline ids, requesters |
| `v_pipelines` | Domain, team, technical owner, notify lists |
| `v_dataflows` | Raw path/table, bronze, quarantine per table load |
| `v_flows` | Per-layer flow with relation, path, or table |
| `v_tables` | Owner, requester, classification, PII, load method |
| `v_ownership_conflicts` | Names with more than one owner — should stay empty |
| `v_ownership_refusals` | Deploys refused because another owner holds the name |

### Columns and declared lineage

| View | Use for |
| --- | --- |
| `v_columns`, `v_column_history` | Current and past columns: type, description, tags |
| `v_rules`, `v_rule_history` | The data quality rules of each table (name, origin, action, SQL expression, `enabled`), now and with `valid_from` / `valid_to` / `is_active`. A rule with `enabled: false` is registered but not run, and a rule removed from the spec stays in `v_rules` with `enabled = false` |
| `v_lineage` | Declared pipeline → table write/reject edges |

### Optional (needs `system_views: true` or UC compare)

| View | Use for |
| --- | --- |
| `v_metadata_drift` | Declared tags/comments vs Unity Catalog `information_schema` |
| `v_job_costs`, `v_pipeline_costs` | DBUs / list cost per run or update (`system.billing`) |
| `v_observed_lineage` | Declared vs UC-observed sources (`system.access.table_lineage`) |

```sql
-- load health for a delivery (recon, not job green)
SELECT dataflow, target_table, load_kind, target_status, rows_read, rows_inserted, failure_reason
FROM aal_dev_fdh.framework_meta.v_ledger
WHERE job_name = 'abs_daily'
ORDER BY started_at DESC;

-- latest job status for every billing-owned workflow
SELECT job_name, status, termination_code, run_id, started_at
FROM aal_dev_fdh.framework_meta.v_job_status
WHERE owner = 'billing';

-- what a delivery job is supposed to load
SELECT job_name, pipeline_ids, requesters, delivery
FROM aal_dev_fdh.framework_meta.v_workflows
WHERE owner = 'billing';
```

## Work in this repo

```bash
source venv/bin/activate        # or set PYTHON to a venv's python
./run.sh install                # editable install with the dev tools
./run.sh test:quick             # package tests; no Spark
./run.sh lint                   # pre-commit: Ruff, mypy, hygiene, generate checks
./run.sh check:rules <profile> <warehouse-id> [catalog]   # run every quality rule on a warehouse before deploying
./run.sh backfill <target> <profile> table=<catalog.schema.table> mode=files|dates|failed|rescue|full_refresh [files=/Volumes/<catalog>/<schema>/<volume>/<folder>/a.csv,...] [date_from=.. date_to=..] [on_fail=quarantine|drop|warn|fail] [dry_run=false] [confirm=true]
                                # reload files of one table, or refresh it, through its own rules; a dry run unless dry_run=false
./run.sh expand <spec.yaml> <catalog> [out-folder]   # write out the Python and SQL a table's pipeline builds, for review
./run.sh generate:check         # also a local pre-commit hook when ingestion paths change
./run.sh projects:check         # also a local pre-commit hook when curation/example paths change
./run.sh clean                  # remove wheels, build output, and caches
./run.sh help                   # every task
```

`backfill` runs the `framework_backfill` job. `table` is the bronze table's full name, or its pipeline id. A file is a full volume path, or a bare file name that matches that name in any folder of the table.

| Mode | Reloads |
| --- | --- |
| `files` | The named files. With none named, every file of the table, which needs `confirm=true`. |
| `dates` | Files that arrived between `date_from` and `date_to` (`YYYY-MM-DD` or `YYYY-MM-DD HH:MM`). |
| `failed` | Files whose latest `ledger_detail` status is `FAILED`, or only the named ones. A parked file is moved back from `_failed` first, and parked again if it is still blocked. |
| `rescue` | The named files (required), read again once the table has gained the columns they rescued, to put those values back. |
| `full_refresh` | Every file, by a full refresh of the table's own pipeline. Needs `confirm=true`. |

A file's earlier rows are removed from bronze and quarantine before it loads again, so a reload never duplicates. `on_fail` judges the reloaded files by that action for this run only; it is refused with `full_refresh`, which runs the table's own pipeline. A file still blocked by a `fail` rule is recorded `FAILED` and the run goes on; it ends with a warning, not a failure. A file a backfill loads before the pipeline has read it is moved to `<volume>/_backfilled/`, so the next regular run does not read it again.

## Read next

- [framework_docs/README.md](framework_docs/README.md) for every YAML contract: `source.yaml`, table specs, quality rules, `project.yaml` (and [query views by usage](#query-views-by-usage))
- [framework_ingestion/QUALITY_RULES.md](framework_ingestion/QUALITY_RULES.md) for writing rules, rule actions, and reloading files
- [framework_docs/END_TO_END.md](framework_docs/END_TO_END.md) for the run path, quality rules, and the registry
- [framework_docs/ARCHITECTURE.md](framework_docs/ARCHITECTURE.md) for the flows, the data model of every table the framework writes, the module boundaries, and the design choices
- [framework_docs/META_MODEL_REVIEW.md](framework_docs/META_MODEL_REVIEW.md) for the frozen `framework_meta` schema, who writes what and when, and removed objects
- [framework_docs/MAINTAINERS.md](framework_docs/MAINTAINERS.md) for versioning, deploy, and what not to change
- [framework_docs/ROADMAP.md](framework_docs/ROADMAP.md) for what is built, phase 1, and what is not verified
