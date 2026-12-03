-- Registry for Lakeflow source systems, schemas, workflows, pipelines, flows, securables,
-- and ownership refusals. ${catalog} is replaced by the DDL task.
-- registry_sync is the only writer of definitions. It runs at deploy, so these tables change
-- once per deploy, not once per job run.
--
-- asset_registry is SCD Type 2. Each version has valid_from, valid_to, and is_current. A
-- changed definition closes its current version and adds a new one. A definition removed
-- from the bundle closes its current version and adds a deletion version (is_deleted true)
-- that stays current until the definition comes back. Nothing in it is updated except
-- valid_to and is_current, and nothing is deleted.
-- asset_id is a stable SHA-256 of source coordinates (not the display full_name), so a rename
-- is a new version of the same asset rather than an unrelated object.
--
-- load_ledger is append-only recon (sole load-grain SoR). dataflow is the spec id
-- (joins v_pipelines). update_pipeline_uuid is the Lakeflow pipeline UUID from events.
-- ledger_detail holds file (bronze) or input (curated) child rows.
-- Hot run/recon tables keep about 90 days. Forever archives use PARTITIONED BY archive_quarter.
-- job_runs / job_task_runs are append-only. Views keep latest per key.
-- ownership_refusals replaces the vestigial run_ledger / run_current step tables.
--
-- Constraints are informational PRIMARY KEY (Unity Catalog, inside CREATE TABLE) plus
-- enforced CHECK on enumerations. Delta accepts only PRIMARY KEY / FOREIGN KEY inside
-- CREATE TABLE, so each CHECK follows its table as an ALTER TABLE DROP CONSTRAINT IF EXISTS
-- + ADD CONSTRAINT pair. The pair keeps reruns idempotent and lets an enum list change.
-- CREATE TABLE IF NOT EXISTS never reshapes an existing table: a column change needs a
-- framework_meta wipe (or an explicit ALTER) before this file is deployed.

CREATE SCHEMA IF NOT EXISTS ${catalog}.framework_meta;

-- Per-delivery pipeline event logs. Kept out of framework_meta so SHOW TABLES there
-- does not grow with every job (hourly pipeline_updates and load metrics look here).
CREATE SCHEMA IF NOT EXISTS ${catalog}.framework_events;

-- The business date each delivered file's control states, written by the unpack step before the
-- pipeline reads the file. The pipeline looks it up by path and puts it on every bronze row.
CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.business_dates (
  dataflow STRING NOT NULL,
  path STRING NOT NULL,
  business_date DATE NOT NULL,
  recorded_at TIMESTAMP NOT NULL
);

-- Enumeration registration (discipline from the legacy Synapse framework).
CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.ref_object_kind (
  object_kind STRING NOT NULL,
  CONSTRAINT ref_object_kind_pk PRIMARY KEY (object_kind)
);
INSERT INTO ${catalog}.framework_meta.ref_object_kind (object_kind)
SELECT object_kind FROM (VALUES
  ('source_system'),
  ('schema'),
  ('workflow'),
  ('pipeline'),
  ('dataflow'),
  ('flow'),
  ('table'),
  ('streaming_table'),
  ('materialized_view'),
  ('column'),
  ('link')
) AS v(object_kind)
WHERE NOT EXISTS (SELECT 1 FROM ${catalog}.framework_meta.ref_object_kind r WHERE r.object_kind = v.object_kind);

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.ref_owner_kind (
  owner_kind STRING NOT NULL,
  CONSTRAINT ref_owner_kind_pk PRIMARY KEY (owner_kind)
);
INSERT INTO ${catalog}.framework_meta.ref_owner_kind (owner_kind)
SELECT owner_kind FROM (VALUES
  ('source_system'),
  ('project')
) AS v(owner_kind)
WHERE NOT EXISTS (SELECT 1 FROM ${catalog}.framework_meta.ref_owner_kind r WHERE r.owner_kind = v.owner_kind);

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.ref_relation (
  relation STRING NOT NULL,
  CONSTRAINT ref_relation_pk PRIMARY KEY (relation)
);
INSERT INTO ${catalog}.framework_meta.ref_relation (relation)
SELECT relation FROM (VALUES
  ('owns'),
  ('contains'),
  ('reads'),
  ('writes'),
  ('rejects_to'),
  ('column_of')
) AS v(relation)
WHERE NOT EXISTS (SELECT 1 FROM ${catalog}.framework_meta.ref_relation r WHERE r.relation = v.relation);

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.ref_layer (
  layer STRING NOT NULL,
  CONSTRAINT ref_layer_pk PRIMARY KEY (layer)
);
INSERT INTO ${catalog}.framework_meta.ref_layer (layer)
SELECT layer FROM (VALUES
  ('raw'),
  ('bronze'),
  ('quarantine'),
  ('silver'),
  ('gold'),
  ('product'),
  ('staged')
) AS v(layer)
WHERE NOT EXISTS (SELECT 1 FROM ${catalog}.framework_meta.ref_layer r WHERE r.layer = v.layer);

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.asset_registry (
  asset_id STRING NOT NULL,
  object_kind STRING NOT NULL,
  full_name STRING NOT NULL,
  owner_kind STRING NOT NULL,
  owner STRING NOT NULL,
  requested_by STRING,
  delivery STRING,
  parent_full_name STRING,
  relation STRING,
  config_json STRING NOT NULL,
  content_hash STRING NOT NULL,
  source STRING NOT NULL,
  bundle_id STRING,
  recorded_at TIMESTAMP NOT NULL,
  config VARIANT,
  valid_from TIMESTAMP NOT NULL,
  valid_to TIMESTAMP,
  is_current BOOLEAN NOT NULL,
  is_deleted BOOLEAN NOT NULL,
  CONSTRAINT asset_registry_pk PRIMARY KEY (object_kind, full_name, valid_from)
)
CLUSTER BY (owner, object_kind, full_name)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);
ALTER TABLE ${catalog}.framework_meta.asset_registry DROP CONSTRAINT IF EXISTS asset_registry_object_kind;
ALTER TABLE ${catalog}.framework_meta.asset_registry ADD CONSTRAINT asset_registry_object_kind CHECK (object_kind IN ('source_system', 'schema', 'workflow', 'pipeline', 'dataflow', 'flow', 'table', 'streaming_table', 'materialized_view', 'column', 'link'));
ALTER TABLE ${catalog}.framework_meta.asset_registry DROP CONSTRAINT IF EXISTS asset_registry_owner_kind;
ALTER TABLE ${catalog}.framework_meta.asset_registry ADD CONSTRAINT asset_registry_owner_kind CHECK (owner_kind IN ('source_system', 'project'));
ALTER TABLE ${catalog}.framework_meta.asset_registry DROP CONSTRAINT IF EXISTS asset_registry_relation;
ALTER TABLE ${catalog}.framework_meta.asset_registry ADD CONSTRAINT asset_registry_relation CHECK (relation IS NULL OR relation IN ('owns', 'contains', 'reads', 'writes', 'rejects_to', 'column_of'));

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.asset_registry_current (
  asset_id STRING NOT NULL,
  object_kind STRING NOT NULL,
  full_name STRING NOT NULL,
  owner_kind STRING NOT NULL,
  owner STRING NOT NULL,
  requested_by STRING,
  delivery STRING,
  parent_full_name STRING,
  relation STRING,
  config_json STRING NOT NULL,
  content_hash STRING NOT NULL,
  source STRING NOT NULL,
  bundle_id STRING,
  recorded_at TIMESTAMP NOT NULL,
  config VARIANT,
  CONSTRAINT asset_registry_current_pk PRIMARY KEY (object_kind, full_name)
)
CLUSTER BY (owner, object_kind, full_name)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);
ALTER TABLE ${catalog}.framework_meta.asset_registry_current DROP CONSTRAINT IF EXISTS asset_registry_current_object_kind;
ALTER TABLE ${catalog}.framework_meta.asset_registry_current ADD CONSTRAINT asset_registry_current_object_kind CHECK (object_kind IN ('source_system', 'schema', 'workflow', 'pipeline', 'dataflow', 'flow', 'table', 'streaming_table', 'materialized_view', 'column', 'link'));
ALTER TABLE ${catalog}.framework_meta.asset_registry_current DROP CONSTRAINT IF EXISTS asset_registry_current_owner_kind;
ALTER TABLE ${catalog}.framework_meta.asset_registry_current ADD CONSTRAINT asset_registry_current_owner_kind CHECK (owner_kind IN ('source_system', 'project'));
ALTER TABLE ${catalog}.framework_meta.asset_registry_current DROP CONSTRAINT IF EXISTS asset_registry_current_relation;
ALTER TABLE ${catalog}.framework_meta.asset_registry_current ADD CONSTRAINT asset_registry_current_relation CHECK (relation IS NULL OR relation IN ('owns', 'contains', 'reads', 'writes', 'rejects_to', 'column_of'));

-- Ownership refusals only (replaces run_ledger / run_current step tables).
CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.ownership_refusals (
  object_kind STRING NOT NULL,
  full_name STRING NOT NULL,
  refused_owner_kind STRING NOT NULL,
  refused_owner STRING NOT NULL,
  holder_owner_kind STRING NOT NULL,
  holder_owner STRING NOT NULL,
  failure_reason STRING NOT NULL,
  content_hash STRING NOT NULL,
  recorded_at TIMESTAMP NOT NULL
)
CLUSTER BY (full_name, recorded_at)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);
ALTER TABLE ${catalog}.framework_meta.ownership_refusals DROP CONSTRAINT IF EXISTS ownership_refusals_object_kind;
ALTER TABLE ${catalog}.framework_meta.ownership_refusals ADD CONSTRAINT ownership_refusals_object_kind CHECK (object_kind IN ('source_system', 'schema', 'workflow', 'pipeline', 'dataflow', 'flow', 'table', 'streaming_table', 'materialized_view', 'column', 'link'));
ALTER TABLE ${catalog}.framework_meta.ownership_refusals DROP CONSTRAINT IF EXISTS ownership_refusals_refused_owner_kind;
ALTER TABLE ${catalog}.framework_meta.ownership_refusals ADD CONSTRAINT ownership_refusals_refused_owner_kind CHECK (refused_owner_kind IN ('source_system', 'project'));
ALTER TABLE ${catalog}.framework_meta.ownership_refusals DROP CONSTRAINT IF EXISTS ownership_refusals_holder_owner_kind;
ALTER TABLE ${catalog}.framework_meta.ownership_refusals ADD CONSTRAINT ownership_refusals_holder_owner_kind CHECK (holder_owner_kind IN ('source_system', 'project'));

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.job_runs (
  job_name STRING NOT NULL,
  deployed_name STRING,
  workspace_id STRING,
  job_id STRING NOT NULL,
  run_id STRING NOT NULL,
  started_at TIMESTAMP,
  ended_at TIMESTAMP,
  status STRING NOT NULL,
  life_cycle_state STRING,
  result_state STRING,
  termination_code STRING,
  failure_reason STRING,
  trigger_type STRING,
  run_as STRING,
  setup_seconds DOUBLE,
  queue_seconds DOUBLE,
  execution_seconds DOUBLE,
  run_seconds DOUBLE,
  run_page_url STRING,
  recorded_at TIMESTAMP NOT NULL
)
CLUSTER BY (job_name, started_at)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);
ALTER TABLE ${catalog}.framework_meta.job_runs DROP CONSTRAINT IF EXISTS job_runs_status;
ALTER TABLE ${catalog}.framework_meta.job_runs ADD CONSTRAINT job_runs_status CHECK (status IN ('RUNNING', 'SUCCEEDED', 'SKIPPED', 'FAILED'));

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.job_task_runs (
  job_name STRING NOT NULL,
  workspace_id STRING,
  job_id STRING NOT NULL,
  job_run_id STRING NOT NULL,
  task_run_id STRING NOT NULL,
  task_key STRING NOT NULL,
  started_at TIMESTAMP,
  ended_at TIMESTAMP,
  status STRING NOT NULL,
  life_cycle_state STRING,
  result_state STRING,
  termination_code STRING,
  failure_reason STRING,
  recorded_at TIMESTAMP NOT NULL
)
CLUSTER BY (job_name, started_at)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);
ALTER TABLE ${catalog}.framework_meta.job_task_runs DROP CONSTRAINT IF EXISTS job_task_runs_status;
ALTER TABLE ${catalog}.framework_meta.job_task_runs ADD CONSTRAINT job_task_runs_status CHECK (status IN ('RUNNING', 'SUCCEEDED', 'SKIPPED', 'FAILED'));

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.pipeline_updates (
  job_name STRING NOT NULL,
  pipeline_id STRING NOT NULL,
  pipeline_name STRING,
  update_id STRING NOT NULL,
  started_at TIMESTAMP,
  ended_at TIMESTAMP,
  state STRING,
  status STRING NOT NULL,
  run_as STRING,
  recorded_at TIMESTAMP NOT NULL
)
CLUSTER BY (job_name, started_at)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);
ALTER TABLE ${catalog}.framework_meta.pipeline_updates DROP CONSTRAINT IF EXISTS pipeline_updates_status;
ALTER TABLE ${catalog}.framework_meta.pipeline_updates ADD CONSTRAINT pipeline_updates_status CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELED'));

-- Ops recon: did each table load succeed this run (counts, status, failure reason).
-- One row per table per update. Child ledger_detail = which file/input failed.
-- Hot ~90 days. Older rows move to load_ledger_archive for audit.
CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.load_ledger (
  layer STRING NOT NULL,
  job_name STRING NOT NULL,
  started_at TIMESTAMP NOT NULL,
  update_id STRING NOT NULL,
  dataflow STRING NOT NULL,
  load_kind STRING NOT NULL,
  target_status STRING,
  load_date DATE NOT NULL,
  ended_at TIMESTAMP NOT NULL,
  recorded_at TIMESTAMP NOT NULL,
  batch_id STRING,
  job_run_id STRING,
  update_pipeline_uuid STRING,
  source_kind STRING,
  run_as STRING,
  target_table STRING,
  rows_read BIGINT,
  rows_inserted BIGINT,
  rows_updated BIGINT,
  rows_deleted BIGINT,
  rows_quarantined BIGINT,
  rows_dropped BIGINT,
  files_read BIGINT,
  files_failed BIGINT,
  failure_reason STRING
)
CLUSTER BY (layer, job_name, started_at)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);
ALTER TABLE ${catalog}.framework_meta.load_ledger DROP CONSTRAINT IF EXISTS load_ledger_layer;
ALTER TABLE ${catalog}.framework_meta.load_ledger ADD CONSTRAINT load_ledger_layer CHECK (layer IN ('raw', 'bronze', 'quarantine', 'silver', 'gold', 'product', 'staged'));
ALTER TABLE ${catalog}.framework_meta.load_ledger DROP CONSTRAINT IF EXISTS load_ledger_load_kind;
ALTER TABLE ${catalog}.framework_meta.load_ledger ADD CONSTRAINT load_ledger_load_kind CHECK (load_kind IN ('regular', 'backfill', 'catchup'));

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.load_ledger_archive (
  layer STRING NOT NULL,
  job_name STRING NOT NULL,
  started_at TIMESTAMP NOT NULL,
  update_id STRING NOT NULL,
  dataflow STRING NOT NULL,
  load_kind STRING NOT NULL,
  target_status STRING,
  load_date DATE NOT NULL,
  ended_at TIMESTAMP NOT NULL,
  recorded_at TIMESTAMP NOT NULL,
  batch_id STRING,
  job_run_id STRING,
  update_pipeline_uuid STRING,
  source_kind STRING,
  run_as STRING,
  target_table STRING,
  rows_read BIGINT,
  rows_inserted BIGINT,
  rows_updated BIGINT,
  rows_deleted BIGINT,
  rows_quarantined BIGINT,
  rows_dropped BIGINT,
  files_read BIGINT,
  files_failed BIGINT,
  failure_reason STRING,
  archived_at TIMESTAMP NOT NULL,
  archive_quarter STRING NOT NULL
)
PARTITIONED BY (archive_quarter)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);

-- Scratch space for a backfill's Auto Loader state (schema and checkpoint).
CREATE VOLUME IF NOT EXISTS ${catalog}.framework_meta.backfill_state
COMMENT 'Checkpoints of framework_backfill runs. Safe to delete a run folder once it has finished.';

-- Ops drill-down: which files or upstream inputs were processed, warned, or blocked in a load.
CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.ledger_detail (
  update_id STRING NOT NULL,
  dataflow STRING NOT NULL,
  recorded_at TIMESTAMP NOT NULL,
  detail_kind STRING NOT NULL,
  status STRING NOT NULL,
  load_date DATE NOT NULL,
  job_name STRING NOT NULL,
  layer STRING NOT NULL,
  load_kind STRING,
  target_table STRING,
  src_object STRING,
  src_file_path STRING,
  src_file_name STRING,
  rows_read BIGINT,
  rows_inserted BIGINT,
  rows_quarantined BIGINT,
  rows_dropped BIGINT,
  failed_rules STRING,
  blocking_rules STRING,
  error_message STRING,
  recon_where STRING,
  recon_source STRING,
  recon_count BIGINT,
  recon_sum DECIMAL(38,9),
  recon_actual_count BIGINT,
  recon_actual_sum DECIMAL(38,9),
  sum_breakdown STRUCT<loaded: DECIMAL(38,9), quarantined: DECIMAL(38,9), dropped: DECIMAL(38,9), unparsable: BIGINT>,
  load_business_date DATE
)
CLUSTER BY (update_id, dataflow, recorded_at)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);
ALTER TABLE ${catalog}.framework_meta.ledger_detail DROP CONSTRAINT IF EXISTS ledger_detail_status;
ALTER TABLE ${catalog}.framework_meta.ledger_detail ADD CONSTRAINT ledger_detail_status CHECK (status IN ('PROCESSED', 'WARNING', 'FAILED'));
ALTER TABLE ${catalog}.framework_meta.ledger_detail DROP CONSTRAINT IF EXISTS ledger_detail_kind;
ALTER TABLE ${catalog}.framework_meta.ledger_detail ADD CONSTRAINT ledger_detail_kind CHECK (detail_kind IN ('file', 'input'));
-- Recon of a zipped file: what its control record says (recon_count, recon_sum) and what the
-- load found (recon_actual_*). A table made before these columns gets them here.
ALTER TABLE ${catalog}.framework_meta.ledger_detail ADD COLUMN recon_where STRING AFTER error_message;
ALTER TABLE ${catalog}.framework_meta.ledger_detail ADD COLUMN recon_source STRING AFTER recon_where;
ALTER TABLE ${catalog}.framework_meta.ledger_detail ADD COLUMN recon_count BIGINT AFTER recon_source;
ALTER TABLE ${catalog}.framework_meta.ledger_detail ADD COLUMN recon_sum DECIMAL(38,9) AFTER recon_count;
ALTER TABLE ${catalog}.framework_meta.ledger_detail ADD COLUMN recon_actual_count BIGINT AFTER recon_sum;
ALTER TABLE ${catalog}.framework_meta.ledger_detail ADD COLUMN recon_actual_sum DECIMAL(38,9) AFTER recon_actual_count;
ALTER TABLE ${catalog}.framework_meta.ledger_detail ADD COLUMN sum_breakdown STRUCT<loaded: DECIMAL(38,9), quarantined: DECIMAL(38,9), dropped: DECIMAL(38,9), unparsable: BIGINT> AFTER recon_actual_sum;
ALTER TABLE ${catalog}.framework_meta.ledger_detail ADD COLUMN load_business_date DATE AFTER sum_breakdown;

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.ledger_detail_archive (
  update_id STRING NOT NULL,
  dataflow STRING NOT NULL,
  recorded_at TIMESTAMP NOT NULL,
  detail_kind STRING NOT NULL,
  status STRING NOT NULL,
  load_date DATE NOT NULL,
  job_name STRING NOT NULL,
  layer STRING NOT NULL,
  load_kind STRING,
  target_table STRING,
  src_object STRING,
  src_file_path STRING,
  src_file_name STRING,
  rows_read BIGINT,
  rows_inserted BIGINT,
  rows_quarantined BIGINT,
  rows_dropped BIGINT,
  failed_rules STRING,
  blocking_rules STRING,
  error_message STRING,
  recon_where STRING,
  recon_source STRING,
  recon_count BIGINT,
  recon_sum DECIMAL(38,9),
  recon_actual_count BIGINT,
  recon_actual_sum DECIMAL(38,9),
  sum_breakdown STRUCT<loaded: DECIMAL(38,9), quarantined: DECIMAL(38,9), dropped: DECIMAL(38,9), unparsable: BIGINT>,
  load_business_date DATE,
  archived_at TIMESTAMP NOT NULL,
  archive_quarter STRING NOT NULL
)
PARTITIONED BY (archive_quarter)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);
-- In the same place as in ledger_detail, because the archive copy is SELECT h.*, archived_at.
ALTER TABLE ${catalog}.framework_meta.ledger_detail_archive ADD COLUMN recon_where STRING AFTER error_message;
ALTER TABLE ${catalog}.framework_meta.ledger_detail_archive ADD COLUMN recon_source STRING AFTER recon_where;
ALTER TABLE ${catalog}.framework_meta.ledger_detail_archive ADD COLUMN recon_count BIGINT AFTER recon_source;
ALTER TABLE ${catalog}.framework_meta.ledger_detail_archive ADD COLUMN recon_sum DECIMAL(38,9) AFTER recon_count;
ALTER TABLE ${catalog}.framework_meta.ledger_detail_archive ADD COLUMN recon_actual_count BIGINT AFTER recon_sum;
ALTER TABLE ${catalog}.framework_meta.ledger_detail_archive ADD COLUMN recon_actual_sum DECIMAL(38,9) AFTER recon_actual_count;
ALTER TABLE ${catalog}.framework_meta.ledger_detail_archive ADD COLUMN sum_breakdown STRUCT<loaded: DECIMAL(38,9), quarantined: DECIMAL(38,9), dropped: DECIMAL(38,9), unparsable: BIGINT> AFTER recon_actual_sum;
ALTER TABLE ${catalog}.framework_meta.ledger_detail_archive ADD COLUMN load_business_date DATE AFTER sum_breakdown;

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.job_runs_archive (
  job_name STRING NOT NULL,
  deployed_name STRING,
  workspace_id STRING,
  job_id STRING NOT NULL,
  run_id STRING NOT NULL,
  started_at TIMESTAMP,
  ended_at TIMESTAMP,
  status STRING NOT NULL,
  life_cycle_state STRING,
  result_state STRING,
  termination_code STRING,
  failure_reason STRING,
  trigger_type STRING,
  run_as STRING,
  setup_seconds DOUBLE,
  queue_seconds DOUBLE,
  execution_seconds DOUBLE,
  run_seconds DOUBLE,
  run_page_url STRING,
  recorded_at TIMESTAMP NOT NULL,
  archived_at TIMESTAMP NOT NULL,
  archive_quarter STRING NOT NULL
)
PARTITIONED BY (archive_quarter)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.job_task_runs_archive (
  job_name STRING NOT NULL,
  workspace_id STRING,
  job_id STRING NOT NULL,
  job_run_id STRING NOT NULL,
  task_run_id STRING NOT NULL,
  task_key STRING NOT NULL,
  started_at TIMESTAMP,
  ended_at TIMESTAMP,
  status STRING NOT NULL,
  life_cycle_state STRING,
  result_state STRING,
  termination_code STRING,
  failure_reason STRING,
  recorded_at TIMESTAMP NOT NULL,
  archived_at TIMESTAMP NOT NULL,
  archive_quarter STRING NOT NULL
)
PARTITIONED BY (archive_quarter)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.pipeline_updates_archive (
  job_name STRING NOT NULL,
  pipeline_id STRING NOT NULL,
  pipeline_name STRING,
  update_id STRING NOT NULL,
  started_at TIMESTAMP,
  ended_at TIMESTAMP,
  state STRING,
  status STRING NOT NULL,
  run_as STRING,
  recorded_at TIMESTAMP NOT NULL,
  archived_at TIMESTAMP NOT NULL,
  archive_quarter STRING NOT NULL
)
PARTITIONED BY (archive_quarter)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);

CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.ddl_applied (
  sql_hash STRING NOT NULL,
  applied_at TIMESTAMP NOT NULL
);

-- Ops checkpoint: how far a job has safely read its source (next run only takes new data).
-- Written only after the target write succeeds. Current mark: v_flow_checkpoint.
CREATE TABLE IF NOT EXISTS ${catalog}.framework_meta.flow_checkpoint (
  reader_table STRING NOT NULL,
  source_table STRING NOT NULL,
  recorded_at TIMESTAMP NOT NULL,
  status STRING NOT NULL,
  load_kind STRING,
  progress_kind STRING,
  watermark_column STRING,
  watermark_ts TIMESTAMP,
  watermark_id STRING,
  job_name STRING,
  pipeline_id STRING,
  update_id STRING,
  batch_id STRING
)
CLUSTER BY (reader_table, source_table)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);
ALTER TABLE ${catalog}.framework_meta.flow_checkpoint DROP CONSTRAINT IF EXISTS flow_checkpoint_status;
ALTER TABLE ${catalog}.framework_meta.flow_checkpoint ADD CONSTRAINT flow_checkpoint_status CHECK (status IN ('SUCCEEDED', 'FAILED', 'STARTED'));

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_flow_checkpoint AS
SELECT
  reader_table,
  source_table,
  recorded_at,
  status,
  load_kind,
  progress_kind,
  watermark_column,
  watermark_ts,
  watermark_id,
  job_name,
  pipeline_id,
  update_id,
  batch_id
FROM ${catalog}.framework_meta.flow_checkpoint
WHERE status = 'SUCCEEDED'
QUALIFY row_number() OVER (
  PARTITION BY reader_table, source_table
  ORDER BY recorded_at DESC
) = 1;

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_asset_registry_current AS
SELECT
  asset_id,
  object_kind,
  full_name,
  owner_kind,
  owner,
  requested_by,
  delivery,
  parent_full_name,
  relation,
  config_json,
  config,
  content_hash,
  source,
  bundle_id,
  recorded_at
FROM ${catalog}.framework_meta.asset_registry_current;

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_ownership_refusals AS
SELECT
  object_kind,
  full_name,
  refused_owner_kind,
  refused_owner,
  holder_owner_kind,
  holder_owner,
  failure_reason,
  content_hash,
  recorded_at
FROM ${catalog}.framework_meta.ownership_refusals;

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_lineage AS
SELECT
  asset_id,
  full_name,
  owner_kind,
  owner,
  parent_full_name,
  relation,
  config_json,
  config,
  content_hash,
  source,
  recorded_at
FROM ${catalog}.framework_meta.asset_registry_current
WHERE object_kind = 'link';

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_workflows AS
SELECT
  asset_id,
  full_name AS job_name,
  owner_kind,
  owner,
  requested_by,
  delivery,
  config:pipeline_ids::ARRAY<STRING> AS pipeline_ids,
  config:requested_by::ARRAY<STRING> AS requesters,
  config:source_system::STRING AS source_system,
  config:source_kind::STRING AS source_kind,
  config:delivery_detail.schedule::STRING AS schedule,
  config:delivery_detail.trigger::STRING AS delivery_trigger,
  content_hash,
  recorded_at
FROM ${catalog}.framework_meta.v_asset_registry_current
WHERE object_kind = 'workflow';

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_pipelines AS
SELECT
  asset_id,
  full_name AS pipeline,
  owner_kind,
  owner,
  requested_by,
  delivery,
  parent_full_name AS job_name,
  config:config.domain::STRING AS domain,
  config:config.data_domain::STRING AS data_domain,
  config:config.team::STRING AS team,
  config:config.technical_owner::STRING AS technical_owner,
  config:config.notify.on_failure AS failure_mail,
  config:config.notify.on_success AS success_mail
FROM ${catalog}.framework_meta.v_asset_registry_current
WHERE object_kind = 'pipeline';

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_dataflows AS
SELECT
  asset_id,
  full_name AS dataflow,
  owner_kind,
  owner,
  requested_by,
  delivery,
  parent_full_name AS pipeline,
  config:raw AS raw,
  config:bronze AS bronze,
  config:quarantine AS quarantine,
  recorded_at
FROM ${catalog}.framework_meta.v_asset_registry_current
WHERE object_kind = 'dataflow';

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_flows AS
SELECT
  asset_id,
  full_name AS flow,
  owner_kind,
  owner,
  requested_by,
  delivery,
  parent_full_name AS dataflow,
  relation,
  config:layer::STRING AS layer,
  config:path::STRING AS path,
  config:table::STRING AS table_name,
  recorded_at
FROM ${catalog}.framework_meta.v_asset_registry_current
WHERE object_kind = 'flow';

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_tables AS
SELECT
  asset_id,
  full_name AS table_name,
  owner_kind,
  owner,
  requested_by,
  config:domain::STRING AS domain,
  config:data_domain::STRING AS data_domain,
  config:team::STRING AS team,
  config:technical_owner::STRING AS technical_owner,
  config:classification::STRING AS classification,
  config:pii::STRING AS pii,
  object_kind,
  delivery,
  config:layer::STRING AS layer,
  config:pipeline_id::STRING AS pipeline_id,
  config:job_name::STRING AS job_name,
  config:load_method::STRING AS load_method,
  config:load_type::STRING AS load_type,
  config:description::STRING AS description
FROM ${catalog}.framework_meta.v_asset_registry_current
WHERE object_kind IN ('table', 'streaming_table', 'materialized_view');

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_ownership_conflicts AS
WITH holders AS (
  SELECT DISTINCT
    object_kind,
    full_name,
    concat(owner_kind, ':', owner) AS holder
  FROM ${catalog}.framework_meta.asset_registry_current
  WHERE object_kind IN ('pipeline', 'table', 'streaming_table', 'materialized_view')
)
SELECT
  object_kind,
  full_name,
  sort_array(collect_list(holder)) AS owners
FROM holders
GROUP BY object_kind, full_name
HAVING count(*) > 1;

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_asset_registry_history AS
SELECT
  asset_id,
  object_kind,
  full_name,
  owner_kind,
  owner,
  requested_by,
  delivery,
  parent_full_name,
  relation,
  config_json,
  config,
  content_hash,
  source,
  bundle_id,
  valid_from,
  valid_to,
  is_current,
  is_deleted
FROM ${catalog}.framework_meta.asset_registry;

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_source_systems AS
SELECT
  asset_id,
  full_name AS source_system,
  config:domain::STRING AS domain,
  config:owner_email::STRING AS owner_email,
  config:source_kind::STRING AS source_kind,
  config:engine::STRING AS engine,
  config:foreign_catalog::STRING AS foreign_catalog,
  config:raw_volume AS raw_volume,
  config:deliveries AS deliveries,
  config:requested_by::ARRAY<STRING> AS requesters,
  content_hash,
  recorded_at
FROM ${catalog}.framework_meta.v_asset_registry_current
WHERE object_kind = 'source_system';

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_schemas AS
SELECT
  asset_id,
  full_name AS schema_name,
  owner_kind,
  owner,
  config:layers::ARRAY<STRING> AS layers,
  config:tags AS tags,
  content_hash,
  recorded_at
FROM ${catalog}.framework_meta.v_asset_registry_current
WHERE object_kind = 'schema';

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_columns AS
SELECT
  asset_id,
  parent_full_name AS table_name,
  config:name::STRING AS column_name,
  owner_kind,
  owner,
  config:ordinal::INT AS ordinal,
  config:data_type::STRING AS data_type,
  config:description::STRING AS description,
  config:classification::STRING AS classification,
  config:pii::STRING AS pii,
  recorded_at
FROM ${catalog}.framework_meta.v_asset_registry_current
WHERE object_kind = 'column';

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_column_history AS
SELECT
  asset_id,
  parent_full_name AS table_name,
  config:name::STRING AS column_name,
  owner_kind,
  owner,
  config:ordinal::INT AS ordinal,
  config:data_type::STRING AS data_type,
  config:description::STRING AS description,
  config:classification::STRING AS classification,
  config:pii::STRING AS pii,
  content_hash,
  valid_from,
  valid_to,
  is_current
FROM ${catalog}.framework_meta.v_asset_registry_history
WHERE object_kind = 'column';

-- Every data quality rule (expectation) of every table, with the dates it applied. The rules are
-- stored inside each pipeline version, so a rule that did not change would repeat in every version.
-- This folds a run of consecutive versions that carry the same rule into one row.
-- origin: declared (the spec's rules), key, type, schema (checks the framework adds).
-- action: quarantine, drop, warn, or fail.
-- enabled: false for a rule the spec switched off with enabled: false. It is registered, not run.
-- is_current: this row is how the rule is defined now. valid_to is NULL while that holds.
-- is_active: the rule is defined now and enabled, so it is enforced.
-- Switching a rule off or on, or changing its expression or action, closes one row and opens another.
CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_rule_history AS
WITH versions AS (
  SELECT
    full_name, parent_full_name, owner_kind, owner, valid_from, valid_to, is_current, is_deleted,
    row_number() OVER (PARTITION BY full_name ORDER BY valid_from) AS version_no,
    from_json(
      config_json:rules,
      'array<struct<name:string,expression:string,origin:string,action:string,enabled:boolean>>'
    ) AS rules
  FROM ${catalog}.framework_meta.v_asset_registry_history
  WHERE object_kind = 'pipeline'
), exploded AS (
  SELECT
    v.full_name, v.parent_full_name, v.owner_kind, v.owner, v.valid_from, v.valid_to,
    v.is_current, v.version_no,
    rl.name AS rule_name, rl.origin, rl.action, rl.expression,
    coalesce(rl.enabled, true) AS enabled
  FROM versions v
  LATERAL VIEW explode(v.rules) t AS rl
  WHERE NOT v.is_deleted
), marked AS (
  SELECT
    *,
    version_no - row_number() OVER (
      PARTITION BY full_name, rule_name, origin, action, expression, enabled
      ORDER BY version_no
    ) AS stretch
  FROM exploded
)
SELECT
  parent_full_name AS job_name,
  full_name AS pipeline,
  owner_kind,
  owner,
  rule_name,
  origin,
  action,
  expression,
  enabled,
  min(valid_from) AS valid_from,
  max_by(valid_to, version_no) AS valid_to,
  max_by(is_current, version_no) AS is_current,
  enabled AND max_by(is_current, version_no) AS is_active
FROM marked
GROUP BY parent_full_name, full_name, owner_kind, owner, rule_name, origin, action, expression,
  enabled, stretch;

-- Every rule a table has ever had, in its latest state. enabled is true only for a rule that is in
-- the spec now and not switched off. A rule removed from the spec, or commented out, stays here with
-- enabled = false and the expression it last had. Filter on enabled for the ones that run.
CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_rules AS
SELECT job_name, pipeline, owner_kind, owner, rule_name, origin, action, expression,
  is_active AS enabled
FROM (
  SELECT
    *,
    row_number() OVER (PARTITION BY pipeline, rule_name ORDER BY valid_from DESC) AS latest
  FROM ${catalog}.framework_meta.v_rule_history
)
WHERE latest = 1;

-- Tags are parked (unity.APPLY_TAGS = False). Flip drift_enabled.on to true when tags apply.
CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_metadata_drift AS
WITH drift_enabled AS (
  SELECT false AS enabled
),
existing AS (
  SELECT lower(concat_ws('.', table_catalog, table_schema, table_name)) AS table_name
  FROM ${catalog}.information_schema.tables
),
existing_schemas AS (
  SELECT lower(concat_ws('.', catalog_name, schema_name)) AS schema_name
  FROM ${catalog}.information_schema.schemata
),
declared_schemas AS (
  SELECT lower(full_name) AS schema_name, owner_kind, owner, item, nullif(declared, '') AS declared
  FROM ${catalog}.framework_meta.asset_registry_current
  LATERAL VIEW explode(map(
    'domain', config:tags.domain::STRING,
    'owner', config:tags.owner::STRING,
    'owner_email', config:tags.owner_email::STRING,
    'source_kind', config:tags.source_kind::STRING,
    'layer', config:tags.layer::STRING,
    'foreign_catalog', config:tags.foreign_catalog::STRING,
    'engine', config:tags.engine::STRING
  )) items AS item, declared
  WHERE object_kind = 'schema'
),
applied_schemas AS (
  SELECT
    lower(concat_ws('.', catalog_name, schema_name)) AS schema_name,
    tag_name AS item,
    tag_value AS applied
  FROM ${catalog}.information_schema.schema_tags
  WHERE tag_name IN (
    'domain', 'owner', 'owner_email', 'source_kind', 'layer', 'foreign_catalog', 'engine'
  )
),
declared_tables AS (
  SELECT lower(full_name) AS table_name, owner_kind, owner, item, nullif(declared, '') AS declared
  FROM ${catalog}.framework_meta.asset_registry_current
  LATERAL VIEW explode(map(
    'classification', config:classification::STRING,
    'domain', config:domain::STRING,
    'pii', config:pii::STRING,
    'data_domain', config:data_domain::STRING,
    'team', config:team::STRING,
    'technical_owner', config:technical_owner::STRING,
    'layer', config:layer::STRING,
    'pipeline_id', config:pipeline_id::STRING,
    'job_name', config:job_name::STRING,
    'load_method', config:load_method::STRING,
    'owner', owner,
    'requested_by', requested_by,
    'delivery', delivery
  )) items AS item, declared
  WHERE object_kind IN ('table', 'streaming_table', 'materialized_view')
),
applied_tables AS (
  SELECT
    lower(concat_ws('.', catalog_name, schema_name, table_name)) AS table_name,
    tag_name AS item,
    tag_value AS applied
  FROM ${catalog}.information_schema.table_tags
  WHERE tag_name IN (
    'classification', 'domain', 'pii', 'data_domain', 'team', 'technical_owner', 'layer',
    'pipeline_id', 'job_name', 'load_method', 'owner', 'requested_by', 'delivery'
  )
),
declared_columns AS (
  SELECT
    lower(parent_full_name) AS table_name,
    lower(config:name::STRING) AS column_name,
    owner_kind,
    owner,
    item,
    nullif(declared, '') AS declared
  FROM ${catalog}.framework_meta.asset_registry_current
  LATERAL VIEW explode(map(
    'classification', config:classification::STRING,
    'pii', config:pii::STRING,
    'comment', config:description::STRING
  )) items AS item, declared
  WHERE object_kind = 'column'
),
applied_columns AS (
  SELECT
    lower(concat_ws('.', catalog_name, schema_name, table_name)) AS table_name,
    lower(column_name) AS column_name,
    tag_name AS item,
    tag_value AS applied
  FROM ${catalog}.information_schema.column_tags
  WHERE tag_name IN ('classification', 'pii')
  UNION ALL
  SELECT
    lower(concat_ws('.', table_catalog, table_schema, table_name)) AS table_name,
    lower(column_name) AS column_name,
    'comment' AS item,
    comment AS applied
  FROM ${catalog}.information_schema.columns
  WHERE comment IS NOT NULL
)
SELECT
  'schema' AS securable,
  d.schema_name AS table_name,
  CAST(NULL AS STRING) AS column_name,
  d.owner_kind,
  d.owner,
  d.item,
  d.declared,
  a.applied
FROM declared_schemas d
JOIN existing_schemas e ON e.schema_name = d.schema_name
JOIN drift_enabled ON drift_enabled.enabled
LEFT JOIN applied_schemas a ON a.schema_name = d.schema_name AND a.item = d.item
WHERE NOT (d.declared <=> a.applied)
UNION ALL
SELECT
  'table' AS securable,
  d.table_name,
  CAST(NULL AS STRING) AS column_name,
  d.owner_kind,
  d.owner,
  d.item,
  d.declared,
  a.applied
FROM declared_tables d
JOIN existing e ON e.table_name = d.table_name
JOIN drift_enabled ON drift_enabled.enabled
LEFT JOIN applied_tables a ON a.table_name = d.table_name AND a.item = d.item
WHERE NOT (d.declared <=> a.applied)
UNION ALL
SELECT
  'column' AS securable,
  d.table_name,
  d.column_name,
  d.owner_kind,
  d.owner,
  d.item,
  d.declared,
  a.applied
FROM declared_columns d
JOIN existing e ON e.table_name = d.table_name
JOIN drift_enabled ON drift_enabled.enabled
LEFT JOIN applied_columns a
  ON a.table_name = d.table_name AND a.column_name = d.column_name AND a.item = d.item
WHERE NOT (d.declared <=> a.applied)
  AND NOT (d.item = 'comment' AND d.declared IS NULL);

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_job_runs AS
SELECT
  run.job_name,
  run.deployed_name,
  workflow.owner_kind,
  workflow.owner,
  workflow.requested_by,
  workflow.delivery,
  run.workspace_id,
  run.job_id,
  run.run_id,
  run.started_at,
  run.ended_at,
  run.status,
  run.life_cycle_state,
  run.result_state,
  run.termination_code,
  run.failure_reason,
  run.trigger_type,
  run.run_as,
  run.setup_seconds,
  run.queue_seconds,
  run.execution_seconds,
  run.run_seconds,
  run.run_page_url,
  run.recorded_at
FROM ${catalog}.framework_meta.job_runs run
JOIN ${catalog}.framework_meta.v_workflows workflow ON workflow.job_name = run.job_name
QUALIFY row_number() OVER (
  PARTITION BY run.job_id, run.run_id
  ORDER BY run.recorded_at DESC
) = 1;

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_job_status AS
WITH latest AS (
  SELECT *
  FROM ${catalog}.framework_meta.v_job_runs
  QUALIFY row_number() OVER (PARTITION BY job_name ORDER BY started_at DESC) = 1
)
SELECT
  workflow.job_name,
  workflow.owner_kind,
  workflow.owner,
  workflow.requested_by,
  workflow.delivery,
  workflow.pipeline_ids,
  workflow.requesters,
  run.workspace_id,
  run.job_id,
  run.run_id,
  run.status,
  run.result_state,
  run.termination_code,
  run.failure_reason,
  run.started_at,
  run.ended_at,
  run.run_seconds,
  run.run_page_url
FROM ${catalog}.framework_meta.v_workflows workflow
LEFT JOIN latest run ON run.job_name = workflow.job_name;

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_job_task_runs AS
SELECT
  task.job_name,
  workflow.owner_kind,
  workflow.owner,
  task.workspace_id,
  task.job_id,
  task.job_run_id,
  task.task_run_id,
  task.task_key,
  task.started_at,
  task.ended_at,
  task.status,
  task.result_state,
  task.termination_code,
  task.failure_reason,
  task.recorded_at
FROM ${catalog}.framework_meta.job_task_runs task
JOIN ${catalog}.framework_meta.v_workflows workflow ON workflow.job_name = task.job_name
QUALIFY row_number() OVER (
  PARTITION BY task.job_run_id, task.task_run_id
  ORDER BY task.recorded_at DESC
) = 1;

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_pipeline_updates AS
SELECT
  pu.job_name,
  pu.pipeline_name AS deployed_name,
  workflow.owner_kind,
  workflow.owner,
  pu.pipeline_id,
  pu.update_id,
  pu.started_at,
  pu.ended_at,
  (unix_millis(pu.ended_at) - unix_millis(pu.started_at)) / 1000.0 AS duration_seconds,
  pu.state,
  pu.status,
  pu.run_as
FROM ${catalog}.framework_meta.pipeline_updates pu
JOIN ${catalog}.framework_meta.v_workflows workflow ON workflow.job_name = pu.job_name;

-- pipeline_name is the deployed name of the pipeline update that made the load. A backfill of files
-- is not a pipeline update (its update_id starts with backfill-), and a regular run has none until
-- framework_runs records it, so those rows take the name of the table's pipeline instead: first by
-- its id, then by the job. Each CTE has one row per key, so no load is repeated.
CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_ledger AS
WITH latest AS (
  SELECT *
  FROM ${catalog}.framework_meta.load_ledger
  QUALIFY row_number() OVER (
    PARTITION BY job_name, layer, update_id, dataflow
    ORDER BY recorded_at DESC
  ) = 1
), name_by_pipeline AS (
  SELECT pipeline_id, max_by(pipeline_name, started_at) AS pipeline_name
  FROM ${catalog}.framework_meta.pipeline_updates
  GROUP BY pipeline_id
), name_by_job AS (
  SELECT job_name, max_by(pipeline_name, started_at) AS pipeline_name
  FROM ${catalog}.framework_meta.pipeline_updates
  GROUP BY job_name
)
SELECT
  l.layer,
  l.job_name,
  l.started_at,
  l.update_id,
  l.dataflow,
  l.load_kind,
  l.target_status,
  l.load_date,
  l.ended_at,
  l.recorded_at,
  coalesce(l.batch_id, '') AS batch_id,
  coalesce(
    nullif(l.job_run_id, ''),
    CASE WHEN l.update_id RLIKE '^zip-backfill-[0-9]+$' THEN substr(l.update_id, 14) END,
    CASE WHEN l.update_id LIKE 'zip-%' THEN substr(l.update_id, 5) END,
    CASE WHEN l.update_id RLIKE '^backfill-[0-9]+$' THEN substr(l.update_id, 10) END,
    ''
  ) AS job_run_id,
  coalesce(l.update_pipeline_uuid, '') AS update_pipeline_uuid,
  coalesce(l.source_kind, '') AS source_kind,
  coalesce(l.run_as, '') AS run_as,
  l.target_table,
  l.rows_read,
  l.rows_inserted,
  l.rows_updated,
  l.rows_deleted,
  l.rows_quarantined,
  coalesce(l.rows_dropped, 0) AS rows_dropped,
  coalesce(l.files_read, 0) AS files_read,
  coalesce(l.files_failed, 0) AS files_failed,
  l.failure_reason,
  (unix_millis(l.ended_at) - unix_millis(l.started_at)) / 1000.0 AS duration_seconds,
  p.owner_kind,
  p.owner,
  cast(d.quarantine AS STRING) AS quarantine_table,
  coalesce(pu.pipeline_name, by_id.pipeline_name, by_job.pipeline_name) AS pipeline_name
FROM latest l
LEFT JOIN ${catalog}.framework_meta.v_pipelines p ON p.pipeline = l.dataflow
LEFT JOIN ${catalog}.framework_meta.v_dataflows d ON d.dataflow = l.dataflow
LEFT JOIN ${catalog}.framework_meta.pipeline_updates pu
  ON pu.update_id = l.update_id
 AND (l.update_pipeline_uuid IS NULL OR pu.pipeline_id = l.update_pipeline_uuid)
LEFT JOIN name_by_pipeline by_id ON by_id.pipeline_id = l.update_pipeline_uuid
LEFT JOIN name_by_job by_job ON by_job.job_name = l.job_name;
-- v_ledger was v_loads: a workspace deployed before the rename still has the old view.
DROP VIEW IF EXISTS ${catalog}.framework_meta.v_loads;

-- job_run_id and pipeline_update_id say which job run and which pipeline update a row belongs to,
-- the same way for every kind of row. A zip task writes its rows under zip-<job run id> before any
-- pipeline update exists, so a zip's own row takes the pipeline update of the files loaded from it
-- (they name the zip in src_object). A row with no pipeline update says so with a NULL.
CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_ledger_detail AS
WITH latest AS (
  SELECT
  update_id,
  dataflow,
  recorded_at,
  detail_kind,
  status,
  load_date,
  job_name,
  layer,
  load_kind,
  target_table,
  coalesce(src_object, '') AS src_object,
  src_file_path,
  src_file_name,
  coalesce(rows_read, 0) AS rows_read,
  coalesce(rows_inserted, 0) AS rows_inserted,
  coalesce(rows_quarantined, 0) AS rows_quarantined,
  coalesce(rows_dropped, 0) AS rows_dropped,
  coalesce(failed_rules, '') AS failed_rules,
  coalesce(blocking_rules, '') AS blocking_rules,
  coalesce(error_message, '') AS error_message,
  coalesce(recon_where, 'none') AS recon_where,
  coalesce(recon_source, '') AS recon_source,
  coalesce(recon_count, 0) AS recon_count,
  CAST(coalesce(recon_sum, 0) AS DECIMAL(38,5)) AS recon_sum,
  coalesce(recon_actual_count, 0) AS recon_actual_count,
  CAST(coalesce(recon_actual_sum, 0) AS DECIMAL(38,5)) AS recon_actual_sum,
  named_struct(
    'loaded', CAST(coalesce(sum_breakdown.loaded, 0) AS DECIMAL(38,5)),
    'quarantined', CAST(coalesce(sum_breakdown.quarantined, 0) AS DECIMAL(38,5)),
    'dropped', CAST(coalesce(sum_breakdown.dropped, 0) AS DECIMAL(38,5)),
    'unparsable', coalesce(sum_breakdown.unparsable, 0)
  ) AS sum_breakdown,
  coalesce(load_business_date, load_date) AS load_business_date
  FROM ${catalog}.framework_meta.ledger_detail
  QUALIFY row_number() OVER (
    PARTITION BY job_name, layer, update_id, dataflow, detail_kind,
      coalesce(src_file_path, ''), coalesce(src_object, '')
    ORDER BY recorded_at DESC
  ) = 1
), run AS (
  SELECT job_name, layer, update_id, dataflow, max_by(job_run_id, recorded_at) AS job_run_id
  FROM ${catalog}.framework_meta.load_ledger
  WHERE nullif(job_run_id, '') IS NOT NULL
  GROUP BY job_name, layer, update_id, dataflow
), loaded AS (
  SELECT dataflow, src_object, max(update_id) AS update_id
  FROM latest
  WHERE src_object IS NOT NULL AND update_id NOT LIKE 'zip-%' AND update_id NOT LIKE 'backfill-%'
  GROUP BY dataflow, src_object
)
SELECT
  d.*,
  coalesce(
    r.job_run_id,
    CASE WHEN d.update_id RLIKE '^zip-backfill-[0-9]+$' THEN substr(d.update_id, 14) END,
    CASE WHEN d.update_id LIKE 'zip-%' THEN substr(d.update_id, 5) END,
    CASE WHEN d.update_id RLIKE '^backfill-[0-9]+$' THEN substr(d.update_id, 10) END,
    ''
  ) AS job_run_id,
  CASE
    WHEN d.update_id NOT LIKE 'zip-%' AND d.update_id NOT LIKE 'backfill-%' THEN d.update_id
    ELSE coalesce(c.update_id, '')
  END AS pipeline_update_id
FROM latest d
LEFT JOIN run r
  ON r.job_name = d.job_name AND r.layer = d.layer
 AND r.update_id = d.update_id AND r.dataflow = d.dataflow
LEFT JOIN loaded c ON c.dataflow = d.dataflow AND c.src_object = d.src_file_path;

CREATE OR REPLACE VIEW ${catalog}.framework_meta.v_load_failures AS
SELECT
  l.job_name,
  l.layer,
  l.source_kind,
  l.run_as,
  l.load_kind,
  l.dataflow,
  l.target_table,
  l.update_id,
  l.update_pipeline_uuid,
  l.target_status,
  l.failure_reason AS load_failure_reason,
  l.rows_read,
  l.rows_inserted,
  l.rows_updated,
  l.rows_deleted,
  l.rows_quarantined,
  l.rows_dropped,
  l.files_read,
  l.files_failed,
  l.started_at AS load_started_at,
  l.ended_at AS load_ended_at,
  l.recorded_at AS load_recorded_at,
  l.load_date,
  l.batch_id,
  l.duration_seconds,
  l.owner_kind,
  l.owner,
  coalesce(l.job_run_id, j.run_id) AS job_run_id,
  j.status AS job_status,
  j.result_state AS job_result_state,
  j.termination_code,
  j.failure_reason AS job_failure_reason,
  j.run_as AS job_run_as,
  j.run_page_url,
  j.started_at AS job_started_at,
  t.task_key,
  t.status AS task_status,
  t.failure_reason AS task_failure_reason
FROM ${catalog}.framework_meta.v_ledger l
LEFT JOIN ${catalog}.framework_meta.v_job_runs j
  ON j.job_name = l.job_name
 AND (
   (l.job_run_id IS NOT NULL AND j.run_id = l.job_run_id)
   OR (
     l.job_run_id IS NULL
     AND j.started_at <= coalesce(l.ended_at, l.recorded_at)
     AND (j.ended_at IS NULL OR j.ended_at >= coalesce(l.started_at, l.recorded_at))
   )
 )
LEFT JOIN ${catalog}.framework_meta.v_job_task_runs t
  ON t.job_run_id = j.run_id AND t.task_key = 'refresh_pipeline'
WHERE l.target_status IN ('FAILED', 'CANCELED')
   OR l.failure_reason IS NOT NULL
   OR j.status = 'FAILED'
QUALIFY row_number() OVER (
  PARTITION BY l.job_name, l.layer, l.update_id, l.dataflow
  ORDER BY j.started_at DESC NULLS LAST
) = 1;
