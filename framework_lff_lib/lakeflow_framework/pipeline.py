"""Bronze graph. Spark and the pipelines module are passed in.

Two shapes, chosen by the load method:

- raw table methods (autoloader, copy_into, ctas) land files in a raw table, then publish it to
  bronze and quarantine;
- rawless methods (volume_files, database_table) read the source directly. The raw layer is the
  files already in the raw volume, or the database table itself.

``build_pipelines`` isolates per-spec failures: one bad or missing spec is logged and skipped so
the other tables in the delivery still register. The pipeline's event hook (``pipeline_metrics``)
then records that table FAILED, with the error that stopped it.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from lakeflow_framework.config import (
    BATCH_ID,
    BUSINESS_DATE,
    CATALOG_SETTING,
    IDENTIFIER,
    INGEST_TIMESTAMP,
    IS_DELETED,
    MANIFEST_SETTING,
    MAX_CLUSTER_KEYS,
    RESCUED_DATA,
    SCHEMA_EVOLUTION_FORMATS,
    SPECS_SETTING,
    SRC_FILE_NAME,
    SRC_FILE_PATH,
    SRC_ROW_HASH,
    ConfigValidationError,
    PipelineConfig,
    config_from_document,
    validate_configs,
)
from lakeflow_framework.load import (
    ROW_HASH_EXPR,
    _projection,
    get_strategy,
    keeps_rescued,
    projection_exprs,
)
from lakeflow_framework.pipeline_metrics import Dataflow, UpdateRecorder
from lakeflow_framework.pipeline_metrics import install as install_recorder
from lakeflow_framework.quality import (
    DQ_COLUMN,
    DQ_RESULT,
    blocking_rules,
    compile_rules,
    expectations,
    fail_expectations,
    failed_rules_sql,
    quarantine_where,
    result_sql,
    valid_where,
    with_columns,
)
from lakeflow_framework.sqlnames import require_catalog, sql_string

log = logging.getLogger(__name__)


class MetadataNotFound(Exception):
    """The pipeline id is not in the registry."""


@dataclass
class Dataset:
    kind: str
    name: str
    relation: str
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass
class Graph:
    pipeline_id: str
    datasets: list[Dataset]
    expectations: list[tuple[str, str]]
    batch_sql: list[str]
    auto_cdc: dict[str, Any] | None
    fail_expectations: list[tuple[str, str]] = field(default_factory=list)


def build_pipeline(
    pipeline_id: str,
    *,
    spark: Any = None,
    pipelines: Any = None,
    metadata: Any = None,
    config: PipelineConfig | dict[str, Any] | None = None,
) -> Graph:
    if spark is None and pipelines is None and metadata is None and config is None:
        # The one-line pipeline file: build_pipeline("<id>"). Use the running session.
        pipelines = _cluster_pipelines()
        spark = _cluster_session()
    parsed = _resolve_config(pipeline_id, spark, metadata, config)
    if parsed.pipeline_id != pipeline_id:
        raise MetadataNotFound(f"{pipeline_id} does not match config {parsed.pipeline_id}")
    graph = assemble(parsed)
    if pipelines is not None:
        _register(graph, pipelines, spark, parsed)
    return graph


def build_pipelines(
    pipeline_ids: list[str],
    *,
    spark: Any = None,
    pipelines: Any = None,
    metadata: Any = None,
) -> list[Graph]:
    """Register every table in a delivery.

    The generated pipeline sets ``lff.manifest`` to its delivery JSON, so the specs are read
    from the bundle. Without it, the registry is queried once for the whole list.

    One table that fails to load or register is skipped so the rest of the delivery still runs.
    The delivery's load recorder (``pipeline_metrics``) is installed as an event hook, and it
    records that table as FAILED with the error that stopped it, in the same update's rows.
    """

    if not pipeline_ids:
        return []
    if spark is None and pipelines is None and metadata is None:
        pipelines = _cluster_pipelines()
        spark = _cluster_session()
    graphs: list[Graph] = []
    if metadata is None:
        problems: dict[str, str] = {}
        delivery: dict[str, str] = {}
        configured = bundle_configs(spark, problems=problems, delivery=delivery)
        if configured is not None:
            for pipeline_id in pipeline_ids:
                config = configured.get(pipeline_id)
                if config is None:
                    problems.setdefault(
                        pipeline_id,
                        f"spec is missing or invalid in {MANIFEST_SETTING}/{SPECS_SETTING}",
                    )
                    log.error(
                        "%s: not loadable from %s/%s (%s); skipping so other tables in this "
                        "delivery still load",
                        pipeline_id,
                        MANIFEST_SETTING,
                        SPECS_SETTING,
                        problems[pipeline_id],
                    )
                    continue
                graph = _try_build(
                    pipeline_id, spark=spark, pipelines=pipelines, config=config, problems=problems
                )
                if graph is not None:
                    graphs.append(graph)
            # Installed before the check below, so a delivery in which every table failed to
            # register still records why.
            _install_recorder(pipelines, spark, list(pipeline_ids), configured, problems, delivery)
            return _require_some(graphs, pipeline_ids)
    reader = metadata
    if reader is None:
        if spark is None:
            raise MetadataNotFound("build_pipelines has no metadata reader")
        reader = UnityMetadata(spark)
    if hasattr(reader, "get_pipelines"):
        documents = reader.get_pipelines(list(pipeline_ids))
    else:
        documents = {pipeline_id: reader.get_pipeline(pipeline_id) for pipeline_id in pipeline_ids}
    for pipeline_id in pipeline_ids:
        document = documents.get(pipeline_id) if isinstance(documents, dict) else None
        if not document:
            log.error(
                "%s: not in the metadata registry; skipping so other tables in this delivery "
                "still load",
                pipeline_id,
            )
            continue
        graph = _try_build(pipeline_id, spark=spark, pipelines=pipelines, config=document)
        if graph is not None:
            graphs.append(graph)
    return _require_some(graphs, pipeline_ids)


def bundle_configs(
    spark: Any,
    *,
    problems: dict[str, str] | None = None,
    delivery: dict[str, str] | None = None,
) -> dict[str, PipelineConfig] | None:
    """Configs from ``lff.manifest`` (preferred) or legacy ``lff.specs``, or None if unset.

    Manifest: one JSON read/parse for the whole delivery. Specs: each path validated alone so
    one bad file does not block the others.

    ``problems`` receives, by pipeline id, why a spec could not be loaded. ``delivery`` receives
    the job name the manifest was generated for, under ``job_name``.
    """

    conf = getattr(spark, "conf", None)
    if conf is None:
        return None
    catalog = conf.get(CATALOG_SETTING, None) or None
    manifest = conf.get(MANIFEST_SETTING, None)
    if manifest:
        return _configs_from_manifest(
            Path(str(manifest).strip()), catalog, problems=problems, delivery=delivery
        )
    specs = conf.get(SPECS_SETTING, None)
    if not specs:
        return None
    paths = [Path(path.strip()) for path in specs.split(",") if path.strip()]
    configured: dict[str, PipelineConfig] = {}
    for path in paths:
        try:
            for config in validate_configs([path], catalog=catalog):
                configured[config.pipeline_id] = config
        except ConfigValidationError as exc:
            log.error("%s: invalid spec; skipping: %s", path, "; ".join(exc.errors))
            if problems is not None:
                problems.setdefault(path.stem, f"invalid spec {path.name}: {'; '.join(exc.errors)}")
        except Exception as exc:
            log.exception("%s: could not read spec; skipping: %s", path, exc)
            if problems is not None:
                problems.setdefault(path.stem, f"could not read spec {path.name}: {exc}")
    return configured


def _with_catalog(value: Any, catalog: str) -> Any:
    """Swap the build-time placeholder catalog for the environment's in a manifest document.

    The manifest is generated once, before the target is known, so volume paths carry
    ``/Volumes/<PLACEHOLDER_CATALOG>/...``. Overriding only the top-level ``catalog`` key would
    leave the raw read pointed at the placeholder catalog.
    """

    from lakeflow_framework.sources import PLACEHOLDER_CATALOG

    prefix = f"/Volumes/{PLACEHOLDER_CATALOG}/"
    if isinstance(value, str):
        return f"/Volumes/{catalog}/{value[len(prefix) :]}" if value.startswith(prefix) else value
    if isinstance(value, dict):
        return {key: _with_catalog(item, catalog) for key, item in value.items()}
    if isinstance(value, list):
        return [_with_catalog(item, catalog) for item in value]
    return value


def _configs_from_manifest(
    path: Path,
    catalog: str | None,
    *,
    problems: dict[str, str] | None = None,
    delivery: dict[str, str] | None = None,
) -> dict[str, PipelineConfig]:
    import json

    configured: dict[str, PipelineConfig] = {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        log.exception("%s: could not read delivery manifest; skipping all tables: %s", path, exc)
        if problems is not None:
            problems["*"] = f"could not read delivery manifest {path.name}: {exc}"
        return configured
    if delivery is not None and payload.get("delivery"):
        delivery["job_name"] = str(payload["delivery"])
    for item in payload.get("pipelines") or []:
        pipeline_id = str(item.get("pipeline_id") or "")
        document = item.get("config")
        if not pipeline_id or not isinstance(document, dict):
            log.error("%s: malformed pipeline entry; skipping", path)
            continue
        if catalog:
            document = {**_with_catalog(document, catalog), "catalog": catalog}
        try:
            configured[pipeline_id] = config_from_document(document)
        except ConfigValidationError as exc:
            log.error(
                "%s (%s): invalid manifest config; skipping: %s",
                path,
                pipeline_id,
                "; ".join(exc.errors),
            )
            if problems is not None:
                problems[pipeline_id] = f"invalid spec: {'; '.join(exc.errors)}"
        except Exception as exc:
            log.exception("%s (%s): could not load; skipping: %s", path, pipeline_id, exc)
            if problems is not None:
                problems[pipeline_id] = f"could not load spec: {exc}"
    return configured


def _try_build(
    pipeline_id: str,
    *,
    spark: Any,
    pipelines: Any,
    config: PipelineConfig | dict[str, Any],
    problems: dict[str, str] | None = None,
) -> Graph | None:
    try:
        return build_pipeline(pipeline_id, spark=spark, pipelines=pipelines, config=config)
    except Exception as exc:
        log.exception(
            "%s: failed to register; skipping so other tables in this delivery still load: %s",
            pipeline_id,
            exc,
        )
        if problems is not None:
            problems[pipeline_id] = f"failed to register: {type(exc).__name__}: {exc}"
        return None


def _install_recorder(
    pipelines: Any,
    spark: Any,
    pipeline_ids: list[str],
    configured: dict[str, PipelineConfig],
    problems: dict[str, str],
    delivery: dict[str, str],
) -> None:
    """Record this delivery's load counts, status, and errors once per update (event hook).

    Needs a running pipeline: off a cluster there is no ``pipelines`` module to hook.
    """

    if pipelines is None or spark is None:
        return
    known = next(iter(configured.values()), None)
    job_name = (known.job_name if known else None) or delivery.get("job_name")
    catalog = known.catalog if known else _conf(spark, CATALOG_SETTING)
    if not job_name or not catalog:
        log.error("load metrics: no job name or catalog for this delivery; not recording")
        return
    dataflows: list[Dataflow] = []
    for pipeline_id in pipeline_ids:
        config = configured.get(pipeline_id)
        error = problems.get(pipeline_id) or problems.get("*")
        if config is None:
            dataflows.append(
                Dataflow(
                    pipeline_id=pipeline_id,
                    owner_kind="source_system",
                    owner=pipeline_id.split("_", 1)[0],
                    staged=f"{pipeline_id}_staged",
                    target="",
                    quarantine="",
                    build_error=error or "spec could not be loaded",
                )
            )
            continue
        dataflows.append(
            Dataflow(
                pipeline_id=pipeline_id,
                owner_kind=config.owner_kind,
                owner=config.owner,
                staged=f"{pipeline_id}_staged",
                target=config.table_name("bronze"),
                quarantine=config.table_name("quarantine") if config.has_quarantine else "",
                append=not config.uses_auto_cdc,
                build_error=error,
                file_load=is_file_load(config),
                expect_file=is_file_load(config) and config.expect_file,
                adds_columns=(
                    is_file_load(config)
                    and config.schema_evolution == "add_new_columns"
                    and config.file_format in SCHEMA_EVOLUTION_FORMATS
                ),
                fail_rules=tuple(blocking_rules(compile_rules(config))),
                blocked_check=blocked_check_name(config) if has_blocking(config) else "",
                files=(
                    f"{config.catalog}.{PIPELINE_SCHEMA}.{files_name(config)}"
                    if has_file_counts(config)
                    else ""
                ),
                path=config.path if is_file_load(config) else "",
                path_glob=(config.path_glob or "") if is_file_load(config) else "",
                source_kind=config.source_kind,
                run_as=config.run_as,
                sum_column=recon_sum_column(config) or "",
            )
        )
    recorder = UpdateRecorder(
        job_name, (known.layer if known else "bronze"), dataflows, batch_id=batch_id()
    )
    install_recorder(pipelines, spark, recorder, catalog)


# The schema a generated pipeline publishes its own working tables to (staged, files, checks).
# Bronze and quarantine are named explicitly, so only these land here.
PIPELINE_SCHEMA = "framework_meta"


def _conf(spark: Any, key: str) -> str | None:
    conf = getattr(spark, "conf", None)
    return (conf.get(key, None) or None) if conf is not None else None


def _require_some(graphs: list[Graph], pipeline_ids: list[str]) -> list[Graph]:
    if graphs:
        return graphs
    raise MetadataNotFound(
        f"every table in this delivery failed to register: {', '.join(pipeline_ids)}"
    )


def _cluster_session() -> Any:
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise MetadataNotFound(
            "build_pipeline needs Spark. Off a cluster, pass config= and pipelines="
        ) from exc
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _cluster_pipelines() -> Any:
    try:
        from pyspark import pipelines
    except ImportError as exc:
        raise MetadataNotFound(
            "build_pipeline needs pyspark.pipelines, which only a Lakeflow pipeline provides"
        ) from exc
    return pipelines


def is_file_load(config: PipelineConfig) -> bool:
    """True when the source is files, where one file is the unit that is read, counted and blocked."""

    return config.load_method in {"autoloader", "volume_files"}


def assemble(config: PipelineConfig) -> Graph:
    """The datasets for one table. The source is read once, into a private staging table.

    A pipeline cannot send one read to two tables, and a temporary view runs again for every reader.
    So the staging table computes DQ_COLUMN once per row; bronze takes the passing rows through the
    valid view, and quarantine takes the failing rows.
    """

    strategy = get_strategy(config.load_method)
    rules = compile_rules(config)
    relation = "batch" if config.is_batch else "streaming"
    bronze_name = config.table_name("bronze")
    datasets: list[Dataset] = []
    if config.has_raw:
        origin = config.table_name("raw")
        datasets.append(
            Dataset(
                kind="raw",
                name=origin,
                relation=strategy.raw_relation,
                detail={
                    "options": strategy.options(config),
                    "path": config.path,
                    "projection": _projection(config, source="file"),
                    "format": config.file_format,
                },
            )
        )
    elif config.load_method == "database_table":
        origin = config.source_reference()
    else:
        origin = config.path
    checked = {"source": origin, "failed_rules": failed_rules_sql(rules)}
    files = is_file_load(config)
    if files:
        checked["options"] = strategy.options(config)
        checked["result"] = result_sql(rules)
    staged_name = f"{config.pipeline_id}_staged"
    valid_name = f"{config.pipeline_id}_valid"
    passing = valid_where(rules, files=files)
    blocking = has_blocking(config)
    datasets.append(Dataset(kind="staged", name=staged_name, relation=relation, detail=checked))
    if config.uses_auto_cdc or blocking:
        # Auto CDC needs a named source, and a table with a ``fail`` rule has to leave the rows of
        # a blocked file out. An append table with neither reads staged directly and has no view.
        datasets.append(
            Dataset(
                kind="valid",
                name=valid_name,
                relation="temporary_view",
                detail={
                    "source": staged_name,
                    "where": passing,
                    "blocked_by": files_name(config) if blocking else None,
                },
            )
        )
    if has_file_counts(config):
        # ``_files`` has one row per file of this run, and the event hook reads its exact per-file
        # counts: a blocked file's good rows and a dropped row are in no other table. A table with
        # a ``fail`` rule also uses it to keep a blocked file out of bronze (the valid view) and to
        # fail the update (the private check). A table that only drops rows gets just this one.
        datasets.append(
            Dataset(
                kind="files",
                name=files_name(config),
                relation="materialized_view",
                detail={"source": staged_name, "blocking": blocking_rules(rules)},
            )
        )
    if blocking:
        datasets.append(
            Dataset(
                kind="blocked_check",
                name=blocked_check_name(config),
                relation="materialized_view",
                detail={"source": files_name(config)},
            )
        )
    auto_cdc = None
    if config.uses_auto_cdc:
        datasets.append(
            Dataset(
                kind="bronze",
                name=bronze_name,
                relation="auto_cdc",
                detail={
                    "source": valid_name,
                    "keys": list(config.primary_keys),
                    "sequence_by": config.watermark_column,
                },
            )
        )
        auto_cdc = {
            "target": bronze_name,
            "source": valid_name,
            "keys": list(config.primary_keys),
            "sequence_by": config.watermark_column,
            "stored_as_scd_type": config.scd_type,
        }
        if config.scd_type == 2:
            # A new version opens when the data changes, not when the pipeline stamps a new load.
            auto_cdc["track_history_except_column_list"] = list(UNTRACKED_COLUMNS)
    else:
        datasets.append(
            Dataset(
                kind="bronze",
                name=bronze_name,
                relation=relation,
                detail={"source": valid_name if blocking else staged_name, "where": passing},
            )
        )
    if config.has_quarantine:
        datasets.append(
            Dataset(
                kind="quarantine",
                name=config.table_name("quarantine"),
                relation=relation,
                detail={"source": staged_name, "where": quarantine_where(rules, files=files)},
            )
        )
    return Graph(
        pipeline_id=config.pipeline_id,
        datasets=datasets,
        expectations=list(expectations(rules, files=files).items()),
        fail_expectations=list(fail_expectations(rules, files=files).items()),
        batch_sql=strategy.batch_sql(config),
        auto_cdc=auto_cdc,
    )


def _resolve_config(
    pipeline_id: str,
    spark: Any,
    metadata: Any,
    config: PipelineConfig | dict[str, Any] | None,
) -> PipelineConfig:
    if not IDENTIFIER.match(pipeline_id):
        raise MetadataNotFound(f"{pipeline_id} is not a pipeline id")
    if isinstance(config, PipelineConfig):
        return config
    if isinstance(config, dict):
        return config_from_document(config)
    reader = metadata
    if reader is None:
        if spark is None:
            raise MetadataNotFound(f"{pipeline_id} has no config and no metadata reader")
        reader = UnityMetadata(spark)
    document = reader.get_pipeline(pipeline_id)
    if document is None:
        raise MetadataNotFound(f"{pipeline_id} is not in the metadata registry")
    return config_from_document(document)


def _filtered(frame: Any, where: str) -> Any:
    """Keep the rows matching ``where``. Requires a DataFrame-like with ``.filter``."""

    if not hasattr(frame, "filter"):
        raise TypeError(
            "pipeline frames must support .filter; inject a DataFrame-like test double, "
            "not a bare dict"
        )
    return frame.filter(where)


def _typed_sequence(frame: Any, config: PipelineConfig) -> Any:
    """Cast the sequence column to its declared type, so Auto CDC does not order strings.

    The valid view keeps only rows whose cast and not-null rules passed, so the cast cannot fail.
    """

    sequence, type_name = config.watermark_column, config.sequence_type
    if not type_name or not hasattr(frame, "columns"):
        return frame
    return frame.selectExpr(
        *(
            f"CAST(`{name}` AS {type_name}) AS `{name}`" if name == sequence else f"`{name}`"
            for name in frame.columns
        )
    )


def quarantine_frame(frame: Any, config: PipelineConfig, internal: str) -> Any:
    """The quarantine shape: bronze's columns and types, plus ``failed_rules``.

    Bronze casts its sequence column (``_typed_sequence``); quarantine does the same with
    TRY_CAST, because its rows are the ones that may not convert. A value that does not convert
    is NULL in the column and kept as text in ``_rescued_data`` under the column's name, merged
    into what Auto Loader already rescued. A table with no rescue column gets one here.
    The pipeline and a backfill both use this, so the two write the same shape.
    """

    if not hasattr(frame, "selectExpr"):
        return frame
    # A schema check that only warns (``new_columns`` under rescue) never sent a row here, so it is
    # not named as a reason: the rule that did is. The warning stays in ledger_detail.
    noted = [
        rule.name
        for rule in compile_rules(config)
        if rule.origin == "schema" and rule.action == "warn"
    ]
    reasons = (
        f"filter({DQ_COLUMN}, rule -> rule NOT IN ({', '.join(repr(n) for n in noted)}))"
        if noted
        else DQ_COLUMN
    )
    frame = frame.selectExpr(f"* EXCEPT ({internal})", f"{reasons} AS failed_rules")
    sequence, type_name = config.watermark_column, config.sequence_type
    if not sequence or not type_name or not hasattr(frame, "columns"):
        return frame
    return frame.selectExpr(*rescued_cast_exprs(list(frame.columns), sequence, type_name))


def rescued_cast_exprs(columns: list[str], column: str, type_name: str) -> list[str]:
    """Select list that TRY_CASTs ``column`` and keeps an unconvertible value in _rescued_data."""

    lost = f"`{column}` IS NOT NULL AND TRY_CAST(`{column}` AS {type_name}) IS NULL"
    kept = f"map('{column}', CAST(`{column}` AS STRING))"
    if RESCUED_DATA in columns:
        earlier = (
            f"coalesce(from_json({RESCUED_DATA}, 'MAP<STRING, STRING>'), "
            "CAST(map() AS MAP<STRING, STRING>))"
        )
        rescued = (
            f"CASE WHEN {lost} THEN to_json(map_concat({earlier}, {kept})) "
            f"ELSE {RESCUED_DATA} END AS {RESCUED_DATA}"
        )
    else:
        rescued = f"CASE WHEN {lost} THEN to_json({kept}) END AS {RESCUED_DATA}"
    exprs = [
        f"TRY_CAST(`{name}` AS {type_name}) AS `{name}`"
        if name == column
        else (rescued if name == RESCUED_DATA else f"`{name}`")
        for name in columns
    ]
    if RESCUED_DATA not in columns:
        exprs.append(rescued)
    return exprs


# Change history bronze and quarantine keep, so a silver run that was down for days can still
# read exactly what changed. Delta removes change files older than the retention.
CHANGE_FEED_RETENTION = "interval 30 days"
# Columns the pipeline stamps on every load. An SCD2 table must not open a version because of them.
UNTRACKED_COLUMNS = (SRC_FILE_PATH, SRC_FILE_NAME, BATCH_ID, INGEST_TIMESTAMP, BUSINESS_DATE)
_BATCH_ID: str | None = None
_BATCH_STARTED: datetime | None = None
# The per-file status of a file. FAILED means a row of it broke a ``fail`` rule and the file is blocked.
FILE_STATUS = "file_status"
FILE_FAILED = "FAILED"
FILE_WARNING = "WARNING"
FILE_PROCESSED = "PROCESSED"
# A clock that runs a little behind the cluster's must not hide rows of this run.
_CLOCK_SLACK = timedelta(minutes=5)


def batch_id() -> str:
    """The id of this pipeline run, written to every row as ``_batch_id``.

    Pipeline code cannot read its own update id, so one id is made when the run's code loads.
    That happens once per update, so every micro-batch of the run shares it. The recorder, in
    the same process, writes it to ``load_ledger.batch_id`` beside the real update id.
    """

    global _BATCH_ID, _BATCH_STARTED
    if _BATCH_ID is None:
        _BATCH_ID = str(uuid.uuid4())
        _BATCH_STARTED = datetime.now(UTC)
    return _BATCH_ID


def files_name(config: PipelineConfig) -> str:
    """The private per-file dataset of a table that has a ``fail`` rule."""

    return f"{config.pipeline_id}_files"


def blocked_check_name(config: PipelineConfig) -> str:
    """The private dataset whose failure fails the update when a file was blocked."""

    return f"{config.pipeline_id}_blocked_check"


def has_blocking(config: PipelineConfig) -> bool:
    """True when a file of this table can be blocked: it is read from files and has a ``fail`` rule."""

    return is_file_load(config) and bool(blocking_rules(compile_rules(config)))


def has_dropping(config: PipelineConfig) -> bool:
    """True when a rule of this file table drops a row: kept in no table, so no file count can see it.

    The checks the framework adds count too: a table with no quarantine drops a row with no key.
    """

    return is_file_load(config) and any(rule.action == "drop" for rule in compile_rules(config))


def stops_on_drift(config: PipelineConfig) -> bool:
    """True when a new column in a file stops the update (``schema_evolution: fail``)."""

    return (
        is_file_load(config)
        and config.schema_evolution == "fail"
        and config.file_format in SCHEMA_EVOLUTION_FORMATS
        # A fixed-width line is cut by the framework, so extra text blocks its file (a fail rule).
        and config.file_format != "fixed_width"
    )


def has_warning(config: PipelineConfig) -> bool:
    """True when a rule of this file table keeps a row that broke it, with a warning.

    Bronze does not say which rules a row broke, so only the staged rows can tell a file's ledger
    row which rows were kept in spite of a rule. Only the table's own rules count: a new column or
    a rescued value shows in ``_rescued_data``, which bronze keeps.
    """

    return is_file_load(config) and any(rule.action == "warn" for rule in config.active_rules)


def has_file_counts(config: PipelineConfig) -> bool:
    """True when the table needs the per-file dataset, for exact counts in ``ledger_detail``.

    A blocked file's good rows and a row a ``drop`` rule removed are read and then kept nowhere, so
    bronze and quarantine cannot give a file's ``rows_read`` or ``rows_dropped``. A row a ``warn``
    rule kept is in bronze, but nothing there says it broke the rule. Only this dataset can say. A
    table with none of these gets no extra dataset.
    """

    return has_blocking(config) or has_dropping(config) or has_warning(config)


def _rescued_keys(column: str) -> str:
    """Which columns hold a rescued value in a group of rows, as text."""

    return (
        # collect_list leaves out a NULL, so a row with nothing rescued adds nothing to the group
        "array_join(array_sort(array_distinct(flatten(collect_list("
        f"CASE WHEN {column} IS NOT NULL THEN "
        f"filter(map_keys(from_json({column}, 'map<string,string>')), key -> key <> '_file_path') END"
        ")))), ', ')"
    )


def recon_sum_column(config: PipelineConfig) -> str | None:
    """The column a file's rows are added up in, when the table's control gives a sum to check."""

    zipped = config.zip
    if zipped is None or zipped.control.sum is None:
        return None
    return zipped.control.sum_column


def files_sql(
    staged: str,
    blocking: list[str],
    *,
    this_run: bool = True,
    quarantine: bool = True,
    rescued: bool = False,
    sum_column: str | None = None,
) -> str:
    """One row per file: counts and status, from the staged rows.

    With ``sum_column`` (the control's sum column) the file's rows are also added up by what became of
    them: loaded, quarantined, dropped (a blocked file's good rows too), and how many values were not
    numbers. A dropped row is kept nowhere, so this is the only place its amount is known.

    A file with a row that broke a ``fail`` rule is ``FAILED``: none of its rows load (``rows_loaded``
    is 0, its good rows are ``rows_blocked``) and its bad rows are in quarantine. The run is found by
    ``_batch_id`` and, so Delta can skip older files, by the load time the staged table is clustered
    on. A backfill passes ``this_run=False`` for a view that holds only the rows it is counting.
    With ``quarantine=False`` (a table without one) the bad rows of a blocked file are kept
    nowhere, so they count as dropped, not quarantined.
    """

    run = batch_id()
    since = (_BATCH_STARTED or datetime.now(UTC)) - _CLOCK_SLACK
    scope = (
        f"WHERE {BATCH_ID} = {sql_string(run)} "
        f"AND {INGEST_TIMESTAMP} >= TIMESTAMP '{since.strftime('%Y-%m-%d %H:%M:%S')}+00:00' "
        if this_run
        else ""
    )
    names = ", ".join(sql_string(name) for name in blocking)
    blockers = (
        f"array_join(array_intersect(array_distinct(flatten(collect_list({DQ_COLUMN}))), "
        f"array({names})), ', ')"
        if blocking
        else "''"
    )
    keys = _rescued_keys("_rescued_data") if rescued else "''"
    kept_bad = "('fail', 'quarantine')" if quarantine else "('quarantine')"
    lost_bad = "('drop')" if quarantine else "('drop', 'fail')"
    if sum_column:
        value = f"try_cast(`{sum_column}` AS DECIMAL(38,9))"
        failing = f"count_if({DQ_RESULT} = 'fail') > 0"
        sums = (
            f"CASE WHEN {failing} THEN CAST(0 AS DECIMAL(38,9)) ELSE "
            f"coalesce(sum(CASE WHEN {DQ_RESULT} = 'pass' THEN {value} END), 0) END AS sum_loaded, "
            f"coalesce(sum(CASE WHEN {DQ_RESULT} IN {kept_bad} THEN {value} END), 0) "
            "AS sum_quarantined, "
            f"coalesce(sum(CASE WHEN {DQ_RESULT} IN {lost_bad} THEN {value} END), 0) "
            "AS sum_dropped, "
            f"CASE WHEN {failing} THEN coalesce(sum(CASE WHEN {DQ_RESULT} = 'pass' THEN {value} END), 0) "
            "ELSE CAST(0 AS DECIMAL(38,9)) END AS sum_blocked, "
            f"count_if(`{sum_column}` IS NOT NULL AND trim(CAST(`{sum_column}` AS STRING)) <> '' "
            f"AND {value} IS NULL) AS sum_unparsable, "
        )
    else:
        sums = ""
    return (
        f"SELECT {SRC_FILE_PATH}, {SRC_FILE_NAME}, {BATCH_ID}, "
        f"{sums}"
        "count(*) AS rows_read, "
        f"CASE WHEN count_if({DQ_RESULT} = 'fail') > 0 THEN 0 "
        f"ELSE count_if({DQ_RESULT} = 'pass') END AS rows_loaded, "
        f"count_if({DQ_RESULT} IN {kept_bad}) AS rows_quarantined, "
        f"count_if({DQ_RESULT} IN {lost_bad}) AS rows_dropped, "
        f"CASE WHEN count_if({DQ_RESULT} = 'fail') > 0 "
        f"THEN count_if({DQ_RESULT} = 'pass') ELSE 0 END AS rows_blocked, "
        f"count_if({DQ_RESULT} = 'pass' AND size({DQ_COLUMN}) > 0) AS rows_warned, "
        f"{keys} AS rescued_keys, "
        f"CASE WHEN count_if({DQ_RESULT} = 'fail') > 0 THEN '{FILE_FAILED}' "
        f"WHEN count_if({DQ_RESULT} <> 'pass' OR size({DQ_COLUMN}) > 0) > 0 "
        f"THEN '{FILE_WARNING}' "
        f"ELSE '{FILE_PROCESSED}' END AS {FILE_STATUS}, "
        f"{blockers} AS blocking_rules, "
        f"array_join(array_sort(array_distinct(flatten(collect_list({DQ_COLUMN})))), ', ') "
        "AS failed_rules "
        f"FROM {staged} {scope}"
        f"GROUP BY {SRC_FILE_PATH}, {SRC_FILE_NAME}, {BATCH_ID}"
    )


# Delta keeps statistics on the first 32 columns only, and liquid clustering refuses a column that
# has none (DELTA_CLUSTERING_COLUMN_MISSING_STATS). The load time that every table clusters on is
# written after the declared columns and a few audit columns, so a table of about 20 columns or more
# would fail on its first write unless the statistics reach it.
DELTA_STATS_COLUMNS = 32
AUDIT_COLUMN_ROOM = 13


def stats_columns(config: PipelineConfig) -> str | None:
    """``delta.dataSkippingNumIndexedCols`` for a table wide enough that its clustering columns fall
    past the first 32, or none when Delta's default already reaches them."""

    width = len(config.columns) + AUDIT_COLUMN_ROOM
    return str(width) if width > DELTA_STATS_COLUMNS else None


def _table_options(config: PipelineConfig, layer: str) -> dict[str, Any]:
    """Comment, properties, and clustering for a table the pipeline publishes."""

    options = _table_base(config, layer)
    wide = stats_columns(config)
    if wide and "cluster_by" in options:
        options["table_properties"]["delta.dataSkippingNumIndexedCols"] = wide
    return options


def _table_base(config: PipelineConfig, layer: str) -> dict[str, Any]:

    tags = config.tags.get(layer) or config.tags.get("bronze")
    classification = tags.classification if tags else ""
    described = {"bronze": config.description, "quarantine": config.quarantine_description}
    options: dict[str, Any] = {
        "comment": described.get(layer)
        or (
            f"{layer.capitalize()} for {config.pipeline_id} from source system "
            f"{config.source_system} ({config.data_domain}). Technical owner "
            f"{config.technical_owner}. Classification {classification}."
            + (" failed_rules lists the rules each row failed." if layer == "quarantine" else "")
        ),
        "table_properties": {
            "quality": layer,
            "lakeflow_framework.pipeline_id": config.pipeline_id,
        },
    }
    if layer == "staged":
        options["private"] = True
        if is_file_load(config):
            options["cluster_by"] = [INGEST_TIMESTAMP]
        return options
    if layer == "files":
        # Published, and only for a table with a ``fail`` rule. The event hook reads it for
        # exact per-file counts: a blocked file's good rows are read and held back, so they are in
        # neither bronze nor quarantine, and only this dataset knows how many the file held.
        options["comment"] = (
            f"One row per file of the latest run of {config.pipeline_id}: counts and status."
        )
        return options
    if layer in {"bronze", "quarantine"}:
        options["table_properties"].update(
            {
                "delta.enableChangeDataFeed": "true",
                "delta.deletedFileRetentionDuration": CHANGE_FEED_RETENTION,
                "delta.logRetentionDuration": CHANGE_FEED_RETENTION,
            }
        )
    # Cluster on the load time so a reader that wants only what is newer skips the older files.
    keys = list(config.cluster_by) if layer == "bronze" else []
    if layer == "bronze" and not keys and config.uses_auto_cdc:
        keys = list(config.primary_keys)[: MAX_CLUSTER_KEYS - 1]
    if layer in {"bronze", "quarantine"} and INGEST_TIMESTAMP not in keys:
        keys = [INGEST_TIMESTAMP, *keys][:MAX_CLUSTER_KEYS]
    if keys:
        options["cluster_by"] = keys
    else:
        options["cluster_by_auto"] = True
    return options


FILE_DATE = "_file_business_date"


def _audit_exprs(
    config: PipelineConfig, batch: str | None = None, dated: bool = False
) -> list[str]:
    """Select expressions for the audit columns added when a row is staged.

    The row hash, file path, file name, and load time come from the read itself, where ``*`` is
    exactly what the source gave (see ``file_columns`` and ``load.projection_exprs``).
    """

    exprs = [f"{sql_string(batch or batch_id())} AS {BATCH_ID}"]
    # The business date: the one the file's control stated (looked up by the file's path), else the
    # day the row was loaded.
    loaded = f"CAST({INGEST_TIMESTAMP} AS DATE)"
    exprs.append(
        f"coalesce({FILE_DATE}, {loaded}) AS {BUSINESS_DATE}"
        if dated
        else f"{loaded} AS {BUSINESS_DATE}"
    )
    if config.delete_when:
        exprs.append(f"coalesce(CAST(({config.delete_when}) AS BOOLEAN), false) AS {IS_DELETED}")
    return exprs


def file_columns(loaded_at: datetime | None = None) -> list[str]:
    """What is added to a row as it is read from a file: its hash, where it came from, and when.

    A backfill passes ``loaded_at`` so every evaluation of its micro-batch gives a row the same load
    time; the pipeline lets Spark stamp the moment it reads.
    """

    stamp = (
        f"TIMESTAMP '{loaded_at.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')}+00:00'"
        if loaded_at
        else "current_timestamp()"
    )
    return [
        ROW_HASH_EXPR,
        f"_metadata.file_path AS {SRC_FILE_PATH}",
        f"_metadata.file_name AS {SRC_FILE_NAME}",
        f"{stamp} AS {INGEST_TIMESTAMP}",
    ]


# Rescued text that is past the last fixed-width column, under this key.
FIXED_EXTRA = "_extra"


def read_columns(config: PipelineConfig, loaded_at: datetime | None = None) -> list[str]:
    """What a volume read selects before staging: the file's columns and ``file_columns``.

    A fixed-width file is read as lines (``value``) and cut into the spec's ``fixed_columns``. A
    piece that does not fit its declared type is NULL and kept in ``_rescued_data`` under its column
    name, and the text past the last column under ``_extra`` unless ``schema_evolution`` is none, as
    Auto Loader does for a csv. The hash is of the line the columns were cut from.
    """

    if config.file_format != "fixed_width":
        return ["*", *file_columns(loaded_at)]
    types = {column.name: column.type_name for column in config.columns}
    fields: list[str] = []
    rescued: list[str] = []
    for column in config.fixed_columns:
        piece = f"substring(value, {column.start}, {column.length})"
        type_name = types.get(column.name, "string")
        if type_name.lower() == "string":
            fields.append(f"{piece} AS {column.name}")
            continue
        typed = f"TRY_CAST({piece} AS {type_name})"
        fields.append(f"{typed} AS {column.name}")
        rescued += [
            sql_string(column.name),
            f"CASE WHEN {typed} IS NULL AND nullif(trim({piece}), '') IS NOT NULL THEN {piece} END",
        ]
    if config.schema_evolution != "none":
        end = max(column.start + column.length - 1 for column in config.fixed_columns)
        rescued += [
            sql_string(FIXED_EXTRA),
            f"CASE WHEN length(value) > {end} THEN substring(value, {end + 1}) END",
        ]
    kept = (
        f"map_filter(map({', '.join(rescued)}), (key, piece) -> piece IS NOT NULL)"
        if rescued
        else "CAST(map() AS MAP<STRING, STRING>)"
    )
    return [
        *fields,
        f"CASE WHEN size({kept}) > 0 THEN to_json({kept}) END AS {RESCUED_DATA}",
        f"sha2(value, 256) AS {SRC_ROW_HASH}",
        *file_columns(loaded_at)[1:],
    ]


def stage_frame(frame: Any, config: PipelineConfig, batch: str | None = None) -> Any:
    """The staging step: audit columns, the rules each row failed, and what each row's failures
    mean for it. The main pipeline and a backfill both run exactly this, so a row is judged the
    same way whichever loaded it. ``frame`` already has ``file_columns`` added."""

    rules = compile_rules(config)
    # What the file really has decides what is a new column and what a value that did not fit.
    columns = getattr(frame, "columns", None)
    if columns is not None:
        rules = with_columns(rules, columns)
    dated = _states_a_date(config) and hasattr(frame, "sparkSession") and _has_path(columns)
    if dated:
        frame = _with_file_dates(frame, config)
    staged = frame.selectExpr(
        "*", *_audit_exprs(config, batch, dated), f"{failed_rules_sql(rules)} AS {DQ_COLUMN}"
    )
    if dated:
        staged = staged.drop(FILE_DATE)
    if is_file_load(config):
        staged = staged.selectExpr("*", f"{result_sql(rules)} AS {DQ_RESULT}")
    return staged


def _states_a_date(config: PipelineConfig) -> bool:
    return config.zip is not None and config.zip.control.date is not None


def _has_path(columns: Any) -> bool:
    return columns is not None and SRC_FILE_PATH in list(columns)


def _with_file_dates(frame: Any, config: PipelineConfig) -> Any:
    """Add each row's file's business date, from what the unpack step recorded for it. A file with
    none gets NULL, and the row takes the load day. The recorded dates are read as they are when the
    batch starts, and the latest per path counts, so a file taken again does not double its rows."""

    spark = frame.sparkSession
    dates = spark.sql(
        f"SELECT path AS _bd_path, max_by(business_date, recorded_at) AS {FILE_DATE} "
        f"FROM {config.catalog}.framework_meta.business_dates "
        f"WHERE dataflow = {sql_string(config.pipeline_id)} GROUP BY path"
    )
    on = f"regexp_replace({SRC_FILE_PATH}, '^dbfs:', '') = _bd_path"
    from pyspark.sql import functions as F

    return frame.join(dates, F.expr(on), "left").drop("_bd_path")


def _register(graph: Graph, pipelines: Any, spark: Any, config: PipelineConfig) -> None:
    by_kind = {dataset.kind: dataset for dataset in graph.datasets}
    raw, staged, valid = by_kind.get("raw"), by_kind["staged"], by_kind.get("valid")
    bronze, quarantine = by_kind["bronze"], by_kind.get("quarantine")
    options = get_strategy(config.load_method).options(config)
    persisted = pipelines.materialized_view if config.is_batch else pipelines.table

    def _reader() -> Any:
        return spark.read if config.is_batch else spark.readStream

    def _read_files() -> Any:
        reader = spark.readStream.format("cloudFiles")
        for key, value in options.items():
            reader = reader.option(key, value)
        return reader.load(config.path)

    def _read_source() -> Any:
        if config.load_method == "volume_files":
            frame = _read_files()
            return (
                frame.selectExpr(*read_columns(config)) if hasattr(frame, "selectExpr") else frame
            )
        elif config.load_method == "database_table":
            frame = spark.read.table(config.source_reference())
            extra = [ROW_HASH_EXPR, f"current_timestamp() AS {INGEST_TIMESTAMP}"]
        elif raw is not None:
            return _reader().table(raw.name)
        else:
            raise MetadataNotFound(f"{config.pipeline_id} has no source table to read")
        return frame.selectExpr("*", *extra) if hasattr(frame, "selectExpr") else frame

    def _staged() -> Any:
        frame = _read_source()
        if not hasattr(frame, "selectExpr"):
            raise TypeError(
                "pipeline frames must support .selectExpr; inject a DataFrame-like test double"
            )
        return stage_frame(frame, config)

    registered = _staged
    if graph.expectations:
        registered = pipelines.expect_all(dict(graph.expectations))(registered)
    if graph.fail_expectations:
        # A row that breaks one of these fails the update, so nothing of that run reaches bronze.
        registered = pipelines.expect_all_or_fail(dict(graph.fail_expectations))(registered)
    persisted(name=staged.name, **_table_options(config, "staged"))(registered)

    internal = f"{DQ_COLUMN}, {DQ_RESULT}" if is_file_load(config) else DQ_COLUMN

    def _passing(where: str, blocked_by: str | None = None) -> Any:
        """The rows that pass, without the two rule columns, with the sequence column typed.

        With ``blocked_by`` (a table that has a ``fail`` rule) the rows of a blocked file are left
        out too: a file is read once, so a blocked file is never retried, and none of its rows may
        reach bronze. Its bad rows are in quarantine.
        """

        frame = _filtered(_reader().table(staged.name), where)
        if blocked_by:
            blocked = (
                spark.read.table(blocked_by)
                .filter(f"{FILE_STATUS} = '{FILE_FAILED}'")
                .select(SRC_FILE_PATH, BATCH_ID)
            )
            frame = frame.join(blocked, [SRC_FILE_PATH, BATCH_ID], "left_anti")
        if hasattr(frame, "selectExpr"):
            frame = frame.selectExpr(f"* EXCEPT ({internal})")
        return _typed_sequence(frame, config)

    if valid is not None:
        pipelines.temporary_view(name=valid.name)(
            lambda: _passing(valid.detail["where"], valid.detail.get("blocked_by"))
        )

    files_dataset = by_kind.get("files")
    if files_dataset is not None:

        @pipelines.materialized_view(name=files_dataset.name, **_table_options(config, "files"))
        def _files() -> Any:
            return spark.sql(
                files_sql(
                    staged.name,
                    files_dataset.detail["blocking"],
                    quarantine=config.has_quarantine,
                    rescued=keeps_rescued(config),
                    sum_column=recon_sum_column(config),
                )
            )

        check = by_kind.get("blocked_check")
        if check is not None:
            # Runs after bronze and quarantine have finished, so the blocked files are already
            # read when it fails the update. A failing load flow would leave Auto Loader's
            # checkpoint behind and the next run would read the file again. Private.
            @pipelines.expect_all_or_fail({"no_file_blocked_by_fail_rule": "1 = 0"})
            @pipelines.materialized_view(name=check.name, private=True)
            def _blocked_check() -> Any:
                return spark.sql(
                    f"SELECT {SRC_FILE_NAME}, rows_read, rows_quarantined, rows_blocked, "
                    f"blocking_rules FROM {files_dataset.name} "
                    f"WHERE {FILE_STATUS} = '{FILE_FAILED}'"
                )

    if bronze.relation == "auto_cdc":
        pipelines.create_streaming_table(name=bronze.name, **_table_options(config, "bronze"))
        if config.load_method == "database_table":
            snapshot: dict[str, Any] = {
                "target": bronze.name,
                "source": valid.name,
                "keys": list(config.primary_keys),
                "stored_as_scd_type": config.scd_type,
            }
            if config.scd_type == 2:
                snapshot["track_history_except_column_list"] = list(UNTRACKED_COLUMNS)
            pipelines.create_auto_cdc_from_snapshot_flow(**snapshot)
        else:
            pipelines.create_auto_cdc_flow(**graph.auto_cdc)
    else:

        @persisted(name=bronze.name, **_table_options(config, "bronze"))
        def _bronze() -> Any:
            # Through the valid view when a ``fail`` rule can block a file, else straight from staged.
            if valid is not None:
                return _reader().table(valid.name)
            return _passing(bronze.detail["where"])

    if quarantine is not None:
        where = quarantine.detail["where"]

        @persisted(name=quarantine.name, **_table_options(config, "quarantine"))
        def _quarantine() -> Any:
            return quarantine_frame(
                _filtered(_reader().table(staged.name), where), config, internal
            )

    if config.load_method == "autoloader":

        def _raw() -> Any:
            frame = _read_files()
            if hasattr(frame, "selectExpr"):
                return frame.selectExpr(*projection_exprs(config, source="file"))
            return frame

        pipelines.table(name=raw.name, **_table_options(config, "raw"))(_raw)


class UnityMetadata:
    """Read the current pipeline document from framework_meta. registry_sync writes it at deploy."""

    def __init__(self, spark: Any, catalog: str | None = None):
        self.spark = spark
        self.catalog = catalog

    def get_pipeline(self, pipeline_id: str) -> dict[str, Any] | None:
        return self.get_pipelines([pipeline_id]).get(pipeline_id)

    def get_pipelines(self, pipeline_ids: list[str]) -> dict[str, dict[str, Any]]:
        """Current config for each id. One query, so a delivery does not scan the registry per table."""

        import json

        ids: list[str] = []
        for pipeline_id in pipeline_ids:
            if not IDENTIFIER.fullmatch(pipeline_id):
                raise MetadataNotFound(f"{pipeline_id} is not a pipeline id")
            if pipeline_id not in ids:
                ids.append(pipeline_id)
        if not ids:
            return {}
        # Inside a pipeline, spark.sql is wrapped by Lakeflow and takes only the statement, so a
        # bound parameter (args=) fails. Each id is safe to inline: it matched IDENTIFIER above,
        # so it holds only letters, digits, and underscores.
        quoted = ", ".join(f"'{pipeline_id}'" for pipeline_id in ids)
        # A pipeline's default catalog is the deployment's. A job's is not, so a caller outside a
        # pipeline names the catalog.
        schema = (
            f"{require_catalog(self.catalog)}.framework_meta" if self.catalog else "framework_meta"
        )
        frame = self.spark.sql(
            f"SELECT full_name, config_json FROM {schema}.v_asset_registry_current "
            f"WHERE object_kind = 'pipeline' AND full_name IN ({quoted})"
        )
        rows = frame.collect() if hasattr(frame, "collect") else list(frame)
        found: dict[str, dict[str, Any]] = {}
        for row in rows:
            if isinstance(row, dict):
                name, payload = str(row["full_name"]), row["config_json"]
            else:
                name, payload = str(row.full_name), row.config_json
            found[name] = json.loads(payload)["config"]
        return found
