"""Load recon recorded by the pipeline itself, once per pipeline update.

A Lakeflow event hook sees every event of the update as it happens. ``UpdateRecorder`` folds
those events into counters in memory, one pass, and on the update's terminal event
(COMPLETED, FAILED, or CANCELED) it produces one ``load_ledger`` row per dataflow. The rows are
written in a single statement, so nothing re-reads the event log and nothing is computed twice.

Counts, per dataflow:

- ``rows_read``: rows the staged flow took from the source files (or source table);
- ``rows_inserted`` / ``rows_updated`` / ``rows_deleted``: what the target flow changed
  (append → inserted; CDC upsert metric → updated until the platform splits inserts);
- ``rows_quarantined``: rows the quarantine flow wrote;
- ``rows_dropped``: rows rejected by drop or fail-blocked rules (single bucket).

Every count is a number. A flow that reported nothing (an update with no new files) is 0, and
so is a flow that did not complete in a failed or canceled update. ``failure_reason`` carries the
error text the update reported, or the error that stopped a spec from registering.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

from lakeflow_framework.config import BATCH_ID, INGEST_TIMESTAMP, SRC_FILE_NAME, SRC_FILE_PATH
from lakeflow_framework.load_metrics import LEDGER, LEDGER_COLUMNS
from lakeflow_framework.sqlnames import require_catalog, sql_string
from lakeflow_framework.volume_listing import list_volume_files

log = logging.getLogger(__name__)

TERMINAL_UPDATE = frozenset({"COMPLETED", "FAILED", "CANCELED"})
TERMINAL_FLOW = frozenset({"COMPLETED", "FAILED", "STOPPED", "SKIPPED", "EXCLUDED", "CANCELED"})
FLOW_DONE = frozenset({"COMPLETED", "IDLE"})
MAX_ERROR_CHARS = 4000
MAX_PART_CHARS = 1500

_COLUMN_TYPES = {
    "started_at": "TIMESTAMP",
    "ended_at": "TIMESTAMP",
    "load_date": "DATE",
    "rows_read": "BIGINT",
    "rows_inserted": "BIGINT",
    "rows_updated": "BIGINT",
    "rows_deleted": "BIGINT",
    "rows_quarantined": "BIGINT",
    "rows_dropped": "BIGINT",
    "files_read": "BIGINT",
    "files_failed": "BIGINT",
    "recorded_at": "TIMESTAMP",
}
_ROW_COLUMNS = tuple(
    column for column in LEDGER_COLUMNS if column not in {"recorded_at", "load_date"}
)


@dataclass(frozen=True)
class Dataflow:
    """One table of the delivery, as the recorder needs to find its flows in the event stream."""

    pipeline_id: str
    owner_kind: str
    owner: str
    staged: str  # the private staging table, bare name
    target: str  # catalog.schema.table
    quarantine: str  # catalog.schema.table
    append: bool = True  # False for AUTO CDC, where duplicate keys collapse so counts differ
    build_error: str | None = None  # why the spec could not be registered, when it could not
    file_load: bool = False  # a file source: per-file rows are counted from bronze and quarantine
    expect_file: bool = False  # a file must arrive every run; checked against the volume listing
    adds_columns: bool = False  # schema_evolution add_new_columns: say which columns were added
    fail_rules: tuple[str, ...] = ()  # rules whose broken rows block their file and fail the load
    blocked_check: str = ""  # the dataset whose failure fails the update when a file was blocked
    files: str = ""  # catalog.schema.table of the per-file counts, for a table with a fail rule
    path: str = ""  # where the files land, for the message when none came
    path_glob: str = ""  # which files in ``path`` count
    source_kind: str = ""  # sftp_files / sharepoint_files / database / …
    run_as: str = ""  # configured service principal, empty when default
    sum_column: str = ""  # the control's sum column, when the table has a sum to check


@dataclass
class _Flow:
    status: str | None = None
    metrics: dict[str, int] = field(default_factory=dict)
    expectations: dict[str, dict[str, int]] = field(default_factory=dict)


@dataclass
class _Update:
    pipeline_uuid: str | None = None
    pipeline_name: str | None = None
    started: datetime | None = None  # the first flow event
    first_seen: datetime | None = None  # the first event of any kind
    flows: dict[str, _Flow] = field(default_factory=dict)
    errors: list[tuple[str | None, str]] = field(default_factory=list)


class UpdateRecorder:
    """Fold a pipeline update's events into ledger rows. Pure Python: no Spark, no I/O."""

    def __init__(
        self,
        job_name: str,
        layer: str,
        dataflows: list[Dataflow],
        batch_id: str | None = None,
        *,
        load_kind: str = "regular",
    ):
        self.job_name = job_name
        self.layer = layer
        self.dataflows = dataflows
        # The id every bronze row of this run carries (_batch_id). The ledger keeps it beside the
        # real update id, because pipeline code cannot read the update id to stamp rows with it.
        self.batch_id = batch_id
        self.load_kind = load_kind
        self._updates: dict[str, _Update] = {}
        self._done: set[str] = set()

    def handle(self, event: dict[str, Any]) -> list[dict[str, Any]] | None:
        """Take one event. Returns the update's ledger rows once, on its terminal event."""

        origin = event.get("origin") or {}
        update_id = origin.get("update_id")
        if not update_id or update_id in self._done:
            return None
        update = self._updates.setdefault(update_id, _Update())
        update.pipeline_uuid = update.pipeline_uuid or origin.get("pipeline_id")
        update.pipeline_name = update.pipeline_name or origin.get("pipeline_name")
        moment = _moment(event.get("timestamp"))
        if moment and (update.first_seen is None or moment < update.first_seen):
            update.first_seen = moment
        # The load starts with its first flow, not with the update waiting for serverless compute.
        if (
            moment
            and event.get("event_type") == "flow_progress"
            and (update.started is None or moment < update.started)
        ):
            update.started = moment
        if str(event.get("level") or "").upper() == "ERROR":
            text = _error_text(event)
            if text:
                update.errors.append((_text(origin.get("flow_name")), text))
        kind = event.get("event_type")
        details = _mapping(event.get("details"))
        state = None
        if kind == "flow_progress":
            self._flow_progress(update, origin, _mapping(details.get("flow_progress")), event)
            # The update's own terminal event arrives as the pipeline shuts down, and a hook that
            # writes then can be cut off. Every flow finishing is the same fact, a moment earlier.
            state = self._all_flows_finished(update)
        elif kind == "update_progress":
            state = str(_mapping(details.get("update_progress")).get("state") or "").upper()
        if state in TERMINAL_UPDATE:
            self._done.add(update_id)
            del self._updates[update_id]
            return self._rows(update_id, update, str(state), moment or _now())
        return None

    def _expected_tables(self) -> list[str]:
        return [
            table
            for flow in self.dataflows
            if flow.build_error is None
            for table in (flow.staged, flow.target, flow.quarantine, flow.files, flow.blocked_check)
            if table
        ]

    def _all_flows_finished(self, update: _Update) -> str | None:
        """The update's outcome once every flow this delivery runs has a terminal status."""

        tables = self._expected_tables()
        if not tables:
            return None
        statuses = []
        for table in tables:
            flow = self._flow(update, table)
            if flow is None or flow.status not in TERMINAL_FLOW:
                return None
            statuses.append(flow.status)
        if "FAILED" in statuses:
            return "FAILED"
        if "CANCELED" in statuses or "STOPPED" in statuses:
            return "CANCELED"
        return "COMPLETED"

    def _flow_progress(
        self, update: _Update, origin: dict[str, Any], progress: dict[str, Any], event: dict
    ) -> None:
        name = _key(origin.get("flow_name"))
        if not name:
            return
        flow = update.flows.setdefault(name, _Flow())
        status = progress.get("status")
        if status:
            flow.status = str(status).upper()
        # Metrics are totals for the flow in this update, so the largest seen is the count.
        for metric, value in _mapping(progress.get("metrics")).items():
            number = _number(value)
            if number is not None:
                flow.metrics[metric] = max(flow.metrics.get(metric, 0), number)
        for check in _expectations(_mapping(progress.get("data_quality")).get("expectations")):
            flow.expectations[str(check.get("name"))] = {
                "passed_records": _number(check.get("passed_records")) or 0,
                "failed_records": _number(check.get("failed_records")) or 0,
            }

    def _rows(
        self, update_id: str, update: _Update, state: str, ended: datetime
    ) -> list[dict[str, Any]]:
        return [self._row(update_id, update, state, ended, flow) for flow in self.dataflows]

    def _row(
        self, update_id: str, update: _Update, state: str, ended: datetime, flow: Dataflow
    ) -> dict[str, Any]:
        healthy = state == "COMPLETED" and flow.build_error is None
        staged = self._flow(update, flow.staged)
        target = self._flow(update, flow.target)
        quarantine = self._flow(update, flow.quarantine)
        counted = {
            "staged": _usable(staged, healthy),
            "target": _usable(target, healthy),
            "quarantine": _usable(quarantine, healthy),
        }
        read = _count(staged, "num_output_rows") if counted["staged"] else 0
        upserted = _count(target, "num_upserted_rows") if counted["target"] else 0
        deleted = _count(target, "num_deleted_rows") if counted["target"] else 0
        written = 0
        if counted["target"] and target is not None:
            if "num_output_rows" in target.metrics:
                written = target.metrics["num_output_rows"]
            else:
                written = upserted + deleted
        quarantined = _count(quarantine, "num_output_rows") if counted["quarantine"] else 0
        # Append → rows_inserted; CDC upsert metric → rows_updated (platform does not split inserts).
        if flow.append and "num_output_rows" in (target.metrics if target else {}):
            inserted, updated = written, 0
        elif upserted:
            inserted, updated = 0, upserted
        else:
            inserted, updated = written, 0
        target_status = _status(target, state, flow.build_error)
        quarantine_status = _status(quarantine, state, flow.build_error)
        failed = (
            flow.build_error is not None
            or target_status in {"FAILED", "CANCELED"}
            or quarantine_status in {"FAILED", "CANCELED"}
            or (state != "COMPLETED")
        )
        started = update.started or update.first_seen or ended
        reason = self._reason(update_id, update, state, flow) if failed else None
        if (
            failed
            and not reason
            and quarantine_status in {"FAILED", "CANCELED"}
            and target_status not in {"FAILED", "CANCELED"}
        ):
            reason = f"quarantine flow status {quarantine_status}"
        row: dict[str, Any] = {
            "layer": self.layer,
            "job_name": self.job_name,
            "started_at": started,
            "update_id": update_id,
            "dataflow": flow.pipeline_id,
            "load_kind": self.load_kind,
            "target_status": target_status,
            "ended_at": ended,
            "batch_id": self.batch_id,
            "job_run_id": None,
            "update_pipeline_uuid": update.pipeline_uuid,
            "source_kind": flow.source_kind or "",
            "run_as": flow.run_as or "",
            "target_table": flow.target or None,
            "rows_read": read,
            "rows_inserted": inserted,
            "rows_updated": updated,
            "rows_deleted": deleted,
            "rows_quarantined": quarantined,
            "rows_dropped": 0,
            "files_read": 0,
            "files_failed": 0,
            "failure_reason": reason,
            # Not ledger columns: what the per-file rows and the arrival check are built from.
            "_file_load": flow.file_load,
            "_files_table": flow.files,
            "_expect_file": flow.expect_file,
            "_adds_columns": flow.adds_columns,
            "_fail_rules": flow.fail_rules,
            "_path": flow.path,
            "_path_glob": flow.path_glob,
            "_append": flow.append,
            "_quarantine_table": flow.quarantine or None,
            "_sum_column": flow.sum_column,
            # The read itself did not finish: what this run did not count, it did not see.
            "_read_failed": bool(failed)
            and (staged is None or staged.status in {"FAILED", "CANCELED", "STOPPED"}),
            "_new_fields": new_fields(" ".join(text for _name, text in update.errors))
            if failed
            else [],
            "_drift_file": drift_file(" ".join(text for _name, text in update.errors))
            if failed
            else None,
            "_drift_types": drift_types(" ".join(text for _name, text in update.errors))
            if failed
            else {},
        }
        flows_counted = (
            counted["staged"]
            and counted["target"]
            and (counted["quarantine"] or not flow.quarantine)
        )
        if flow.append and flows_counted:
            # What was read and kept nowhere is dropped: a row a drop rule removed, and the good
            # rows of a blocked file. Per-file rows cannot say. This holds when the update failed
            # because a file was blocked, as long as these flows finished.
            row["rows_dropped"] = max(read - inserted - quarantined, 0)
        if flow.fail_rules and counted["staged"] and staged is not None:
            # Rows that broke a ``fail`` rule, from the staged flow's own expectations. A table
            # with no quarantine keeps those rows nowhere, so the files cannot show them.
            hits = {
                name: staged.expectations[name]["failed_records"]
                for name in flow.fail_rules
                if staged.expectations.get(name, {}).get("failed_records")
            }
            if hits:
                row["_fail_hits"] = hits
        return row

    def _flow(self, update: _Update, table: str) -> _Flow | None:
        for name, flow in update.flows.items():
            if _same_table(name, table):
                return flow
        return None

    def _reason(self, update_id: str, update: _Update, state: str, flow: Dataflow) -> str:
        if flow.build_error:
            return _clip(flow.build_error)
        # Empty names left out: "" is "in" every key, so a table without quarantine would claim
        # every other table's error in the same delivery.
        own = tuple(
            name
            for name in (
                _key(flow.staged),
                _key(flow.target),
                _key(flow.quarantine),
                flow.pipeline_id.lower(),
            )
            if name
        )
        parts: list[str] = []
        for name, text in update.errors:
            key = _key(name)
            if key and not any(_same_table(key, table) or table in key for table in own):
                continue  # another table's error in the same delivery
            if text not in parts:
                parts.append(text)
        if not parts:
            parts.append(f"pipeline update {update_id} ended {state} and reported no error message")
        joined = " ".join(parts)
        gone = missing_file(joined)
        if gone:
            return _clip(missing_file_reason(gone))
        fields = new_fields(joined)
        if fields:
            # Auto Loader refused the file because schema_evolution is fail. Say it plainly: the
            # stream's own text is pages long.
            return _clip(new_fields_reason(fields, drift_file(joined), drift_types(joined)))
        return _clip("; ".join(parts))


_NEW_FIELDS = re.compile(r"UNKNOWN_FIELD_EXCEPTION[.\w]*\]?[^\[]*\[([^\]]*)\]")


_MISSING_FILE = re.compile(
    r"CLOUD_FILE_SOURCE_FILE_NOT_FOUND\]?[^/]*(/Volumes/\S+?)(?:\s+but|\\n|\s|$)"
)


def missing_file(text: str) -> str | None:
    """The file Auto Loader had listed and then could not find when it read it."""

    found = _MISSING_FILE.search(text or "")
    return found.group(1).rstrip(".,;") if found else None


def missing_file_reason(path: str) -> str:
    return (
        f"file not found: {path.rsplit('/', 1)[-1]} was listed by Auto Loader and then moved or "
        f"deleted before it was read ({path}). Nothing of this run was loaded. A file the job moved "
        "to _failed or _backfilled is skipped from now on (ignoreMissingFiles); look in those folders"
    )


def new_fields(text: str) -> list[str]:
    """The columns Auto Loader refused because they are not in the table (``schema_evolution: fail``)."""

    found = _NEW_FIELDS.search(text or "")
    if not found:
        return []
    return [name.strip() for name in found.group(1).split(",") if name.strip()]


_DRIFT_FILE = re.compile(r"Unknown fields inside file path:\s*(\S+?)(?:\\n|\s|$)")
# The start of the file row's message for a file refused for schema drift. ``failed_files`` parks
# files whose latest row starts with it.
DRIFT_MESSAGE = "schema drift"


def drift_file(text: str) -> str | None:
    """The file whose new columns stopped the update, as Auto Loader names it."""

    found = _DRIFT_FILE.search(text or "")
    return found.group(1).rstrip(".,;") if found else None


_DRIFT_TYPES = re.compile(r"Rescued file schema:\s*(.+?)\s*(?:SQLSTATE|\\n|\n|$)")


def drift_types(text: str) -> dict[str, str]:
    """Each new column's type as Auto Loader read it from the file, lower case, by name."""

    found = _DRIFT_TYPES.search(text or "")
    if not found:
        return {}
    types: dict[str, str] = {}
    for part in found.group(1).split(","):
        name, _, kind = part.strip().partition(" ")
        if name and kind:
            types[name.strip("`")] = kind.strip().lower()
    return types


def _spec_lines(fields: list[str], types: dict[str, str]) -> str:
    return " ".join(f"- {{ name: {name}, type: {types.get(name, '<type>')} }}" for name in fields)


def new_fields_reason(
    fields: list[str], path: str | None = None, types: dict[str, str] | None = None
) -> str:
    """The load row's reason for a run stopped because a file has new columns."""

    types = types or {}
    where = path.rsplit("/", 1)[-1] if path else "a file"
    listed = ", ".join(f"{name} ({types[name]})" if name in types else name for name in fields)
    return (
        f"{DRIFT_MESSAGE}: {where} has new column(s) the table does not have: {listed}. "
        "schema_evolution is fail, so the update stopped and nothing of this run was loaded. The "
        "job moves the file to _failed so it is not read again. To fix it, add the column(s) to "
        "the spec under raw_to_bronze.columns with the data type each should have "
        f"({_spec_lines(fields, types)}; the type shown is how the file was read), deploy, then "
        "run framework_backfill with mode failed and the file's path to load it"
    )


def drift_file_message(
    fields: list[str], types: dict[str, str] | None = None, rows: int | None = None
) -> str:
    """The file row's message for a file refused because it has new columns."""

    types = types or {}
    listed = ", ".join(f"{name} ({types[name]})" if name in types else name for name in fields)
    held = f"{rows} row(s) in the file, none loaded" if rows is not None else "row count unknown"
    return (
        f"{DRIFT_MESSAGE}: new column(s) the table does not have: {listed} (schema_evolution "
        f"fail). {held}; moved to _failed. Add them under raw_to_bronze.columns with their data "
        f"type ({_spec_lines(fields, types)}), deploy, and reload this file with framework_backfill "
        "mode failed"
    )


LEDGER_SCHEMA = ", ".join(
    f"{column} {_COLUMN_TYPES.get(column, 'STRING')}" for column in LEDGER_COLUMNS
)
# Retired dual-write extras; kept so older tests importing these names still collect.
EXTRA_LEDGER_COLUMNS: tuple[str, ...] = ()
PIPELINE_METRIC_NAMES: tuple[str, ...] = ()


def metric_records(rows: list[dict[str, Any]], recorded_at: datetime) -> list[tuple]:
    """Retired: load_metric dual-write is gone. Returns an empty list."""

    return []


_RUN_AS: dict[int, str] = {}


def effective_run_as(spark: Any) -> str:
    """Who this process runs as (the deployer, or the service principal), for a ledger row whose source
    names no ``run_as``. Empty when it cannot be asked, and asked once."""

    key = id(spark)
    if key not in _RUN_AS:
        try:
            value = spark.sql("SELECT current_user() AS me").collect()[0][0]
            _RUN_AS[key] = value if isinstance(value, str) else ""
        except Exception:
            _RUN_AS[key] = ""
    return _RUN_AS[key]


LEDGER_DETAIL = "ledger_detail"
FILE_LEDGER = LEDGER_DETAIL  # alias for older call sites / tests mid-refactor
DETAIL_COLUMNS = (
    "update_id",
    "dataflow",
    "recorded_at",
    "detail_kind",
    "status",
    "load_date",
    "job_name",
    "layer",
    "load_kind",
    "target_table",
    "src_object",
    "src_file_path",
    "src_file_name",
    "rows_read",
    "rows_inserted",
    "rows_quarantined",
    "rows_dropped",
    "failed_rules",
    "blocking_rules",
    "error_message",
    # A file taken from a zip or delivery: what its control said, and what the load found. Empty
    # for every other file. Written with the row, so a load that reconciles needs no row after it.
    "recon_where",
    "recon_source",
    "recon_count",
    "recon_sum",
    "recon_actual_count",
    "recon_actual_sum",
    # What the file's rows added up to in the control's sum column, by what became of them: loaded,
    # quarantined or dropped (a dropped row is kept nowhere, so only the load can say). And how many
    # of its values were not numbers. All zero for a file with no sum to check.
    "sum_breakdown",
    # The business date the file's control states (the footer of a plain file, a field of a control
    # file), or 1970-01-01 when it states none.
    "load_business_date",
)
RECON_COLUMNS = (
    "recon_where",
    "recon_source",
    "recon_count",
    "recon_sum",
    "recon_actual_count",
    "recon_actual_sum",
)
NO_DATE = date(1970, 1, 1)
SUM_BREAKDOWN_TYPE = (
    "STRUCT<loaded: DECIMAL(38,9), quarantined: DECIMAL(38,9), dropped: DECIMAL(38,9), "
    "unparsable: BIGINT>"
)
_DETAIL_NUMBERS = frozenset(
    {
        "rows_read",
        "rows_inserted",
        "rows_quarantined",
        "rows_dropped",
        "recon_count",
        "recon_actual_count",
    }
)
_DETAIL_SUMS = frozenset({"recon_sum", "recon_actual_sum"})


def _detail_type(column: str) -> str:
    if column in _DETAIL_NUMBERS:
        return "BIGINT"
    if column in _DETAIL_SUMS:
        return "DECIMAL(38,9)"
    if column == "sum_breakdown":
        return SUM_BREAKDOWN_TYPE
    if column == "recorded_at":
        return "TIMESTAMP"
    if column in ("load_date", "load_business_date"):
        return "DATE"
    return "STRING"


def breakdown_tuple(value: Any) -> tuple[Decimal, Decimal, Decimal, int]:
    """What a file's rows added up to by outcome, as the ``sum_breakdown`` struct takes it: loaded,
    quarantined, dropped, and how many values were not numbers. From a dict or a read-back row; zeros
    when there is none."""

    data: dict[str, Any] = {}
    if value is not None:
        data = value.asDict() if hasattr(value, "asDict") else dict(value)
    zero = Decimal(0).quantize(Decimal("0.000000001"))
    return (
        _recon_sum(data.get("loaded")) or zero,
        _recon_sum(data.get("quarantined")) or zero,
        _recon_sum(data.get("dropped")) or zero,
        int(data.get("unparsable") or 0),
    )


def item_breakdown(item: dict[str, Any]) -> dict[str, Any] | None:
    """The ``sum_breakdown`` of a file the load counted, or None when it added nothing up."""

    keys = ("sum_loaded", "sum_quarantined", "sum_dropped", "sum_unparsable")
    if all(item.get(key) is None for key in keys):
        return item.get("sum_breakdown")
    return {
        "loaded": item.get("sum_loaded"),
        "quarantined": item.get("sum_quarantined"),
        "dropped": item.get("sum_dropped"),
        "unparsable": item.get("sum_unparsable"),
    }


def detail_value(column: str, value: Any) -> Any:
    """A ledger_detail value that is never NULL: what is not known is 0 for a number, ``none`` for
    ``recon_where`` (no control or recon line was declared) and empty text for any other text."""

    if column == "sum_breakdown":
        return breakdown_tuple(value)
    if column == "load_business_date":
        if isinstance(value, str) and value:
            return date.fromisoformat(value[:10])
        return value or NO_DATE
    if value is not None:
        return value
    if column in _DETAIL_NUMBERS:
        return 0
    if column in _DETAIL_SUMS:
        return Decimal(0).quantize(Decimal("0.000000001"))
    if column == "recon_where":
        return "none"
    if _detail_type(column) == "STRING":
        return ""
    return value


DETAIL_SCHEMA = ", ".join(f"{column} {_detail_type(column)}" for column in DETAIL_COLUMNS)
FILE_COLUMNS = DETAIL_COLUMNS  # alias
FILE_SCHEMA = DETAIL_SCHEMA
MAX_FILES_IN_REASON = 5


def _load_date(started_at: Any) -> Any:
    """Calendar day of the load start (UTC date), for filters and archive predicates."""

    if started_at is None:
        return None
    if hasattr(started_at, "date"):
        return started_at.date()
    return started_at


def ledger_records(rows: list[dict[str, Any]], recorded_at: datetime) -> list[tuple]:
    """The ledger rows as tuples in ``LEDGER_SCHEMA`` order. A count is never NULL."""

    out: list[tuple] = []
    for row in rows:
        values: list[Any] = []
        for column in LEDGER_COLUMNS:
            if column == "recorded_at":
                values.append(recorded_at)
            elif column == "load_date":
                values.append(_load_date(row.get("started_at") or recorded_at))
            elif column in {
                "rows_read",
                "rows_inserted",
                "rows_updated",
                "rows_deleted",
                "rows_quarantined",
                "rows_dropped",
                "files_read",
                "files_failed",
            }:
                values.append(int(row.get(column) or 0))
            else:
                value = row.get(column)
                if value is None and _COLUMN_TYPES.get(column, "STRING") == "STRING":
                    value = ""  # never NULL: empty says there is nothing to say
                values.append(value)
        out.append(tuple(values))
    return out


def _recon_count(value: Any) -> int | None:
    return int(value) if value is not None else None


def _recon_sum(value: Any) -> Decimal | None:
    return Decimal(str(value)).quantize(Decimal("0.000000001")) if value is not None else None


def file_records(rows: list[dict[str, Any]], recorded_at: datetime) -> list[tuple]:
    """One tuple per detail row (file or input) of each ledger row, in ``DETAIL_SCHEMA`` order."""

    return [
        tuple(
            detail_value(c, v)
            for c, v in zip(
                DETAIL_COLUMNS,
                (
                    row["update_id"],
                    row["dataflow"],
                    recorded_at,
                    item.get("detail_kind") or "file",
                    item["status"],
                    _load_date(row.get("started_at") or recorded_at),
                    row["job_name"],
                    row["layer"],
                    item.get("load_kind") or row.get("load_kind") or "regular",
                    row["target_table"],
                    item.get("src_object"),
                    item.get("src_file_path"),
                    item.get("src_file_name"),
                    int(item.get("rows_read") or 0),
                    int(item.get("rows_inserted") or item.get("rows_loaded") or 0),
                    int(item.get("rows_quarantined") or 0),
                    int(item.get("rows_dropped") or 0) + int(item.get("rows_blocked") or 0),
                    item.get("failed_rules") or "",
                    item.get("blocking_rules") or "",
                    item.get("error_message"),
                    item.get("recon_where"),
                    item.get("recon_source"),
                    _recon_count(item.get("recon_count")),
                    _recon_sum(item.get("recon_sum")),
                    _recon_count(item.get("recon_actual_count")),
                    _recon_sum(item.get("recon_actual_sum")),
                    item_breakdown(item),
                    item.get("load_business_date")
                    or _load_date(row.get("started_at") or recorded_at),
                ),
                strict=True,
            )
        )
        for row in rows
        for item in row.get("_files") or []
    ]


def read_files_sql(row: dict[str, Any], rescued: bool = False) -> str | None:
    """One row per file of this run, counted from what the run wrote to bronze and quarantine.

    No working table: every row of the run carries ``_batch_id``, and bronze and quarantine are
    clustered on the load time, so the time bound lets Delta skip older files. A file's quarantine
    rows hold the rules they broke, which is how a ``fail`` rule marks its file. A row dropped by a
    drop rule is kept nowhere, so it is not in any file's count (the table's ``rows_dropped``
    has it). For a table that keeps history by key, bronze counts the rows the run left there.
    With ``rescued`` (bronze has a ``_rescued_data`` column) the rows that hold rescued values
    are counted too, so a file that loaded with a new column is flagged.
    """

    batch, started, target = row.get("batch_id"), row.get("started_at"), row.get("target_table")
    if not row.get("_file_load") or not batch or not target:
        return None
    scope = f"WHERE {BATCH_ID} = {sql_string(str(batch))}"
    if isinstance(started, datetime):
        since = (started.astimezone(UTC) - LOAD_TIME_SLACK).strftime("%Y-%m-%d %H:%M:%S")
        scope += f" AND {INGEST_TIMESTAMP} >= TIMESTAMP '{since}+00:00'"
    none = "CAST(array() AS ARRAY<STRING>)"
    flag = "CASE WHEN _rescued_data IS NOT NULL THEN 1 ELSE 0 END" if rescued else "0"
    nothing = "CAST(NULL AS ARRAY<STRING>)"
    keys = (
        "CASE WHEN _rescued_data IS NOT NULL THEN "
        "filter(map_keys(from_json(_rescued_data, 'map<string,string>')), "
        "key -> key <> '_file_path') END"
        if rescued
        else nothing
    )
    column = row.get("_sum_column") or ""
    zero = "CAST(0 AS DECIMAL(38,9))"
    if column:
        value = f"try_cast(`{column}` AS DECIMAL(38,9))"
        bad = (
            f"CASE WHEN `{column}` IS NOT NULL AND trim(CAST(`{column}` AS STRING)) <> '' "
            f"AND {value} IS NULL THEN 1 ELSE 0 END"
        )
        loaded_sum, kept_sum = f"coalesce({value}, {zero})", zero
        quarantined_sum = f"coalesce({value}, {zero})"
    else:
        value, bad = zero, "0"
        loaded_sum = kept_sum = quarantined_sum = zero
    parts = [
        f"SELECT {SRC_FILE_PATH}, {SRC_FILE_NAME}, 1 AS loaded, 0 AS quarantined, "
        f"{none} AS failed, {flag} AS warned, {keys} AS rescued_keys, "
        f"{loaded_sum} AS amount_loaded, {kept_sum} AS amount_quarantined, {bad} AS unparsable "
        f"FROM {target} {scope}"
    ]
    if row.get("_quarantine_table"):
        parts.append(
            f"SELECT {SRC_FILE_PATH}, {SRC_FILE_NAME}, 0, 1, failed_rules, 0, {nothing}, "
            f"{zero}, {quarantined_sum}, {bad} FROM {row['_quarantine_table']} {scope}"
        )
    fail_rules = ", ".join(sql_string(name) for name in row.get("_fail_rules") or ())
    blockers = (
        f"array_join(array_sort(array_intersect(array_distinct(flatten(collect_list(failed))), "
        f"array({fail_rules}))), ', ')"
        if fail_rules
        else "''"
    )
    return (
        f"SELECT {SRC_FILE_PATH}, {SRC_FILE_NAME}, sum(loaded) AS rows_loaded, "
        f"sum(quarantined) AS rows_quarantined, sum(warned) AS rows_warned, "
        "sum(amount_loaded) AS sum_loaded, sum(amount_quarantined) AS sum_quarantined, "
        "sum(unparsable) AS sum_unparsable, "
        "array_join(array_sort(array_distinct(flatten(collect_list(rescued_keys)))), ', ') "
        "AS rescued_keys, "
        f"{blockers} AS blocking_rules, "
        "array_join(array_sort(array_distinct(flatten(collect_list(failed)))), ', ') "
        "AS failed_rules "
        f"FROM ({' UNION ALL '.join(parts)}) GROUP BY {SRC_FILE_PATH}, {SRC_FILE_NAME} "
        f"ORDER BY {SRC_FILE_PATH}"
    )


def read_files_table(spark: Any, row: dict[str, Any]) -> list[dict[str, Any]]:
    """The exact per-file counts of this run, from the table's own per-file dataset.

    A table that has a ``fail`` rule has one, because a blocked file's good rows are read and then
    held back: they are in neither bronze nor quarantine, so only this dataset knows how many rows
    the file held. A file blocked with 80,000 rows, 3 of them bad, reads 80,000: 3 quarantined and
    the rest dropped. Every other file of the run is counted here too.
    """

    table, batch = row.get("_files_table"), row.get("batch_id")
    found = spark.sql(
        f"SELECT * FROM {table} WHERE {BATCH_ID} = {sql_string(str(batch))} ORDER BY {SRC_FILE_PATH}"
    ).collect()
    files = []
    for item in found:
        data = item.asDict() if hasattr(item, "asDict") else dict(item)
        files.append(
            {
                "src_file_path": data.get(SRC_FILE_PATH),
                "src_file_name": data.get(SRC_FILE_NAME),
                "status": data.get("file_status"),
                "detail_kind": "file",
                "rows_read": int(data.get("rows_read") or 0),
                "rows_inserted": int(data.get("rows_loaded") or 0),
                "rows_quarantined": int(data.get("rows_quarantined") or 0),
                # a blocked file's good rows were read and kept nowhere: dropped
                "rows_dropped": int(data.get("rows_dropped") or 0)
                + int(data.get("rows_blocked") or 0),
                "failed_rules": data.get("failed_rules") or "",
                "blocking_rules": data.get("blocking_rules") or "",
                "rows_warned": int(data.get("rows_warned") or 0),
                "rescued_keys": data.get("rescued_keys") or "",
                "sum_loaded": data.get("sum_loaded"),
                "sum_quarantined": data.get("sum_quarantined"),
                # a blocked file's good rows were read and kept nowhere: dropped, with their sum
                "sum_dropped": _plus(data.get("sum_dropped"), data.get("sum_blocked")),
                "sum_unparsable": int(data.get("sum_unparsable") or 0),
            }
        )
    return files


def _plus(first: Any, second: Any) -> Decimal | None:
    if first is None and second is None:
        return None
    return Decimal(str(first or 0)) + Decimal(str(second or 0))


def _has_rescued_column(spark: Any, row: dict[str, Any]) -> bool:
    """Whether bronze has the column Auto Loader rescues into. Parquet and avro do not."""

    try:
        return "_rescued_data" in spark.table(str(row.get("target_table"))).columns
    except Exception:
        return False


def read_files(spark: Any, row: dict[str, Any]) -> list[dict[str, Any]]:
    """The per-file counts of this run, for ``ledger_detail``. Empty for a table that is not files."""

    if row.get("_files_table") and row.get("batch_id"):
        try:
            return read_files_table(spark, row)
        except Exception:
            # Count from bronze and quarantine instead: a blocked file then shows only its bad
            # rows, but the ledger row is still written.
            log.exception("load metrics: could not read the file counts of %s", row["dataflow"])
    sql = read_files_sql(row, _has_rescued_column(spark, row))
    if sql is None:
        return []
    files = []
    for item in spark.sql(sql).collect():
        data = item.asDict() if hasattr(item, "asDict") else dict(item)
        loaded = int(data.get("rows_loaded") or 0)
        quarantined = int(data.get("rows_quarantined") or 0)
        blocking = data.get("blocking_rules") or ""
        warned = int(data.get("rows_warned") or 0)
        files.append(
            {
                "src_file_path": data.get(SRC_FILE_PATH),
                "src_file_name": data.get(SRC_FILE_NAME),
                "status": "FAILED"
                if blocking
                else "WARNING"
                if quarantined or warned
                else "PROCESSED",
                "detail_kind": "file",
                "rows_read": loaded + quarantined,
                "rows_inserted": loaded,
                "rows_quarantined": quarantined,
                "rows_dropped": 0,
                "failed_rules": data.get("failed_rules") or "",
                "blocking_rules": blocking,
                "rows_warned": warned,
                "rescued_keys": data.get("rescued_keys") or "",
                "sum_loaded": data.get("sum_loaded"),
                "sum_quarantined": data.get("sum_quarantined"),
                "sum_dropped": None,  # kept nowhere, and with no per-file dataset nothing is dropped
                "sum_unparsable": int(data.get("sum_unparsable") or 0),
            }
        )
    return files


EMPTY_FILE = "file has no rows"
# A file that landed a moment before the previous run started still belongs to that run.
ARRIVAL_SLACK = timedelta(minutes=5)
# How far the volume's clock and the cluster's may differ about when a file landed.
ARRIVAL_CLOCK_SKEW = timedelta(seconds=3)
# A clock that runs a little behind the cluster's must not hide rows of this run.
LOAD_TIME_SLACK = timedelta(minutes=5)


def arrival_inputs(
    spark: Any, catalog: str, row: dict[str, Any]
) -> tuple[list[dict[str, Any]], set[str]] | None:
    """What the arrivals check needs that does not depend on this run's own files.

    The files in the volume that arrived since the previous regular run, and the paths the ledger
    already holds. None when no file is expected. The three lookups (the previous run, the recorded
    paths, the listing) are independent, so they are asked together.
    """

    if not row.get("_expect_file") or not row.get("_path"):
        return None
    meta = f"{require_catalog(catalog)}.framework_meta"
    pid = sql_string(row["dataflow"])
    # layer and job_name are the ledger's clustering keys (with started_at), so naming them lets
    # Delta skip files instead of reading every row ever recorded.
    # The run before this one. A replay of an older run must not count later runs, so only rows
    # started before this run are looked at (the hook's own run is not in the ledger yet).
    this_run = row.get("started_at")
    before = (
        f" AND started_at < TIMESTAMP '{this_run.astimezone(UTC):%Y-%m-%d %H:%M:%S.%f}+00:00'"
        if isinstance(this_run, datetime)
        else ""
    )
    previous_sql = (
        f"SELECT unix_timestamp(max(started_at)) AS since FROM {meta}.{LEDGER} "
        f"WHERE layer = {sql_string(row['layer'])} AND job_name = {sql_string(row['job_name'])} "
        f"AND dataflow = {pid} AND update_id NOT LIKE 'backfill-%'{before}"
    )
    recorded_sql = (
        f"SELECT DISTINCT src_file_path FROM {meta}.{LEDGER_DETAIL} "
        f"WHERE dataflow = {pid} AND src_file_path IS NOT NULL"
    )
    with ThreadPoolExecutor(max_workers=3) as pool:
        previous_future = pool.submit(lambda: spark.sql(previous_sql).collect())
        recorded_future = pool.submit(lambda: spark.sql(recorded_sql).collect())
        listing_future = pool.submit(list_volume_files, row["_path"], row.get("_path_glob") or None)
        previous = previous_future.result()
        recorded = {str(item["src_file_path"]) for item in recorded_future.result()}
        listing = listing_future.result()
    since = previous[0]["since"] if previous else None
    cutoff = float(since) - ARRIVAL_SLACK.total_seconds() if since is not None else None
    # Auto Loader lists the folder once the run's flows start, so a file that landed after that
    # belongs to the next run. This run did not miss it, and must not call it empty. The few
    # seconds allow for the volume's clock and the cluster's not agreeing.
    started = row.get("started_at")
    until = (
        started.timestamp() + ARRIVAL_CLOCK_SKEW.total_seconds()
        if isinstance(started, datetime)
        else None
    )
    arrived = [
        item
        for item in listing
        if (cutoff is None or item["arrived_at"].timestamp() > cutoff)
        and (until is None or item["arrived_at"].timestamp() <= until)
    ]
    return arrived, recorded


def read_arrivals(
    spark: Any,
    catalog: str,
    row: dict[str, Any],
    files: list[dict[str, Any]],
    inputs: tuple[list[dict[str, Any]], set[str]] | None = None,
) -> list[dict[str, Any]] | None:
    """The files that arrived since the previous regular run, or None when no file is expected.

    The volume is listed for names, sizes and arrival times only. A file is new when it arrived
    after the previous regular run started (a backfill, which also writes to the ledger, does not
    move that). ``has_rows`` is true when this run counted rows from it (``files``);
    ``recorded_before`` when an earlier load already wrote it to ``ledger_detail``. Nothing here is
    a pipeline table: it is the listing, ``load_ledger`` and ``ledger_detail``. ``inputs`` are the
    lookups from ``arrival_inputs``, when the caller already asked for them.
    """

    found = inputs if inputs is not None else arrival_inputs(spark, catalog, row)
    if found is None:
        return None
    arrived, recorded = found
    read = {str(item["src_file_path"]) for item in files}
    # A file this run did not read and the ledger does not know may have been read by an update
    # whose ledger row was never written. Its rows are in bronze or quarantine then, so it is not
    # empty, and it is not this run's to report.
    unknown = [
        item
        for item in arrived
        if item["file_path"] not in read and item["file_path"] not in recorded
    ]
    elsewhere = _read_without_a_record(spark, row, unknown) if unknown else set()
    return [
        {
            "src_file_path": item["file_path"],
            "src_file_name": item["file_path"].rsplit("/", 1)[-1],
            "has_rows": item["file_path"] in read,
            "recorded_before": item["file_path"] in recorded,
            "read_elsewhere": item["file_path"] in elsewhere,
        }
        for item in arrived
    ]


def _read_without_a_record(
    spark: Any, row: dict[str, Any], items: list[dict[str, Any]]
) -> set[str]:
    """The files among ``items`` that have rows in the table or its quarantine, from any update.

    Only rows loaded since the files arrived are looked at, so the lookup stays narrow.
    """

    paths = [item["file_path"] for item in items]
    since = min(item["arrived_at"] for item in items) - ARRIVAL_SLACK
    listed = ", ".join(sql_string(path) for path in paths)
    found: set[str] = set()
    for table in (row.get("target_table"), row.get("_quarantine_table")):
        if not table:
            continue
        rows = spark.sql(
            f"SELECT DISTINCT {SRC_FILE_PATH} FROM {table} WHERE {SRC_FILE_PATH} IN ({listed}) "
            f"AND {INGEST_TIMESTAMP} >= TIMESTAMP '{since.astimezone(UTC):%Y-%m-%d %H:%M:%S}+00:00'"
        ).collect()
        found.update(str(item[SRC_FILE_PATH]) for item in rows)
    return found


def add_drift_file(row: dict[str, Any]) -> dict[str, Any]:
    """The file row of the file whose new columns stopped the update, when the error names it."""

    path, fields = row.get("_drift_file"), row.get("_new_fields") or []
    files = row.setdefault("_files", [])
    if not path or not fields or any(item.get("src_file_path") == path for item in files):
        return row
    held = row.get("_drift_rows")
    count = int(held) if isinstance(held, int) else 0
    files.append(
        {
            "detail_kind": "file",
            "src_file_path": path,
            "src_file_name": str(path).rsplit("/", 1)[-1],
            "status": "FAILED",
            # Every row of the file was held back, as with a blocked file: read, kept nowhere.
            "rows_read": count,
            "rows_inserted": 0,
            "rows_quarantined": 0,
            "rows_dropped": count,
            "failed_rules": "",
            "blocking_rules": "",
            "error_message": drift_file_message(
                fields, row.get("_drift_types") or {}, held if isinstance(held, int) else None
            ),
        }
    )
    row["files_read"] = int(row.get("files_read") or 0) + 1
    row["files_failed"] = int(row.get("files_failed") or 0) + 1
    row["rows_read"] = int(row.get("rows_read") or 0) + count
    row["rows_dropped"] = int(row.get("rows_dropped") or 0) + count
    row["target_status"] = "FAILED"
    reason = str(row.get("failure_reason") or "")
    if reason.startswith(DRIFT_MESSAGE):
        said = (
            f"the update stopped: none of the file's {held} row(s) were read into the table"
            if isinstance(held, int)
            else "the update stopped: no rows were read into the table (the file's row count is unknown)"
        )
        row["failure_reason"] = _clip(
            reason.replace("the update stopped and nothing of this run was loaded", said, 1)
        )
    return row


def apply_arrivals(row: dict[str, Any], arrivals: list[dict[str, Any]] | None) -> dict[str, Any]:
    """Mark the load FAILED when a file was expected and none came, or one came with no rows.

    The job itself still succeeds: this is a fact about the data, and it lands in the ledger.
    ``arrivals`` is None for a table that expects no file, which is left alone.
    """

    if arrivals is None:
        return row
    files = row.setdefault("_files", [])
    # The run read rows but no file was counted: the counts could not be found, which says
    # nothing about whether a file was empty or came at all. Claim neither.
    unknown = not files and int(row.get("rows_read") or 0) > 0
    # A file an earlier load already recorded is not new, even when it falls in the slack window.
    if row.get("_read_failed") and not files:
        # The read stopped before it counted any file. Only a file the error names can be said
        # anything about: the others of the batch were not read, and the next run reads them, so
        # no row is written for them (a row now would make that run look like a reload).
        add_drift_file(row)
        return row
    elsewhere = [item for item in arrivals if item.get("read_elsewhere")]
    new = [
        item
        for item in arrivals
        if (item["has_rows"] or not item["recorded_before"]) and not item.get("read_elsewhere")
    ]
    if unknown:
        return row
    if not new and not files and elsewhere:
        return row  # a file came, an earlier update read it: nothing here to say about it
    if not new and not files:
        mark_failed(
            row, f"no file arrived in {row.get('_path') or 'the source'} since the previous run"
        )
        return row
    empty = [item for item in new if not item["has_rows"]]
    for item in empty:
        files.append(
            {
                "detail_kind": "file",
                "src_file_path": item["src_file_path"],
                "src_file_name": item["src_file_name"],
                "status": "FAILED",
                "rows_read": 0,
                "rows_inserted": 0,
                "rows_quarantined": 0,
                "rows_dropped": 0,
                "failed_rules": "",
                "blocking_rules": "",
                "error_message": EMPTY_FILE,
            }
        )
    if empty:
        row["files_read"] = int(row.get("files_read") or 0) + len(empty)
        row["files_failed"] = int(row.get("files_failed") or 0) + len(empty)
        names = ", ".join(str(item["src_file_name"]) for item in empty[:MAX_FILES_IN_REASON])
        more = len(empty) - MAX_FILES_IN_REASON
        mark_failed(
            row,
            f"{len(empty)} file(s) arrived with no rows: {names}"
            + (f" and {more} more" if more > 0 else ""),
        )
    return row


def mark_failed(row: dict[str, Any], reason: str) -> None:
    """Record the load as FAILED, keeping a reason already there (a blocked file, an error)."""

    row["target_status"] = "FAILED"
    existing = row.get("failure_reason")
    row["failure_reason"] = _clip(f"{existing}; {reason}" if existing else reason)


def warning_text(item: dict[str, Any]) -> str | None:
    """What a loaded file's WARNING row says: rows that loaded with a warning, such as a new
    column kept in ``_rescued_data``."""

    warned = int(item.get("rows_warned") or 0)
    if not warned or item["status"] == "FAILED":
        return None
    names = item.get("failed_rules") or ""
    keys = item.get("rescued_keys") or ""
    listed = [name for name in names.split(", ") if name]
    # A row can also have broken one of the table's own rules and been kept, because that rule's
    # action is warn (the table's, or a run's on_fail). Say so: those rows are in the table.
    rules = [name for name in listed if name not in ("new_columns", "schema_conformance")]
    if rules:
        text = f"{warned} row(s) loaded although they broke rule(s): {', '.join(rules)}"
        if "new_columns" in listed:
            text += ". New column(s) kept in _rescued_data" + (f": {keys}" if keys else "")
        elif "schema_conformance" in listed:
            text += ". A value that did not fit its column is kept in _rescued_data"
        return text
    if "new_columns" in listed:
        # A rescued column has no type and is not a column of the table. Say what to do about it.
        return (
            f"{warned} row(s) loaded with new column(s) kept in _rescued_data"
            + (f": {keys}" if keys else "")
            + ". To make them columns, set infer_schema: strings (with schema_evolution: "
            "add_new_columns) or declare them under columns: with their type"
        )
    return (
        f"{warned} row(s) loaded with a warning"
        + (f": {names}" if names else "")
        + (
            f" (values kept in _rescued_data for: {keys})"
            if keys
            else " (values kept in _rescued_data)"
        )
    )


def read_added_columns(spark: Any, catalog: str, row: dict[str, Any]) -> list[tuple[str, str]]:
    """The columns the table has now that the registry does not know yet, as (name, type).

    Only a table whose new columns become columns (``add_new_columns``) is asked. The registry is
    brought up to date after the update, by the ``infer_columns_refresh`` task, so while the update's
    own ledger rows are written a column added in this update is not in it yet. A table whose registry
    holds no column of its own yet is on its first load: nothing there is new.
    """

    from lakeflow_framework.metadata import metadata_column_names

    target = row.get("target_table")
    if not row.get("_adds_columns") or not target:
        return []
    meta = f"{require_catalog(catalog)}.framework_meta"
    parent = sql_string(str(target))
    known = {
        str(item["full_name"]).removeprefix(f"{target}.").lower()
        for item in spark.sql(
            f"SELECT full_name FROM {meta}.asset_registry_current "
            f"WHERE object_kind = 'column' AND parent_full_name = {parent}"
        ).collect()
    }
    skip = {name.lower() for name in metadata_column_names()} | {"_rescued_data"}
    if not known - skip:
        return []
    return [
        (field.name, field.dataType.simpleString())
        for field in spark.table(str(target)).schema.fields
        if field.name.lower() not in skip and field.name.lower() not in known
    ]


def apply_added_columns(row: dict[str, Any], added: list[tuple[str, str]]) -> dict[str, Any]:
    """Flag the run's files WARNING, naming each column added to the table and its type."""

    if not added:
        return row
    text = "new column(s) added to the table: " + ", ".join(
        f"{name} {kind}" for name, kind in added
    )
    for item in row.get("_files") or []:
        if item["status"] == "FAILED":
            continue
        item["status"] = "WARNING"
        item["error_message"] = (
            f"{item['error_message']}; {text}" if item.get("error_message") else text
        )
    return row


def apply_files(row: dict[str, Any], files: list[dict[str, Any]]) -> dict[str, Any]:
    """Fold the per-file counts into the table's ledger row.

    A file with a row that broke a ``fail`` rule is blocked: none of its rows load, its bad rows
    are in quarantine, and the file is FAILED. That makes the table's load FAILED (and the update
    fails after the other files have loaded). The counts stay real, and the reason names the files
    and the rules. ``_fail_hits`` (from the event log) says the same for a table whose bad rows are
    kept nowhere, so no file shows them.
    """

    row["_files"] = files
    failed = [item for item in files if item["status"] == "FAILED"]
    for item in files:
        item["error_message"] = (
            f"blocked by fail rule(s): {item.get('blocking_rules')}"
            if item["status"] == "FAILED"
            else warning_text(item)
        )
    if len(files) == 1:
        # One file in the run: the rows read and kept nowhere are its own. The file's count
        # then agrees with the table's, even when it is read back from bronze and quarantine.
        only = files[0]
        held = int(row.get("rows_dropped") or 0)
        counted = int(only.get("rows_inserted") or 0) + int(only.get("rows_quarantined") or 0)
        if (
            held
            and not only.get("rows_dropped")
            and counted + held == int(row.get("rows_read") or 0)
        ):
            only["rows_dropped"] = held
            only["rows_read"] = counted + held
    if files:
        row["files_read"] = len(files)
        row["files_failed"] = len(failed)
        dropped = sum(
            int(item.get("rows_dropped") or 0) + int(item.get("rows_blocked") or 0)
            for item in files
        )
        if dropped:  # a backfill counts them per file; the pipeline run has them for the table
            row["rows_dropped"] = dropped
    if failed:
        shown = ", ".join(
            f"{item['src_file_name']} ({item.get('blocking_rules')})"
            for item in failed[:MAX_FILES_IN_REASON]
        )
        more = len(failed) - MAX_FILES_IN_REASON
        row["target_status"] = "FAILED"
        row["failure_reason"] = _clip(
            f"{len(failed)} of {len(files)} file(s) blocked by fail rules, none of their rows "
            f"loaded to {row.get('target_table')}: {shown}"
            + (f" and {more} more" if more > 0 else "")
        )
    elif row.get("_fail_hits"):
        broken = ", ".join(f"{name} ({count})" for name, count in row["_fail_hits"].items())
        mark_failed(row, f"rows broke fail rule(s); their files did not load: {broken}")
    read = int(row.get("rows_read") or 0)
    accounted = sum(
        int(row.get(column) or 0)
        for column in ("rows_inserted", "rows_quarantined", "rows_dropped")
    )
    if row.get("_append") and read != accounted:
        log.warning(
            "%s update %s: read %d rows but %d are accounted for (inserted %d, quarantined %d, "
            "dropped %d)",
            row.get("dataflow"),
            row.get("update_id"),
            read,
            accounted,
            row.get("rows_inserted", 0),
            row.get("rows_quarantined", 0),
            row.get("rows_dropped", 0),
        )
    return row


def recorded_dataflows(spark: Any, catalog: str, row: dict[str, Any]) -> set[str]:
    """The dataflows already in the ledger for this update, so a repeat writes nothing again."""

    meta = f"{require_catalog(catalog)}.framework_meta"
    found = spark.sql(
        f"SELECT dataflow FROM {meta}.{LEDGER} WHERE job_name = {sql_string(row['job_name'])} "
        f"AND layer = {sql_string(row['layer'])} AND update_id = {sql_string(row['update_id'])}"
    ).collect()
    return {str(item["dataflow"]) for item in found}


def write_rows(
    spark: Any,
    catalog: str,
    rows: list[dict[str, Any]],
    *,
    replay: bool = False,
    keep_kind: bool = False,
) -> int:
    """Append an update's rows to load_ledger and ledger_detail. Returns how many ledger rows.

    A pipeline's ``spark.sql`` accepts only SELECT, SHOW, DESCRIBE, and USE, so the rows are
    written with the DataFrame writer. Rows already recorded for the update are left out.
    ``replay=True`` (hourly catch-up) stamps ``load_kind=catchup`` when not already backfill;
    ``keep_kind`` leaves the kind as recorded, for a job recording its own update.
    """

    if not rows:
        return 0
    meta = f"{require_catalog(catalog)}.framework_meta"
    # The pipeline shuts down within seconds of its last flow, so what the write needs is asked for
    # together, not one answer after another: which dataflows are recorded, each run's files, and
    # what the arrivals check will look at. Only what depends on the answers waits for them.
    unread = [row for row in rows if "_files" not in row]
    workers = min(1 + 2 * len(unread), 12)
    with ThreadPoolExecutor(max_workers=max(workers, 1)) as pool:
        done_future = pool.submit(recorded_dataflows, spark, catalog, rows[0])
        asked: dict[str, tuple[Any, Any]] = {}

        def ask(row: dict[str, Any]) -> None:
            asked[row["dataflow"]] = (
                pool.submit(read_files, spark, row),
                pool.submit(arrival_inputs, spark, catalog, row),
            )

        if not replay:
            # The pipeline's own recorder is racing its shutdown, and its rows are almost
            # always new: ask for everything now.
            for row in unread:
                ask(row)
        done = done_future.result()
        fresh = [row for row in rows if row["dataflow"] not in done]
        if not fresh:
            return 0
        for row in fresh:
            if replay and "_files" not in row:
                ask(row)  # a replay has no deadline, and asks only for what is not recorded
        for row in fresh:
            if not row.get("run_as"):
                row["run_as"] = effective_run_as(spark)
            if replay and not keep_kind and row.get("load_kind") != "backfill":
                row["load_kind"] = "catchup"
            if "_files" in row:
                continue
            files_future, inputs_future = asked[row["dataflow"]]
            try:
                apply_files(row, files_future.result())
            except Exception:
                # A count that cannot be read is 0, not a lost ledger row. The table's own
                # flows still say what happened.
                log.exception("load metrics: could not read the file counts of %s", row["dataflow"])
                apply_files(row, [])
            try:
                apply_added_columns(row, read_added_columns(spark, catalog, row))
            except Exception:
                log.exception(
                    "load metrics: could not tell which columns %s gained", row["dataflow"]
                )
            if row.get("load_kind", "regular") == "regular":
                try:
                    if reloaded_files(spark, meta, row):
                        row["load_kind"] = "backfill"
                except Exception:
                    log.exception(
                        "load metrics: could not tell if %s reloaded files", row["dataflow"]
                    )
            add_drift_file(row)
            try:
                # a file taken from a zip says which zip, and what its control said
                from lakeflow_framework.zip_ingest import describe_zip_files

                describe_zip_files(row["dataflow"], row.get("_files") or [])
            except Exception:
                log.exception(
                    "load metrics: could not tell which zip the files of %s came from",
                    row["dataflow"],
                )
            try:
                apply_arrivals(
                    row,
                    read_arrivals(
                        spark,
                        catalog,
                        row,
                        row.get("_files") or [],
                        inputs=inputs_future.result(),
                    ),
                )
            except Exception:
                log.exception("load metrics: could not read the arrivals of %s", row["dataflow"])
    at = _now()
    files = file_records(fresh, at)
    if files and replay:
        files = _unrecorded_files(spark, meta, fresh, files)

    def append(records: list[tuple], schema: str, table: str) -> None:
        spark.createDataFrame(records, schema).write.mode("append").saveAsTable(f"{meta}.{table}")

    writes = [(ledger_records(fresh, at), LEDGER_SCHEMA, LEDGER)]
    if files:
        writes.append((files, DETAIL_SCHEMA, LEDGER_DETAIL))
    # One write per table, at the same time. When an update fails the pipeline shuts down within
    # seconds and cancels a write still running, so the writes must not queue behind each other.
    # A cut-off update has no ledger row and the hourly catch-up writes it from the event log.
    with ThreadPoolExecutor(max_workers=len(writes)) as pool:
        futures = [pool.submit(append, *write) for write in writes]
        for future in futures:
            future.result()
    return len(fresh)


def reloaded_files(spark: Any, meta: str, row: dict[str, Any]) -> set[str]:
    """The files of this run that an earlier load already recorded in ``ledger_detail``.

    A regular run never reads a file twice, because the checkpoint marks it read. So a run that
    does is a reload: a full refresh, which the backfill job starts as a normal pipeline update and
    the hook would otherwise record as ``regular``. Such a run is recorded as ``backfill``.
    """

    paths = sorted(
        {
            str(item["src_file_path"])
            for item in row.get("_files") or []
            if item.get("src_file_path")
        }
    )
    found: set[str] = set()
    for start in range(0, len(paths), 500):
        listed = ", ".join(sql_string(path) for path in paths[start : start + 500])
        rows = spark.sql(
            f"SELECT DISTINCT src_file_path FROM {meta}.{LEDGER_DETAIL} "
            f"WHERE dataflow = {sql_string(row['dataflow'])} "
            f"AND update_id <> {sql_string(row['update_id'])} AND src_file_path IN ({listed})"
        ).collect()
        found.update(str(item["src_file_path"]) for item in rows)
    return found


def _unrecorded_files(
    spark: Any, meta: str, rows: list[dict[str, Any]], files: list[tuple]
) -> list[tuple]:
    """The file rows an update has not already written, for a catch-up of one that was cut off."""

    update_id = rows[0]["update_id"]
    found = spark.sql(
        f"SELECT src_file_path FROM {meta}.{LEDGER_DETAIL} "
        f"WHERE update_id = {sql_string(update_id)} AND src_file_path IS NOT NULL"
    ).collect()
    done = {str(item["src_file_path"]) for item in found}
    path = DETAIL_COLUMNS.index("src_file_path")
    return [
        record for record in files if record[path] is not None and str(record[path]) not in done
    ]


def install(
    pipelines: Any,
    spark: Any,
    recorder: UpdateRecorder,
    catalog: str,
    *,
    write: Callable[[Any, str, list[dict[str, Any]]], int] = write_rows,
) -> bool:
    """Register the recorder as the pipeline's event hook. False when the runtime has no hooks.

    A failed write is logged and raised again, so the pipeline's event log shows it as a failed
    hook (``hook_progress``). The hook is registered with no limit on consecutive failures, so it
    never fails the update: losing a ledger row must not fail a load, and must not go unseen.
    """

    decorator = _hook_decorator(pipelines)
    if decorator is None:
        log.error(
            "this runtime has no on_event_hook; load metrics for %s will not be recorded",
            recorder.job_name,
        )
        return False

    def record_load_metrics(event: dict[str, Any]) -> None:
        try:
            rows = recorder.handle(event)
            if rows and any(row.get("_drift_file") for row in rows):
                # The file has to be read to count its rows, and the pipeline is shutting down.
                # The job's park_failed_files task records this update right after, with the count.
                log.info(
                    "load metrics: %s update %s stopped on schema drift; the job records it",
                    recorder.job_name,
                    rows[0]["update_id"],
                )
                rows = None
            if rows:
                written = write(spark, catalog, rows)
                log.info(
                    "load metrics: recorded %d dataflow row(s) of %s update %s",
                    written,
                    recorder.job_name,
                    rows[0]["update_id"],
                )
        except Exception:
            log.exception("load metrics: could not record %s", recorder.job_name)
            raise

    try:
        try:
            decorator(max_allowable_consecutive_failures=None)(record_load_metrics)
        except TypeError:
            decorator(record_load_metrics)
    except Exception:
        log.exception("could not register the load recorder for %s", recorder.job_name)
        return False
    return True


def _hook_decorator(pipelines: Any) -> Callable[..., Any] | None:
    hook = getattr(pipelines, "on_event_hook", None)
    if hook is not None:
        return hook
    try:
        import dlt  # type: ignore[import-not-found]
    except ImportError:
        return None
    return getattr(dlt, "on_event_hook", None)


def _usable(flow: _Flow | None, healthy: bool) -> bool:
    """Counts count when the update is healthy, or when that flow finished before it failed."""

    return flow is not None and (healthy or flow.status in FLOW_DONE)


def _count(flow: _Flow | None, metric: str) -> int:
    return int(flow.metrics.get(metric, 0)) if flow else 0


def _status(flow: _Flow | None, state: str, build_error: str | None) -> str:
    if build_error:
        return "FAILED"
    if (
        flow is not None
        and flow.status in {"SKIPPED", "EXCLUDED"}
        and state in {"FAILED", "CANCELED"}
    ):
        # The table did not run because the update stopped before it: it did not load.
        return state
    if flow is not None and flow.status in TERMINAL_FLOW:
        return flow.status
    if flow is not None and flow.status == "IDLE":
        return "COMPLETED"
    return state


def _expectations_json(flow: _Flow | None) -> str | None:
    if flow is None or not flow.expectations:
        return None
    checks = [{"name": name, **flow.expectations[name]} for name in sorted(flow.expectations)]
    return json.dumps(checks, separators=(",", ":"))


def _expectations(raw: Any) -> list[dict[str, Any]]:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return []
    return [item for item in raw if isinstance(item, dict)] if isinstance(raw, list) else []


def _error_text(event: dict[str, Any]) -> str:
    parts: list[str] = []
    message = _text(event.get("message"))
    if message:
        parts.append(message)
    error = _mapping(event.get("error"))
    for exception in error.get("exceptions") or []:
        item = _mapping(exception)
        detail = _text(item.get("message"))
        cls = _text(item.get("class_name"))
        text = f"{cls}: {detail}" if cls and detail else detail or cls
        if text and text not in parts and not any(text in part for part in parts):
            parts.append(text)
    return "; ".join(_clip(part, MAX_PART_CHARS) for part in parts)


def _clip(text: str, limit: int = MAX_ERROR_CHARS) -> str:
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _same_table(name: str | None, table: str) -> bool:
    """A flow name matches a table by full name, or by bare name when the event gave one."""

    flow, wanted = _key(name), _key(table)
    if not flow or not wanted:
        return False
    return flow == wanted or ("." not in wanted and flow.endswith("." + wanted))


def _key(name: Any) -> str:
    return str(name or "").replace("`", "").lower()


def _text(value: Any) -> str | None:
    return str(value) if value not in (None, "") else None


def _mapping(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value if isinstance(value, dict) else {}


def _number(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _moment(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _now() -> datetime:
    return datetime.now(UTC)
