"""Load methods. Each strategy answers only the raw landing step."""

from __future__ import annotations

from dataclasses import dataclass

from lakeflow_framework.config import (
    FORMATS,
    INGEST_TIMESTAMP,
    SCHEMA_EVOLUTION,
    SRC_FILE_NAME,
    SRC_FILE_PATH,
    SRC_ROW_HASH,
    PipelineConfig,
    reader_quote_escape,
)

# A trigger with no cap will list an entire backlog in one micro-batch.
DEFAULT_MAX_FILES_PER_TRIGGER = 1000
SPARK_FORMAT = {
    "csv": "csv",
    "delimited": "csv",
    "text": "text",
    "fixed_width": "text",
    "yaml": "text",
    "json": "json",
    "parquet": "parquet",
    "avro": "avro",
    "excel": "excel",
}
RESCUE_FORMATS = {"csv", "delimited", "json", "text", "parquet", "avro", "excel"}
# Formats whose columns land as strings or inferred types. Parquet and Avro carry their own types.
HINT_FORMATS = {"csv", "delimited", "json"}
COPY_FORMAT = {
    "csv": "CSV",
    "delimited": "CSV",
    "text": "TEXT",
    "fixed_width": "TEXT",
    "yaml": "TEXT",
    "json": "JSON",
    "parquet": "PARQUET",
    "avro": "AVRO",
}


def keeps_rescued(config: PipelineConfig) -> bool:
    """Whether the rows read carry ``_rescued_data``. Auto Loader adds it for ``RESCUE_FORMATS``; a
    fixed-width volume read builds it from the line (see ``pipeline.read_columns``)."""

    return config.file_format in RESCUE_FORMATS or (
        config.file_format == "fixed_width" and config.load_method == "volume_files"
    )


@dataclass(frozen=True)
class LoadStrategy:
    name: str
    supported_formats: frozenset[str]
    raw_relation: str

    def options(self, config: PipelineConfig) -> dict[str, str]:
        return {}

    def batch_sql(self, config: PipelineConfig) -> list[str]:
        return []


class AutoLoader(LoadStrategy):
    def __init__(self) -> None:
        super().__init__("autoloader", frozenset(FORMATS), "streaming")

    def options(self, config: PipelineConfig) -> dict[str, str]:
        options = {
            "cloudFiles.format": SPARK_FORMAT[config.file_format],
            "cloudFiles.includeExistingFiles": "true",
            # Declared columns come as schemaHints. With none, infer_schema chooses: "strings"
            # keeps every column a string, anything else infers real types (the default).
            "cloudFiles.inferColumnTypes": "false"
            if config.columns or config.fixed_columns or config.infer_schema == "strings"
            else "true",
            "cloudFiles.allowOverwrites": "false",
            # A file Auto Loader listed in a run that then stopped (schema drift) is moved to
            # _failed by the job before the next run reads it. Without this the stream would
            # fail on the missing file at every run. The framework is the only one moving files
            # out of the folder, and the ledger records each move.
            "ignoreMissingFiles": "true",
        }
        # Without file events Auto Loader lists the directory. Turn them on only once the external
        # location behind the path has file events enabled.
        if config.file_events:
            options["cloudFiles.useManagedFileEvents"] = "true"
        else:
            options["cloudFiles.useNotifications"] = "false"
        hints = schema_hints(config)
        if hints:
            options["cloudFiles.schemaHints"] = hints
        options["cloudFiles.maxFilesPerTrigger"] = str(
            config.max_files_per_trigger or DEFAULT_MAX_FILES_PER_TRIGGER
        )
        if config.file_format in RESCUE_FORMATS:
            options["cloudFiles.schemaEvolutionMode"] = SCHEMA_EVOLUTION[config.schema_evolution]
            options["rescuedDataColumn"] = "_rescued_data"
        if config.file_format in {"csv", "delimited"}:
            options["header"] = str(config.header).lower()
            options["delimiter"] = config.delimiter or ","
            options["mode"] = "PERMISSIVE"
        if config.file_format == "json":
            # multiLine reads each file as one document. Leave it off unless the spec asks.
            if config.json_multiline:
                options["multiLine"] = "true"
            options["mode"] = "PERMISSIVE"
        options.update(_file_text_options(config))
        if config.file_format == "excel":
            options["headerRows"] = str(config.header_rows if config.header_rows is not None else 1)
            options["dataAddress"] = config.data_address or ""
        if config.path_glob:
            options["pathGlobFilter"] = config.path_glob
        return options


class VolumeFiles(AutoLoader):
    """Auto Loader straight from the raw volume into bronze. There is no raw table."""

    def __init__(self) -> None:
        LoadStrategy.__init__(self, "volume_files", frozenset(FORMATS), "none")


class DatabaseTable(LoadStrategy):
    """A table read through a foreign catalog straight into bronze. There is no raw table."""

    def __init__(self) -> None:
        super().__init__("database_table", frozenset(), "none")


class CopyInto(LoadStrategy):
    def __init__(self) -> None:
        super().__init__("copy_into", frozenset(FORMATS) - {"excel"}, "streaming")

    def batch_sql(self, config: PipelineConfig) -> list[str]:
        target = config.table_name("raw")
        file_format = COPY_FORMAT[config.file_format]
        pairs = ["'mergeSchema' = 'false'"]
        if config.file_format in {"csv", "delimited"}:
            header = str(config.header).lower()
            pairs.append(f"'header' = '{header}'")
            pairs.append(f"'delimiter' = {_sql_string(config.delimiter)}")
        for key, value in _file_text_options(config).items():
            pairs.append(f"'{key}' = {_sql_string(value)}")
        format_options = ", ".join(pairs)
        return [
            " ".join(
                [
                    f"COPY INTO {target}",
                    f"FROM {_sql_string(config.path)}",
                    f"FILEFORMAT = {file_format}",
                    f"FORMAT_OPTIONS ({format_options})",
                    "COPY_OPTIONS ('force' = 'false')",
                ]
            )
        ]


class Ctas(LoadStrategy):
    def __init__(self) -> None:
        super().__init__("ctas", frozenset(FORMATS), "batch")

    def batch_sql(self, config: PipelineConfig) -> list[str]:
        target = config.table_name("raw")
        reader = _read_files(config)
        projection = _projection(config, source="file")
        return [f"CREATE OR REPLACE TABLE {target} AS SELECT {projection} FROM {reader}"]


def _file_text_options(config: PipelineConfig) -> dict[str, str]:
    """Quote and escape options the file reader understands. Empty when the spec sets none.

    ``text`` and ``fixed_width`` keep the line as written, so they are not given these options;
    their control line is split with the same quote and escape in the recon check. ``json`` uses
    its own names: a single quote allows single-quoted strings, and ``escape_any`` allows a
    backslash before any character.
    """

    if config.file_format in {"csv", "delimited"}:
        quote, escape = reader_quote_escape(config)
        options: dict[str, str] = {}
        if quote is not None:
            options["quote"] = quote
        if escape == "":
            # No escape character: a quote inside a field is written twice. An empty escape is
            # rejected by the reader, so use the quote character, or a character that is not text.
            options["escape"] = quote or "\u0001"
        elif escape is not None:
            options["escape"] = escape
        return options
    if config.file_format != "json":
        return {}
    options = {}
    if config.quote == "'":
        options["allowSingleQuotes"] = "true"
    if config.escape_any:
        options["allowBackslashEscapingAnyCharacter"] = "true"
    return options


def schema_hints(config: PipelineConfig) -> str:
    """Declared column types for Auto Loader. A value that does not parse goes to _rescued_data."""

    if config.file_format not in HINT_FORMATS:
        return ""
    return ", ".join(f"`{column.name}` {column.type_name}" for column in config.columns)


def _sql_string(value: str) -> str:
    from lakeflow_framework.sqlnames import sql_string

    return sql_string(value)


def _read_files(config: PipelineConfig) -> str:
    spark_format = SPARK_FORMAT[config.file_format]
    options = [f"format => {_sql_string(spark_format)}"]
    if config.file_format in {"csv", "delimited"}:
        options.append(f"header => {str(config.header).lower()}")
        options.append(f"delimiter => {_sql_string(config.delimiter)}")
    for key, value in _file_text_options(config).items():
        options.append(f"{key} => {_sql_string(value)}")
    if config.file_format == "excel":
        options.append(f"headerRows => {config.header_rows}")
        options.append(f"dataAddress => {_sql_string(str(config.data_address))}")
    return f"read_files({_sql_string(config.path)}, {', '.join(options)})"


# SHA-256 of every column the source gave a row, as the first thing done to it. ``*`` in the same
# SELECT is only what the source produced, never the audit columns beside it, so no column list
# is needed. ``to_json`` leaves nulls out and keeps names, so an empty string differs from a null.
ROW_HASH_EXPR = f"sha2(to_json(struct(*)), 256) AS {SRC_ROW_HASH}"


def projection_exprs(config: PipelineConfig, source: str) -> list[str]:
    """Select list for one file read. Lineage columns are part of the raw table, not a second pass."""

    metadata = [
        f"_metadata.file_path AS {SRC_FILE_PATH}",
        f"_metadata.file_name AS {SRC_FILE_NAME}",
        f"current_timestamp() AS {INGEST_TIMESTAMP}",
    ]
    if config.file_format == "fixed_width":
        fields = [
            f"substring(value, {column.start}, {column.length}) AS {column.name}"
            for column in config.fixed_columns
        ]
        # The fields are computed here, so the hash is of the line they were cut from.
        return [*fields, f"sha2(value, 256) AS {SRC_ROW_HASH}", *metadata]
    if config.file_format == "yaml":
        column = "value" if source == "file" else "content"
        return [
            f"CAST({column} AS STRING) AS content",
            f"sha2(CAST({column} AS STRING), 256) AS {SRC_ROW_HASH}",
            *metadata,
        ]
    return ["*", ROW_HASH_EXPR, *metadata]


def _projection(config: PipelineConfig, source: str) -> str:
    return ", ".join(projection_exprs(config, source))


_STRATEGIES = {
    "autoloader": AutoLoader(),
    "copy_into": CopyInto(),
    "ctas": Ctas(),
    "volume_files": VolumeFiles(),
    "database_table": DatabaseTable(),
}


def get_strategy(name: str) -> LoadStrategy:
    try:
        return _STRATEGIES[name]
    except KeyError as exc:
        raise KeyError(f"unknown load method {name}") from exc
