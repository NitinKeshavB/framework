"""Every file format takes the same schema evolution, rules, and quarantine as a csv."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from lakeflow_framework.config import FORMATS, SCHEMA_EVOLUTION, config_from_document
from lakeflow_framework.load import RESCUE_FORMATS, get_strategy, keeps_rescued
from lakeflow_framework.pipeline import has_blocking, read_columns, stage_frame
from lakeflow_framework.quality import compile_rules
from test_sources import FILE_SOURCE, _config, _volume_spec

FORMAT_SOURCE = {
    "csv": "  format: csv\n",
    "delimited": '  format: delimited\n  delimiter: "|"\n',
    "text": "  format: text\n",
    "json": "  format: json\n",
    "parquet": "  format: parquet\n",
    "avro": "  format: avro\n",
    "excel": "  format: excel\n  header_rows: 1\n  data_address: \"'Sheet1'!A1\"\n",
}
FIXED_COLUMNS = (
    "  fixed_columns:\n"
    "    - {name: thing_id, start: 1, length: 4}\n"
    "    - {name: amount, start: 5, length: 6}\n"
)


def _spec(source: str, columns: str = "    - {name: thing_id, type: string}\n") -> str:
    spec = _volume_spec(source="  raw_path: things/\n" + source)
    spec = spec.replace("    - {name: thing_id, type: string}\n", columns)
    # csv needs its delimiter; the other formats would refuse a stray one, so it is taken out
    return spec if "format: csv" in source else spec.replace('  delimiter: ","\n', "")


def _format_config(tmp_path: Path, name: str, evolution: str = "rescue"):
    source = FORMAT_SOURCE[name] + f"  schema_evolution: {evolution}\n"
    return _config(tmp_path, FILE_SOURCE, "files_things.yaml", _spec(source))


def _fixed_config(tmp_path: Path, evolution: str = "rescue", extra: str = ""):
    source = "  format: fixed_width\n" + FIXED_COLUMNS + f"  schema_evolution: {evolution}\n"
    columns = "    - {name: thing_id, type: string}\n    - {name: amount, type: 'decimal(10,2)'}\n"
    spec = _spec(source, columns).replace("quarantine:", extra + "quarantine:")
    return _config(tmp_path, FILE_SOURCE, "files_things.yaml", spec)


@pytest.mark.parametrize("name", sorted(FORMAT_SOURCE))
@pytest.mark.parametrize("evolution", sorted(SCHEMA_EVOLUTION))
def test_every_format_takes_every_schema_evolution_mode_like_a_csv(
    tmp_path: Path, name: str, evolution: str
) -> None:
    config = _format_config(tmp_path, name, evolution)
    options = get_strategy("volume_files").options(config)
    assert options["cloudFiles.schemaEvolutionMode"] == SCHEMA_EVOLUTION[evolution]
    assert options["rescuedDataColumn"] == "_rescued_data"
    assert config_from_document(config.canonical()).schema_evolution == evolution


@pytest.mark.parametrize("name", sorted(FORMAT_SOURCE))
def test_every_format_gets_the_schema_checks_a_csv_gets(tmp_path: Path, name: str) -> None:
    rules = {rule.name: rule.action for rule in compile_rules(_format_config(tmp_path, name))}
    # no quarantine asked for beyond the default block: a value that does not fit only warns
    assert rules["schema_conformance"] in {"quarantine", "warn"}
    assert rules["new_columns"] == "warn"


def test_only_yaml_is_left_out_of_the_rescue_formats() -> None:
    assert set(FORMATS) - RESCUE_FORMATS == {"fixed_width", "yaml"}


def test_a_fixed_width_file_loads_from_a_volume_cut_into_the_spec_columns(tmp_path: Path) -> None:
    config = _fixed_config(tmp_path)
    assert keeps_rescued(config)
    options = get_strategy("volume_files").options(config)
    assert options["cloudFiles.format"] == "text" and "rescuedDataColumn" not in options
    columns = read_columns(config)
    assert columns[0] == "substring(value, 1, 4) AS thing_id"
    assert columns[1] == "TRY_CAST(substring(value, 5, 6) AS decimal(10,2)) AS amount"
    assert any(column.endswith("AS _rescued_data") for column in columns)
    assert "sha2(value, 256) AS _src_row_hash" in columns
    assert columns[-3:] == [
        "_metadata.file_path AS _src_file_path",
        "_metadata.file_name AS _src_file_name",
        "current_timestamp() AS _ingest_timestamp",
    ]


def test_a_csv_is_read_exactly_as_before() -> None:
    from lakeflow_framework.pipeline import file_columns

    class Csv:
        file_format = "csv"

    assert read_columns(Csv()) == ["*", *file_columns()]  # type: ignore[arg-type]


def test_extra_text_on_a_fixed_width_line_blocks_the_file_when_schema_evolution_is_fail(
    tmp_path: Path,
) -> None:
    rescue = {rule.name: rule.action for rule in compile_rules(_fixed_config(tmp_path))}
    assert rescue["new_columns"] == "warn"
    failing = _fixed_config(tmp_path, "fail")
    assert {rule.name: rule.action for rule in compile_rules(failing)}["new_columns"] == "fail"
    assert has_blocking(failing)


def test_none_keeps_no_extra_text_but_still_rescues_a_value_that_does_not_fit(
    tmp_path: Path,
) -> None:
    rescued = next(c for c in read_columns(_fixed_config(tmp_path, "none")) if "_rescued_data" in c)
    assert "'_extra'" not in rescued and "'amount'" in rescued


# --- on real lines, with a local Spark session -------------------------------------------------


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark.sql")
    session = (
        pyspark.SparkSession.builder.master("local[1]")
        .appName("lff-formats")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_fixed_width_lines_are_cut_typed_and_judged_by_the_same_rules(
    spark, tmp_path: Path
) -> None:
    rule = (
        "  rules:\n"
        "    - {name: amount_present, expression: 'amount IS NOT NULL', on_fail: quarantine}\n"
    )
    config = _fixed_config(tmp_path, extra=rule)
    data = tmp_path / "lines.txt"
    data.write_text("A001000012\nA002   abc\nA003000034TAIL\n", encoding="utf-8")
    frame = spark.read.text(str(data)).selectExpr(*read_columns(config))
    rows = {row["thing_id"]: row for row in stage_frame(frame, config, "b1").collect()}
    assert str(rows["A001"]["amount"]) == "12.00" and rows["A001"]["_rescued_data"] is None
    assert rows["A001"]["_dq_result"] == "pass"
    # a value that does not fit its type is NULL, kept in _rescued_data, and quarantined
    assert rows["A002"]["amount"] is None
    assert json.loads(rows["A002"]["_rescued_data"]) == {"amount": "   abc"}
    assert rows["A002"]["_dq_result"] == "quarantine"
    # text past the last column is rescued as _extra and only warned about, as a csv's new column
    assert json.loads(rows["A003"]["_rescued_data"]) == {"_extra": "TAIL"}
    assert "new_columns" in rows["A003"]["_dq_failed_rules"]
    assert rows["A003"]["_dq_result"] == "pass"
    assert rows["A001"]["_src_row_hash"] != rows["A003"]["_src_row_hash"]
