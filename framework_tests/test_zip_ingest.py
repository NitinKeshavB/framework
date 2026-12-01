"""Zipped deliveries: the spec contract, unpack, recon, and the ledger rows for every zip."""

from __future__ import annotations

import dataclasses
import json
import os
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from lakeflow_framework import zip_ingest
from lakeflow_framework.config import ConfigValidationError, schedule_grain
from lakeflow_framework.failed_files import read_by_pipeline
from test_all_formats import _spec
from test_sources import FILE_SOURCE, _config

NOW = datetime(2026, 11, 1, 18, 5, tzinfo=UTC)
COLUMNS = "    - {name: thing_id, type: string}\n    - {name: amount, type: 'decimal(12,2)'}\n"
ABS_ZIP = (
    "  format: delimited\n"
    '  delimiter: "|"\n'
    "  zip:\n"
    '    glob: "abs_*.zip"\n'
    '    members: "abs_{token}.dat"\n'
    "    control:\n"
    "      where: file\n"
    '      file: "abs_{token}.ctl"\n'
    "      count: RECCOUNT\n"
    "      sum: RECSUM\n"
    "      sum_column: amount\n"
    '      delimiter: "|"\n'
)
CM_ZIP = (
    "  format: csv\n"
    "  zip:\n"
    '    glob: "cm_*.zip"\n'
    '    members: "cm_*.csv"\n'
    "    control: {where: inline, line: last, count: 3}\n"
)
NONE_ZIP = (
    "  format: csv\n"
    "  zip:\n"
    '    glob: "cm_*.zip"\n'
    '    members: "cm_*.csv"\n'
    "    control: {where: none}\n"
)
ABS_CTL = "FS|DLV_DATE|DLV_NO|P_DLV_NO|RECSUM|RECCOUNT\nFS|20261101|01730|01729|000000000030.50|000000002\n"
ABS_DAT = "thing_id|amount\nA001|10.25\nA002|20.25\n"
CM_CSV = "thing_id,amount\nA001,1.00\nA002,2.00\nCLUB MARINE ,31/03/2026,2,\n"


def _table(tmp_path: Path, source: str, *, extra: str = "", delivery: str | None = None):
    spec = _spec(source, COLUMNS)
    if extra:
        spec = spec.replace("quarantine: {", extra + "quarantine: {")
    source_yaml = (
        FILE_SOURCE
        if delivery is None
        else FILE_SOURCE.replace("{trigger: file_arrival}", delivery)
    )
    return _config(tmp_path / "specs", source_yaml, "files_things.yaml", spec)


@pytest.fixture
def volume(tmp_path, monkeypatch):
    root = tmp_path / "vol"
    (root / "inbound").mkdir(parents=True)
    monkeypatch.setattr(zip_ingest, "volume_root", lambda path: root)
    from lakeflow_framework import failed_files

    real = failed_files.volume_root
    monkeypatch.setattr(
        failed_files,
        "volume_root",
        lambda path: root if str(path).startswith(str(root)) else real(path),
    )
    return root


def _local(config, volume: Path):
    return dataclasses.replace(config, path=str(volume / "things") + "/")


def _zip(folder: Path, name: str, members: dict[str, str]) -> Path:
    path = folder / name
    with zipfile.ZipFile(path, "w") as archive:
        for member, text in members.items():
            archive.writestr(member, text)
    return path


# ----------------------------------------------------------------------------------- contract


def test_the_grain_comes_from_how_often_the_delivery_runs():
    assert schedule_grain(None) == "minute"
    assert schedule_grain("0 0 6,18 * * ?") == "minute"
    assert schedule_grain("0 0 6 * * ?") == "day"
    assert schedule_grain("0 0 6 ? * MON-FRI") == "day"
    assert schedule_grain("0 0 6 1 * ?") == "month"
    assert schedule_grain("0 0 6 L * ?") == "month"


def test_a_zip_table_reads_only_its_extracted_files_and_keeps_its_grain(tmp_path):
    triggered = _table(tmp_path, ABS_ZIP)
    assert triggered.zip.grain == "minute"
    assert triggered.path_glob == "*__abs_*.dat"
    daily = _table(tmp_path / "d", ABS_ZIP, delivery='{schedule: "0 0 6 * * ?"}')
    assert daily.zip.grain == "day"
    assert daily.zip.control.count == "RECCOUNT" and daily.zip.control.next_run == "proceed"


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (('members: "abs_{token}.dat"', 'members: "abs_*.dat"'), "both have it, or neither"),
        (("      sum_column: amount\n", ""), "sum and sum_column go together"),
        (
            ("      sum_column: amount\n", "      sum_column: missing\n"),
            "must be a declared column",
        ),
        (('glob: "abs_*.zip"', 'glob: "abs_*.tar"'), "ending .zip"),
        (("      count: RECCOUNT\n", ""), "needs count"),
        (("    control:\n", "    folder: things\n    control:\n"), "must not hold the files"),
    ],
)
def test_a_zip_spec_that_cannot_work_is_refused(tmp_path, change, message):
    with pytest.raises(ConfigValidationError, match=message):
        _table(tmp_path, ABS_ZIP.replace(*change))


def test_inline_recon_needs_a_line_format_and_a_zip_needs_an_append_load(tmp_path):
    with pytest.raises(ConfigValidationError, match="inline"):
        _table(tmp_path, CM_ZIP.replace("format: csv", "format: parquet"))
    with pytest.raises(ConfigValidationError, match="append load"):
        _table(
            tmp_path / "b",
            ABS_ZIP,
            extra="  dedup: true\n  primary_keys: [thing_id]\n  watermark_column: thing_id\n",
        )


# ------------------------------------------------------------------------------------- unpack


def test_a_zip_is_extracted_into_its_grain_with_the_zip_name_and_moved_to_unpacked(
    tmp_path, volume
):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(
        volume / "inbound", "abs_20261101.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    )

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    written = volume / "things" / "202611011805" / "abs_20261101.zip__abs_01730.dat"
    assert outcome.status == "PROCESSED" and outcome.message.startswith(zip_ingest.EXTRACTED)
    assert written.read_text() == ABS_DAT
    assert not list(written.parent.glob(".*"))  # no half-written file left
    archived = volume / "_unpacked" / "202611011805" / "abs_20261101.zip"
    assert archived.is_file() and not path.exists() and outcome.path == str(archived)
    (member,) = json.loads(zip_ingest.manifest_path(archived).read_text())["tables"][
        config.pipeline_id
    ]
    assert member["recon_count"] == 2 and member["recon_sum"] == "30.50"
    assert member["recon_source"] == "abs_01730.ctl" and member["path"] == str(written)
    # the control file is never a data file
    assert [p.name for p in written.parent.iterdir()] == [written.name]


def test_a_missing_control_file_fails_the_zip_before_anything_is_written(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(volume / "inbound", "abs_20261101.zip", {"abs_01730.dat": ABS_DAT})

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED"
    assert outcome.message == "archive: recon file missing: abs_01730.ctl"
    assert outcome.recon_where == "file" and outcome.recon_source == "abs_01730.ctl"
    assert not (volume / "things").exists()
    assert (volume / "_failed" / "202611011805" / "abs_20261101.zip").is_file()


@pytest.mark.parametrize(
    ("members", "message"),
    [
        (
            {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL, "abs_01731.ctl": ABS_CTL},
            "has no data file",
        ),
        (
            {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL.replace("RECCOUNT", "COUNT")},
            "no column RECCOUNT",
        ),
        (
            {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL.replace("000000002", "two")},
            "not a number",
        ),
        ({"readme.txt": "x"}, "no file matches abs_{token}.dat"),
        (
            {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL, "inner.zip": "x"},
            "zip inside a zip",
        ),
    ],
)
def test_a_zip_whose_files_cannot_be_reconciled_is_failed_whole(tmp_path, volume, members, message):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(volume / "inbound", "abs_1.zip", members)

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED" and message in outcome.message
    assert not (volume / "things").exists() and not path.exists()


def test_a_corrupt_or_encrypted_zip_is_failed(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    corrupt = volume / "inbound" / "abs_bad.zip"
    corrupt.write_bytes(b"PK\x03\x04 not really a zip")
    locked = _zip(
        volume / "inbound", "abs_locked.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    )
    data = bytearray(locked.read_bytes())
    central = data.find(b"PK\x01\x02")
    data[central + 8] |= (
        0x1  # the encrypted bit of the first entry's flags; zipfile will not write it
    )
    locked.write_bytes(bytes(data))

    (bad,) = zip_ingest.unpack_zip(corrupt, [config], NOW, {})
    (enc,) = zip_ingest.unpack_zip(locked, [config], NOW, {})

    assert "corrupt or truncated" in bad.message and "encrypted" in enc.message
    assert {p.name for p in (volume / "_failed" / "202611011805").iterdir()} == {
        "abs_bad.zip",
        "abs_locked.zip",
    }


def test_a_truncated_member_leaves_no_file_behind(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(
        volume / "inbound", "abs_1.zip", {"abs_01730.ctl": ABS_CTL, "abs_01730.dat": ABS_DAT * 200}
    )
    data = bytearray(path.read_bytes())
    start = data.find(b"A001")
    data[start : start + 4] = b"ZZZZ"  # damages the compressed or stored bytes, so the CRC fails
    path.write_bytes(bytes(data))

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED" and "corrupt or truncated" in outcome.message
    assert not [p for p in (volume / "things").rglob("*") if p.is_file()]


def test_a_zip_extracted_before_is_never_extracted_again(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(
        volume / "inbound", "abs_20261101.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    )
    history = {
        (config.pipeline_id, "abs_20261101.zip"): {
            "status": "PROCESSED",
            "message": "",
            "extracted": True,
        }
    }

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, history)

    assert outcome.status == "FAILED" and outcome.message.startswith(zip_ingest.ALREADY)
    assert "backfill" in outcome.message
    assert not (volume / "things").exists()
    assert (volume / "_failed" / "202611011805" / "abs_20261101.zip").is_file()


def test_a_file_already_in_the_grain_is_not_written_over(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    existing = volume / "things" / "202611011805" / "abs_1.zip__abs_01730.dat"
    existing.parent.mkdir(parents=True)
    existing.write_text("kept")
    path = _zip(
        volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    )

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert "already processed" in outcome.message and existing.read_text() == "kept"


def test_hold_takes_nothing_but_the_failed_zip(tmp_path, volume):
    config = _local(
        _table(
            tmp_path,
            ABS_ZIP.replace(
                '      delimiter: "|"\n', '      delimiter: "|"\n      next_run: hold\n'
            ),
        ),
        volume,
    )
    later = _zip(
        volume / "inbound", "abs_2.zip", {"abs_01731.dat": ABS_DAT, "abs_01731.ctl": ABS_CTL}
    )
    history = {
        (config.pipeline_id, "abs_1.zip"): {"status": "FAILED", "message": "x", "extracted": False}
    }

    (held,) = zip_ingest.unpack_zip(later, [config], NOW, history)
    resent = _zip(
        volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    )
    (taken,) = zip_ingest.unpack_zip(resent, [config], NOW, history)

    assert held.status == "FAILED" and held.message == "archive: held: waiting for abs_1.zip"
    assert later.is_file()  # left in inbound for when the hold ends
    assert taken.status == "PROCESSED"


def test_proceed_does_not_hold(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    later = _zip(
        volume / "inbound", "abs_2.zip", {"abs_01731.dat": ABS_DAT, "abs_01731.ctl": ABS_CTL}
    )
    history = {
        (config.pipeline_id, "abs_1.zip"): {"status": "FAILED", "message": "x", "extracted": True}
    }

    (outcome,) = zip_ingest.unpack_zip(later, [config], NOW, history)

    assert outcome.status == "PROCESSED"


def test_an_inline_trailer_is_left_out_of_the_file_and_kept_as_its_recon(tmp_path, volume):
    config = _local(_table(tmp_path, CM_ZIP), volume)
    path = _zip(volume / "inbound", "cm_files_20261101.zip", {"cm_20261101.csv": CM_CSV})

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    (member,) = outcome.members
    assert Path(member.path).read_text() == "thing_id,amount\nA001,1.00\nA002,2.00\n"
    assert member.recon_count == 2 and member.recon_source == "last line"
    assert member.recon_line == "CLUB MARINE ,31/03/2026,2,"


def test_an_inline_header_line_is_read_by_name(tmp_path, volume):
    source = CM_ZIP.replace("line: last, count: 3", "line: first, count: rows")
    config = _local(_table(tmp_path, source), volume)
    path = _zip(
        volume / "inbound", "cm_1.zip", {"cm_1.csv": "H,2\nthing_id,amount\nA001,1\nA002,2\n"}
    )

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED" and "has no column rows" in outcome.message
    source = CM_ZIP.replace("line: last, count: 3", "line: first, count: 2")
    config = _local(_table(tmp_path / "b", source), volume)
    path = _zip(
        volume / "inbound", "cm_2.zip", {"cm_2.csv": "H,2\nthing_id,amount\nA001,1\nA002,2\n"}
    )
    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})
    (member,) = outcome.members
    assert member.recon_count == 2
    assert Path(member.path).read_text() == "thing_id,amount\nA001,1\nA002,2\n"


def test_tables_sharing_a_zip_are_taken_together_or_not_at_all(tmp_path, volume):
    abs_table = _local(_table(tmp_path / "a", ABS_ZIP), volume)
    other = dataclasses.replace(
        abs_table,
        pipeline_id="files_others",
        path=str(volume / "others") + "/",
        zip=dataclasses.replace(
            abs_table.zip,
            members="oth_{token}.dat",
            control=dataclasses.replace(abs_table.zip.control, file="oth_{token}.ctl"),
        ),
    )
    path = _zip(
        volume / "inbound",
        "abs_1.zip",
        {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL, "oth_9.dat": ABS_DAT},
    )

    outcomes = zip_ingest.unpack_zip(path, [abs_table, other], NOW, {})

    assert [o.status for o in outcomes] == ["FAILED", "FAILED"]
    assert all(o.message == "archive: recon file missing: oth_9.ctl" for o in outcomes)
    assert not any(volume.joinpath("things").rglob("*.dat"))  # the first table's file is taken back


def test_a_control_row_is_tied_to_its_file_by_name(tmp_path, volume):
    source = ABS_ZIP.replace('members: "abs_{token}.dat"', 'members: "abs_*.dat"').replace(
        'file: "abs_{token}.ctl"', 'file: "abs.ctl"\n      file_column: FILE'
    )
    config = _local(_table(tmp_path, source), volume)
    ctl = "FILE|RECSUM|RECCOUNT\nabs_b.dat|30.50|2\nabs_a.dat|10.25|1\n"
    path = _zip(
        volume / "inbound",
        "abs_1.zip",
        {"abs_a.dat": "thing_id|amount\nA|10.25\n", "abs_b.dat": ABS_DAT, "abs.ctl": ctl},
    )

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert [(m.member, m.recon_count, m.recon_sum) for m in outcome.members] == [
        ("abs_a.dat", 1, "10.25"),
        ("abs_b.dat", 2, "30.50"),
    ]


def test_one_control_row_for_several_files_is_refused(tmp_path, volume):
    source = ABS_ZIP.replace('members: "abs_{token}.dat"', 'members: "abs_*.dat"').replace(
        'file: "abs_{token}.ctl"', 'file: "abs.ctl"'
    )
    config = _local(_table(tmp_path, source), volume)
    path = _zip(
        volume / "inbound",
        "abs_1.zip",
        {"abs_a.dat": ABS_DAT, "abs_b.dat": ABS_DAT, "abs.ctl": ABS_CTL},
    )

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED" and "file_column" in outcome.message


# -------------------------------------------------------------------------- the task, and spark


class _Result:
    def __init__(self, rows=()):
        self.rows = list(rows)

    def collect(self):
        return self.rows


class _Spark:
    """Records SQL and the rows appended to ledger_detail."""

    def __init__(self, answers=None):
        self.sql_seen: list[str] = []
        self.appended: list[tuple] = []
        self.writes: list[tuple[str, list]] = []
        self.answers = answers or []

    def sql(self, text):
        self.sql_seen.append(text)
        for needle, rows in self.answers:
            if needle in text:
                return _Result(rows)
        return _Result()

    def createDataFrame(self, records, schema):
        spark = self

        class _Writer:
            def mode(self, _):
                return self

            def saveAsTable(self, name):
                spark.appended.extend(records)
                spark.writes.append((name, list(records)))
                spark.table = name

        class _Frame:
            write = _Writer()

        self.schema = schema
        return _Frame()


def _appended(spark) -> list[dict]:
    from lakeflow_framework.pipeline_metrics import DETAIL_COLUMNS

    columns = (*DETAIL_COLUMNS, *zip_ingest.RECON_COLUMNS)
    return [dict(zip(columns, row, strict=False)) for row in spark.appended]


def test_the_unpack_task_records_every_zip_and_fails_when_none_was_taken(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT})
    _zip(volume / "inbound", "other.zip", {"x.dat": "x"})  # matches no table: not touched
    spark = _Spark()

    with pytest.raises(zip_ingest.ZipFailure, match="recon file missing"):
        zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)

    (row,) = _appended(spark)
    assert spark.table == "framework_dev.framework_meta.ledger_detail"
    assert row["update_id"] == "zip-42" and row["status"] == "FAILED"
    assert (row["recon_where"], row["recon_source"]) == ("file", "abs_01730.ctl")
    assert "recon_actual_sum DECIMAL(38,9)" in spark.schema
    assert (volume / "inbound" / "other.zip").is_file()


def test_the_unpack_task_lets_the_pipeline_run_when_one_zip_was_taken(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT})
    _zip(volume / "inbound", "abs_2.zip", {"abs_01731.dat": ABS_DAT, "abs_01731.ctl": ABS_CTL})
    spark = _Spark()

    outcomes = zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)

    assert sorted(o.status for o in outcomes) == ["FAILED", "PROCESSED"]
    assert len(spark.appended) == 2
    assert any(
        "ledger_detail_archive" in sql for sql in spark.sql_seen
    )  # history is read from both


def test_zip_rows_do_not_count_as_files_the_pipeline_read():
    spark = _Spark()
    read_by_pipeline(spark, "framework_dev", "files_things", ["/Volumes/a/b/c/x.csv"])
    assert "update_id NOT LIKE 'zip-%'" in spark.sql_seen[0]


# --------------------------------------------------------------------------------------- recon


def _extracted(tmp_path, volume, source=ABS_ZIP, **zip_changes):
    config = _local(_table(tmp_path, source), volume)
    if zip_changes:
        config = dataclasses.replace(config, zip=dataclasses.replace(config.zip, **zip_changes))
    path = _zip(
        volume / "inbound",
        "abs_1.zip",
        {
            "abs_01730.dat": ABS_DAT,
            "abs_01730.ctl": ABS_CTL,
            "abs_01731.dat": ABS_DAT,
            "abs_01731.ctl": ABS_CTL,
        },
    )
    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})
    return config, outcome.path, zip_ingest.read_manifest(outcome.path)


def _hook_row(path: str, read: int, status="PROCESSED"):
    return {
        "update_id": "upd-1",
        "dataflow": "files_things",
        "detail_kind": "file",
        "status": status,
        "src_file_path": "dbfs:" + path,
        "src_file_name": Path(path).name,
        "rows_read": read,
        "rows_inserted": read,
        "rows_quarantined": 0,
        "rows_dropped": 0,
        "error_message": None,
    }


def test_recon_records_the_control_and_the_load_on_the_pipeline_row(tmp_path, volume):
    config, archive, manifest = _extracted(tmp_path, volume)
    paths = [m["path"] for m in manifest["tables"][config.pipeline_id]]
    spark = _Spark([("sum(value)", [{"path": "dbfs:" + p, "total": "30.50"} for p in paths])])

    rows, summary = zip_ingest.reconcile(
        spark,
        "framework_dev",
        config,
        archive,
        manifest,
        update_id="zip-42",
        since=NOW,
        now=NOW,
        loaded_rows=lambda wanted: {p: _hook_row(p, 2) for p in wanted},
    )

    assert [r["update_id"] for r in rows] == [
        "upd-1",
        "upd-1",
    ]  # replaces the hook's row in the view
    assert all(
        r["status"] == "PROCESSED" and r["recon_count"] == 2 == r["recon_actual_count"]
        for r in rows
    )
    assert summary["status"] == "PROCESSED" and summary["update_id"] == "zip-42"
    assert summary["error_message"] == "archive: 2 of 2 file(s) loaded and reconciled"
    assert "_ingest_timestamp >=" in spark.sql_seen[0]


def test_a_count_or_sum_that_does_not_match_fails_the_file(tmp_path, volume):
    config, archive, manifest = _extracted(tmp_path, volume)
    first, second = (m["path"] for m in manifest["tables"][config.pipeline_id])
    spark = _Spark(
        [("sum(value)", [{"path": first, "total": "30.50"}, {"path": second, "total": "30.49"}])]
    )

    rows, summary = zip_ingest.reconcile(
        spark,
        "framework_dev",
        config,
        archive,
        manifest,
        update_id="zip-42",
        since=NOW,
        now=NOW,
        loaded_rows=lambda wanted: {first: _hook_row(first, 2), second: _hook_row(second, 2)},
    )

    assert [r["status"] for r in rows] == ["PROCESSED", "FAILED"]
    assert rows[1]["error_message"] == "recon sum: control 30.50, file 30.49"
    assert summary["status"] == "FAILED" and "1 did not" in summary["error_message"]
    assert not any(
        sql.startswith("DELETE") for sql in spark.sql_seen
    )  # continue keeps the good file

    rows, _ = zip_ingest.reconcile(
        spark,
        "framework_dev",
        config,
        archive,
        manifest,
        update_id="zip-42",
        since=NOW,
        now=NOW,
        loaded_rows=lambda wanted: {first: _hook_row(first, 3), second: _hook_row(second, 2)},
    )
    assert rows[0]["error_message"] == "recon count: control 2, file 3"


def test_a_file_the_pipeline_did_not_read_is_recorded_not_loaded(tmp_path, volume):
    config, archive, manifest = _extracted(tmp_path, volume)
    no_control = _table(tmp_path / "n", NONE_ZIP).zip.control
    config = dataclasses.replace(config, zip=dataclasses.replace(config.zip, control=no_control))
    first, second = (m["path"] for m in manifest["tables"][config.pipeline_id])

    rows, summary = zip_ingest.reconcile(
        _Spark(),
        "framework_dev",
        config,
        archive,
        manifest,
        update_id="zip-42",
        since=NOW,
        now=NOW,
        loaded_rows=lambda wanted: {first: _hook_row(first, 2)},
    )

    assert rows[1]["update_id"] == "zip-42" and rows[1]["status"] == "FAILED"
    assert rows[1]["error_message"] == f"not loaded: {second}"
    assert summary["status"] == "FAILED"


def test_block_zip_takes_every_file_of_the_zip_out(tmp_path, volume):
    config, archive, manifest = _extracted(tmp_path, volume, on_fail="block_zip")
    first, second = (m["path"] for m in manifest["tables"][config.pipeline_id])
    spark = _Spark(
        [("sum(value)", [{"path": first, "total": "30.50"}, {"path": second, "total": "30.50"}])]
    )

    rows, summary = zip_ingest.reconcile(
        spark,
        "framework_dev",
        config,
        archive,
        manifest,
        update_id="zip-42",
        since=NOW,
        now=NOW,
        loaded_rows=lambda wanted: {
            first: _hook_row(first, 2),
            second: _hook_row(second, 2, "FAILED"),
        },
    )

    deletes = [sql for sql in spark.sql_seen if sql.startswith("DELETE")]
    assert deletes and all(first in sql and second in sql for sql in deletes)
    assert {sql.split()[2] for sql in deletes} == {
        config.table_name("bronze"),
        config.table_name("quarantine"),
    }
    assert [r["status"] for r in rows] == ["FAILED", "FAILED"]
    assert rows[0]["error_message"].startswith("zip blocked") and rows[0]["rows_inserted"] == 0
    assert "taken out of bronze and quarantine" in summary["error_message"]


def test_the_recon_task_fails_the_job_for_a_zip_the_unpack_failed(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    failed = {
        "dataflow": config.pipeline_id,
        "src_file_path": "/x/abs_9.zip",
        "src_file_name": "abs_9.zip",
        "status": "FAILED",
        "error_message": "archive: recon file missing: abs_9.ctl",
    }
    spark = _Spark([("update_id = 'zip-42'", [failed])])

    with pytest.raises(zip_ingest.ZipFailure, match="abs_9.zip"):
        zip_ingest.reconcile_zips(
            spark, "framework_dev", [config], run_id="42", now=NOW, sleep=lambda s: None
        )


# ------------------------------------------------------------------------------------ backfill


def test_a_corrected_zip_is_extracted_again_into_the_grain_it_failed_in(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    first = _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT})
    (failed,) = zip_ingest.unpack_zip(first, [config], NOW, {})
    assert failed.status == "FAILED"
    _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL})
    spark = _Spark()

    files, (plan,) = zip_ingest.prepare_backfill(
        spark,
        "framework_dev",
        config,
        "files",
        ("abs_1.zip",),
        run_id="backfill-7",
        now=datetime(2026, 12, 5, tzinfo=UTC),
    )

    member = volume / "things" / "202611011805" / "abs_1.zip__abs_01730.dat"
    assert (
        plan.grain == "202611011805" and files == (str(member),) and member.read_text() == ABS_DAT
    )
    (row,) = _appended(spark)
    assert (
        row["update_id"] == "zip-backfill-7" and "extracted 1 file(s) again" in row["error_message"]
    )


def test_a_processed_zip_reprocessed_from_unpacked_replaces_its_files_and_drops_one_it_lost(
    tmp_path, volume
):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(
        volume / "inbound",
        "abs_1.zip",
        {
            "abs_01730.dat": ABS_DAT,
            "abs_01730.ctl": ABS_CTL,
            "abs_01731.dat": ABS_DAT,
            "abs_01731.ctl": ABS_CTL,
        },
    )
    (done,) = zip_ingest.unpack_zip(path, [config], NOW, {})
    lost = done.members[1].path
    archived = Path(done.path)
    with zipfile.ZipFile(archived, "w") as archive:  # the delivery is corrected to one file
        archive.writestr("abs_01730.dat", ABS_DAT)
        archive.writestr("abs_01730.ctl", ABS_CTL)
    spark = _Spark()

    files, (plan,) = zip_ingest.prepare_backfill(
        spark, "framework_dev", config, "files", (str(archived),), run_id="backfill-7"
    )
    assert files == (done.members[0].path,) and plan.stale == [lost]

    loaded = [_hook_row(done.members[0].path, 2) | {"src_file_path": done.members[0].path}]
    spark = _Spark([("sum(value)", [{"path": done.members[0].path, "total": "30.50"}])])
    failed = zip_ingest.finish_backfill(
        spark, "framework_dev", config, [plan], loaded, update_id="backfill-7", since=NOW, now=NOW
    )

    assert failed == [] and not Path(lost).exists()
    assert any(sql.startswith("DELETE") and lost in sql for sql in spark.sql_seen)
    assert archived.is_file()  # already in _unpacked under its grain: stays there
    assert len(zip_ingest.read_manifest(archived)["tables"][config.pipeline_id]) == 1
    summary = _appended(spark)[-1]
    assert summary["update_id"] == "zip-backfill-7" and summary["status"] == "PROCESSED"
    assert "1 earlier file(s) no longer in the zip" in summary["error_message"]


def test_mode_failed_takes_every_zip_whose_latest_row_failed(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(
        volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    )
    zip_ingest.unpack_zip(path, [config], NOW, {})
    history = [
        {
            "dataflow": config.pipeline_id,
            "src_file_name": "abs_1.zip",
            "status": "FAILED",
            "error_message": "archive: 1 of 2",
            "extracted": 1,
        }
    ]

    files, plans = zip_ingest.prepare_backfill(
        _Spark([("extracted FROM", history)]),
        "framework_dev",
        config,
        "failed",
        (),
        run_id="b",
        dry_run=True,
    )

    assert [p.name for p in plans] == ["abs_1.zip"] and files == (plans[0].members[0].path,)


def test_a_zip_that_still_fails_is_recorded_and_parked(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT})
    spark = _Spark()

    with pytest.raises(zip_ingest.ZipFailure, match="recon file missing"):
        zip_ingest.prepare_backfill(
            spark, "framework_dev", config, "files", ("abs_1.zip",), run_id="b", now=NOW
        )

    assert _appended(spark)[0]["status"] == "FAILED"
    assert (volume / "_failed" / "202611011805" / "abs_1.zip").is_file()


def test_a_reprocess_that_does_not_reconcile_goes_back_to_failed(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL})
    _, (plan,) = zip_ingest.prepare_backfill(
        _Spark(), "framework_dev", config, "files", ("abs_1.zip",), run_id="b", now=NOW
    )
    member = plan.members[0].path
    spark = _Spark([("sum(value)", [{"path": member, "total": "1.00"}])])

    failed = zip_ingest.finish_backfill(
        spark,
        "framework_dev",
        config,
        [plan],
        [_hook_row(member, 2) | {"src_file_path": member}],
        update_id="b",
        since=NOW,
        now=NOW,
    )

    assert failed and "recon sum" in failed[0]
    assert (volume / "_failed" / "202611011805" / "abs_1.zip").is_file()


def test_an_earlier_parked_copy_of_a_file_does_not_come_back_over_the_new_one(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    aside = volume / "_backfilled" / "things" / "202611011805" / "abs_1.zip__abs_01730.dat"
    aside.parent.mkdir(parents=True)
    aside.write_text("old")
    _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL})

    zip_ingest.prepare_backfill(
        _Spark(), "framework_dev", config, "files", ("abs_1.zip",), run_id="b", now=NOW
    )

    assert not aside.exists()


def test_backfill_takes_a_zip_path_outside_the_table_folder_and_skips_zip_rows_for_failed():
    from lakeflow_framework import backfill

    config = _table_for_backfill()
    backfill.check_files_belong(
        config,
        backfill.Selection(
            "files", files=("/Volumes/framework_dev/files_raw/landing/_failed/20261101/abs_1.zip",)
        ),
    )
    spark = _Spark()
    backfill._failed_files(spark, config)
    assert "NOT LIKE 'archive:%'" in spark.sql_seen[0]


def _table_for_backfill():
    import tempfile

    return _table(Path(tempfile.mkdtemp()), ABS_ZIP)


def test_zip_rows_fit_the_ledger_schema_in_spark(tmp_path, volume):
    pyspark = pytest.importorskip("pyspark.sql")
    session = (
        pyspark.SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(
        volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    )
    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})
    archive = zip_ingest._archive_row(config, outcome, "zip-1", NOW)
    member = {
        **archive,
        "recon_count": 2,
        "recon_sum": "30.50",
        "recon_actual_count": None,
        "recon_actual_sum": zip_ingest.Decimal("30.5"),
    }
    captured = {}

    class _Capture:
        def createDataFrame(self, records, schema):
            captured["frame"] = session.createDataFrame(records, schema)
            return type(
                "F",
                (),
                {
                    "write": type(
                        "W", (), {"mode": lambda s, m: s, "saveAsTable": lambda s, n: None}
                    )()
                },
            )()

    zip_ingest.write_rows(_Capture(), "framework_dev", [archive, member])
    rows = captured["frame"].collect()
    assert (
        rows[1]["recon_sum"] == zip_ingest.Decimal("30.500000000") and rows[1]["recon_count"] == 2
    )
    assert rows[0]["recon_where"] == "file" and rows[0]["recon_count"] is None


SAMPLES = Path(__file__).resolve().parents[1] / "sample files"


@pytest.mark.skipif(not SAMPLES.is_dir(), reason="the sample deliveries are not in this checkout")
def test_the_sample_deliveries_unpack_with_their_recon(tmp_path, volume):
    source = (
        ABS_ZIP.replace('"abs_*.zip"', '"ABS_*.zip"')
        .replace('"abs_{token}.dat"', '"ABS_BCAB_GRP_PRD_{token}.dat"')
        .replace('"abs_{token}.ctl"', '"ABS_BCAB_GRP_PRD_{token}.ctl"')
    )
    abs_table = _local(_table(tmp_path / "a", source), volume)
    control = dataclasses.replace(abs_table.zip.control, sum_column="TWBTRG")
    abs_table = dataclasses.replace(
        abs_table, zip=dataclasses.replace(abs_table.zip, control=control)
    )
    ctl = SAMPLES / "ABS_BCAB_GRP_PRD_260427_01730.ctl"
    path = _zip(
        volume / "inbound",
        "ABS_20260427.zip",
        {
            "ABS_BCAB_GRP_PRD_260427_01730.dat": (SAMPLES / "abs_sample.dat").read_text(),
            ctl.name: ctl.read_text(),
        },
    )
    (outcome,) = zip_ingest.unpack_zip(path, [abs_table], NOW, {})
    # The sample .dat is a 19-row excerpt. The .ctl is the full delivery, so the check refuses
    # it before anything is written and still records the control figures.
    assert outcome.status == "FAILED"
    assert "recon count: control 3679, file 19" in outcome.message
    assert (outcome.recon_count, outcome.recon_sum) == (3679, "87086.87")
    assert not [p for p in (volume / "things").rglob("*") if p.is_file()]

    cm_table = _local(_table(tmp_path / "c", CM_ZIP), volume)
    raw = (SAMPLES / "cm_file_sample.csv").read_bytes()
    path = volume / "inbound" / "cm_20260331.zip"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("cm_20260331.csv", raw)
    (outcome,) = zip_ingest.unpack_zip(path, [cm_table], NOW, {})
    (member,) = outcome.members
    written = Path(member.path).read_bytes()
    assert member.recon_count == 10 and member.recon_line.startswith("CLUB MARINE")
    assert written == raw[: raw.rindex(b"CLUB MARINE")]  # every byte but the trailer, BOM kept
    assert len(written.splitlines()) == 11  # the header and the ten rows the trailer counts


# ------------------------------------------------------------------- acknowledgement and inbound

GRAIN = "202611011805"
BARE_ZIP = '  format: csv\n  zip:\n    glob: "cm_*.zip"\n    members: "cm_*.csv"\n'
TI_FILE = '  format: csv\n  inbound:\n    glob: "TI_*AU.csv"\n'
TI_CSV = "thing_id,amount\nA001,1.00\nA002,2.00\n"


def _acked(source: str, block: str) -> str:
    """The source with an acknowledge block under its zip or inbound key."""

    key = "  inbound:\n" if "  inbound:\n" in source else "  zip:\n"
    head, tail = source.split(key)
    first, rest = tail.split("\n", 1)
    return f"{head}{key}{first}\n{block}{rest}"


def _arrived(path: Path, ago: timedelta) -> Path:
    stamp = (NOW - ago).timestamp()
    os.utime(path, (stamp, stamp))
    return path


def test_a_zip_with_no_control_and_no_acknowledge_loads_as_a_regular_delivery(tmp_path, volume):
    config = _local(_table(tmp_path, BARE_ZIP), volume)
    path = _zip(volume / "inbound", "cm_1.zip", {"cm_1.csv": TI_CSV, "cm_2.csv": TI_CSV})

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert config.zip.control.where == "none" and config.zip.acknowledge is None
    assert outcome.status == "PROCESSED" and len(outcome.members) == 2
    assert "acknowledged" not in outcome.message


@pytest.mark.parametrize(
    ("source", "members", "ack"),
    [
        (ABS_ZIP, {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}, "abs_1.zip.OK"),
        (BARE_ZIP, {"cm_1.csv": TI_CSV}, "cm_1.zip.OK"),
    ],
)
def test_a_delivery_waits_for_its_acknowledgement_then_moves_with_it(
    tmp_path, volume, source, members, ack
):
    spec = _acked(source, "    acknowledge: {wait: 2h}\n")
    config = _local(_table(tmp_path, spec), volume)
    name = "abs_1.zip" if source is ABS_ZIP else "cm_1.zip"
    path = _arrived(_zip(volume / "inbound", name, members), timedelta(minutes=10))

    (waiting,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert waiting.status == "WARNING" and waiting.message.startswith(zip_ingest.WAITING)
    assert ack in waiting.message and "2026-11-01 19:55 UTC" in waiting.message
    assert path.is_file() and not (volume / "things").exists()

    (volume / "inbound" / ack.replace(".OK", ".ok")).write_text("")  # any case
    (taken,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert taken.status == "PROCESSED" and f"acknowledged by {ack.replace('.OK', '.ok')}" in (
        taken.message
    )
    assert (volume / "_unpacked" / GRAIN / ack.replace(".OK", ".ok")).is_file()
    manifest = zip_ingest.read_manifest(taken.path)
    assert manifest["acknowledged_by"] == [ack.replace(".OK", ".ok")]


def test_an_acknowledgement_that_never_comes_fails_the_delivery_after_the_wait(tmp_path, volume):
    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h}\n")
    config = _local(_table(tmp_path, spec), volume)
    members = {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    path = _arrived(_zip(volume / "inbound", "abs_1.zip", members), timedelta(hours=3))

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED" and outcome.message.startswith(zip_ingest.ACK_MISSING)
    assert "abs_1.zip.OK did not arrive within 2h" in outcome.message
    assert (volume / "_failed" / GRAIN / "abs_1.zip").is_file() and not path.exists()
    assert not (volume / "things").exists()


def test_a_waiting_delivery_neither_fails_the_task_nor_counts_as_seen(tmp_path, volume):
    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 1d}\n")
    config = _local(_table(tmp_path, spec), volume)
    members = {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    _arrived(_zip(volume / "inbound", "abs_1.zip", members), timedelta(hours=1))
    spark = _Spark()

    (outcome,) = zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)

    assert outcome.status == "WARNING"
    assert _appended(spark)[0]["status"] == "WARNING"
    assert any(f"NOT LIKE '{zip_ingest.WAITING}%'" in sql for sql in spark.sql_seen)


def test_an_acknowledgement_file_is_never_a_delivery(tmp_path, volume):
    spec = _acked(TI_FILE.replace('"TI_*AU.csv"', '"TI_*"'), "    acknowledge: {wait: 2h}\n")
    config = _local(_table(tmp_path, spec), volume)
    (volume / "inbound" / "TI_1AU.csv").write_text(TI_CSV)
    (volume / "inbound" / "TI_1AU.csv.OK").write_text("")

    found = zip_ingest.scan_inbound([config])

    assert [p.name for p in found.deliveries] == ["TI_1AU.csv"]
    assert found.has(volume / "inbound", "ti_1au.csv.ok")


def test_quote_and_escape_change_how_a_line_is_split():
    assert zip_ingest._split("'ACME|INC'|10.25", "|") == ["'ACME", "INC'", "10.25"]
    assert zip_ingest._split("'ACME|INC'|10.25", "|", "'", "") == ["ACME|INC", "10.25"]
    assert zip_ingest._split("ACME\\|INC|10.25", "|", None, "\\") == ["ACME|INC", "10.25"]


def test_a_single_quoted_field_keeps_its_delimiter_and_is_still_written(tmp_path, volume):
    source = ABS_ZIP.replace(
        '  delimiter: "|"\n',
        '  delimiter: "|"\n  quote: single\n  escape: none\n',
    )
    config = _local(_table(tmp_path, source), volume)
    data = "thing_id|amount\n'ACME|INC'|10.25\n'BETA'|20.25\n"
    path = _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": data, "abs_01730.ctl": ABS_CTL})

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "PROCESSED"
    written = (volume / "things" / GRAIN / "abs_1.zip__abs_01730.dat").read_text()
    assert "'ACME|INC'|10.25" in written


def test_single_quoted_json_with_any_escape_is_summed(tmp_path, volume):
    source = (
        "  format: json\n"
        "  quote: single\n"
        "  escape_any: true\n"
        "  zip:\n"
        '    glob: "js_*.zip"\n'
        '    members: "js_{token}.json"\n'
        "    control:\n"
        "      where: file\n"
        '      file: "js_{token}.ctl"\n'
        "      count: RECCOUNT\n"
        "      sum: RECSUM\n"
        "      sum_column: amount\n"
        '      delimiter: "|"\n'
    )
    config = _local(_table(tmp_path, source), volume)
    body = "{\"amount\": 10.25}\n{'note': 'a\\q', 'amount': 20.25}\n"
    path = _zip(volume / "inbound", "js_1.zip", {"js_01730.json": body, "js_01730.ctl": ABS_CTL})

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "PROCESSED"


def test_a_zip_name_matches_in_any_case(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(
        volume / "inbound",
        "abs_20261101.ZIP",
        {"ABS_01730.DAT": ABS_DAT, "abs_01730.CTL": ABS_CTL},
    )

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "PROCESSED"
    assert outcome.members[0].member == "ABS_01730.DAT"


def test_a_count_that_does_not_match_is_refused_before_the_file_is_written(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    short = "thing_id|amount\nA001|10.25\n"
    _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": short, "abs_01730.ctl": ABS_CTL})
    spark = _Spark()

    with pytest.raises(zip_ingest.ZipFailure, match="recon count: control 2, file 1"):
        zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)

    assert not [p for p in (volume / "things").rglob("*") if p.is_file()]
    assert (volume / "_failed" / GRAIN / "abs_1.zip").is_file()
    detail = _appended(spark)
    assert detail[0]["status"] == "FAILED" and detail[0]["recon_actual_count"] == 1
    assert any("load_ledger" in name for name, _rows in spark.writes)


def test_a_string_sum_column_is_cast_when_spark_reads_the_file():
    seen: list[str] = []

    class _Frame:
        def option(self, *_args):
            return self

        def load(self, _path):
            return self

        def selectExpr(self, *exprs):
            seen.extend(exprs)
            return self

        def first(self):
            return {"n": 2, "total": "30.50"}

        def count(self):
            return 2

    class _Read:
        def format(self, _fmt):
            return _Frame()

    count, total = zip_ingest.spark_totals(type("S", (), {"read": _Read()})())(
        "x.parquet", "parquet", "amount", True
    )

    assert (count, total) == (2, "30.50")
    assert any("try_cast(`amount` AS DECIMAL(38,9))" in expr for expr in seen)


def test_a_missing_sum_column_fails_the_delivery_and_writes_nothing(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    dat = ABS_DAT.replace("amount", "total")
    path = _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": dat, "abs_01730.ctl": ABS_CTL})

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED"
    assert "recon sum column amount is not in abs_01730.dat" in outcome.message
    assert not list((volume / "things").rglob("*.dat"))
    assert (volume / "_failed" / GRAIN / "abs_1.zip").is_file()


@pytest.mark.parametrize(
    ("fmt", "first", "problem"),
    [
        ("csv", "id,AMOUNT\n", False),
        ("csv", "id,total\n", True),
        ("json", '{"id": 1, "amount": 2}\n', False),
        ("json", '{"id": 1}\n', True),
        ("json", "not json\n", True),
    ],
)
def test_the_sum_column_is_found_from_the_first_line_only(tmp_path, fmt, first, problem):
    config = _table(tmp_path, ABS_ZIP)
    config = dataclasses.replace(config, file_format=fmt, delimiter=",")
    data = tmp_path / "data"
    data.write_text(first + "x" * 10_000)

    found = zip_ingest._sum_column_problem(config, data, "data")

    assert bool(found) is problem


def test_a_columnar_file_is_checked_from_its_schema(tmp_path):
    config = dataclasses.replace(_table(tmp_path, ABS_ZIP), file_format="parquet")
    data = tmp_path / "x.parquet"
    data.write_bytes(b"PAR1")

    assert (
        zip_ingest._sum_column_problem(config, data, "x", columns_of=lambda p, f: ["AMOUNT"])
        is None
    )
    assert "not in x" in zip_ingest._sum_column_problem(
        config, data, "x", columns_of=lambda p, f: ["id"]
    )
    assert zip_ingest._sum_column_problem(config, data, "x") is None  # nothing to read it with


def test_a_plain_inbound_file_is_moved_into_its_grain_without_a_copy(tmp_path, volume):
    spec = _acked(TI_FILE, "    acknowledge: {wait: 2h}\n")
    config = _local(_table(tmp_path, spec), volume)
    path = volume / "inbound" / "TI_20261101180000AU.csv"
    path.write_text(TI_CSV)
    _arrived(path, timedelta(minutes=5))
    (volume / "inbound" / "TI_20261101180000AU.csv.OK").write_text("")
    inode = path.stat().st_ino

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    written = volume / "things" / GRAIN / "TI_20261101180000AU.csv"
    assert outcome.status == "PROCESSED" and written.read_text() == TI_CSV
    assert written.stat().st_ino == inode and not path.exists()
    assert config.path_glob == "TI_*AU.csv"
    manifest = zip_ingest.read_manifest(outcome.path)
    assert manifest["tables"][config.pipeline_id][0]["path"] == str(written)
    assert (volume / "_unpacked" / GRAIN / "TI_20261101180000AU.csv.OK").is_file()
    assert not list((volume / "inbound").iterdir())


def test_a_plain_inbound_file_with_a_trailer_is_copied_without_it(tmp_path, volume):
    spec = (
        TI_FILE + "    control: {where: inline, line: last, count: 3, sum: 4, sum_column: amount}\n"
    )
    config = _local(_table(tmp_path, spec), volume)
    path = volume / "inbound" / "TI_1AU.csv"
    path.write_text(TI_CSV + "T,x,2,3.00\n")

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    (member,) = outcome.members
    assert outcome.status == "PROCESSED" and (member.recon_count, member.recon_sum) == (2, "3.00")
    assert Path(member.path).read_text() == TI_CSV
    assert (volume / "_unpacked" / GRAIN / "TI_1AU.csv").is_file()


def test_a_plain_file_two_inbound_tables_match_is_left_in_place(tmp_path, volume):
    first = _local(_table(tmp_path / "a", TI_FILE), volume)
    second = dataclasses.replace(first, pipeline_id="files_other")
    path = volume / "inbound" / "TI_1AU.csv"
    path.write_text(TI_CSV)

    outcomes = zip_ingest.unpack_zip(path, [first, second], NOW, {})

    assert {o.status for o in outcomes} == {"FAILED"} and path.is_file()
    assert "more than one inbound table" in outcomes[0].message


def test_a_backfill_names_a_delivery_by_its_inbound_pattern(tmp_path, volume):
    plain = _local(_table(tmp_path / "p", TI_FILE), volume)
    packed = _local(_table(tmp_path / "z", ABS_ZIP), volume)

    assert zip_ingest.is_delivery_item(plain, "TI_1AU.csv")
    assert not zip_ingest.is_delivery_item(plain, f"{plain.path}{GRAIN}/TI_1AU.csv")
    assert not zip_ingest.is_delivery_item(plain, "other.csv")
    assert zip_ingest.is_delivery_item(packed, "abs_1.zip")
    assert not zip_ingest.is_delivery_item(packed, "abs_1.dat")


@pytest.mark.parametrize(
    ("source", "message"),
    [
        (TI_FILE + '  zip:\n    glob: "a_*.zip"\n    members: "a.csv"\n', "not both"),
        (TI_FILE.replace("TI_*AU.csv", "TI_*.zip"), "inbound.glob"),
        (TI_FILE + '    control: {where: file, file: "x.ctl", count: C}\n', "where file"),
        (_acked(BARE_ZIP, "    acknowledge: {wait: 2h, of: control}\n"), "does not take of"),
        (_acked(TI_FILE, "    acknowledge: {wait: 2h, of: data}\n"), "does not take of"),
        (_acked(BARE_ZIP, "    acknowledge: {wait: soon}\n"), "wait"),
        (_acked(BARE_ZIP, "    acknowledge: {wait: 0h}\n"), "wait"),
        (_acked(BARE_ZIP, "    acknowledge: {wait: 2h, suffix: OK}\n"), "suffix"),
        (_acked(BARE_ZIP, "    acknowledge: {wait: 2h, when: later}\n"), "when"),
    ],
)
def test_an_acknowledgement_or_inbound_spec_that_cannot_work_is_refused(tmp_path, source, message):
    with pytest.raises(ConfigValidationError, match=message):
        _table(tmp_path, source)


def test_an_acknowledge_block_survives_the_round_trip(tmp_path):
    spec = _acked(TI_FILE, "    acknowledge: {wait: 90m, suffix: .done}\n")
    config = _table(tmp_path, spec)

    assert config.zip.key == "inbound" and not config.zip.packed
    assert config.zip.acknowledge.wait == timedelta(minutes=90)
    document = config.canonical()["source_to_raw"]["source"]["inbound"]
    assert document["acknowledge"] == {"wait": "90m", "suffix": ".done"}
    assert "members" not in document
