"""Zipped deliveries: the spec contract, unpack, recon, and the ledger rows for every zip."""

from __future__ import annotations

import dataclasses
import json
import os
import zipfile
from datetime import UTC, datetime, timedelta
from decimal import Decimal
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
    # the files keep the name they have in the zip, so the pipeline reads what the pattern picked
    assert triggered.path_glob == "abs_*.dat"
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


def test_a_zip_is_extracted_into_its_grain_with_the_zip_name_and_moved_to_archive(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(
        volume / "inbound", "abs_20261101.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    )

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    written = volume / "things" / "202611011805" / "abs_01730.dat"
    assert outcome.status == "PROCESSED" and outcome.message.startswith(zip_ingest.EXTRACTED)
    assert written.read_text() == ABS_DAT
    assert not list(written.parent.glob(".*"))  # no half-written file left
    archived = volume / "_archive" / "202611011805" / "abs_20261101.zip"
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
        # the message says what the zip does hold, so a wrong pattern is plain to see
        ({"readme.txt": "x", "BCAB_SI3_1.dat": "x"}, "the zip holds BCAB_SI3_1.dat, readme.txt"),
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
    existing = volume / "things" / "202611011805" / "abs_01730.dat"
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
        self.views: dict[str, list] = {}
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

            def createOrReplaceTempView(self, name):  # noqa: N802 - the Spark name
                spark.views[name] = list(records)

        self.schema = schema
        return _Frame()


def _merges(spark) -> list[str]:
    return [sql for sql in spark.sql_seen if sql.startswith("MERGE")]


def _staged(spark, extra: tuple[str, ...] = ()) -> dict:
    """The last row staged for a MERGE, by column name."""

    from lakeflow_framework.pipeline_metrics import DETAIL_COLUMNS

    columns = (*DETAIL_COLUMNS, *extra)
    return dict(zip(columns, spark.views["_lff_ledger_stage"][-1], strict=False))


def _appended(spark) -> list[dict]:
    from lakeflow_framework.pipeline_metrics import DETAIL_COLUMNS

    columns = DETAIL_COLUMNS
    return [dict(zip(columns, row, strict=False)) for row in spark.appended]


def test_the_unpack_task_records_every_zip_and_fails_when_none_was_taken(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT})
    _zip(volume / "inbound", "other.zip", {"x.dat": "x"})  # matches no table: not touched
    spark = _Spark()

    with pytest.raises(zip_ingest.ZipFailure, match="recon file missing"):
        zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)

    unmatched, row = _appended(spark)
    assert spark.table == "framework_dev.framework_meta.ledger_detail"
    assert row["update_id"] == "zip-42" and row["status"] == "FAILED"
    assert (row["recon_where"], row["recon_source"]) == ("file", "abs_01730.ctl")
    assert "recon_actual_sum DECIMAL(38,9)" in spark.schema
    # a zip no glob takes is left where it is, and the ledger says why nothing loaded from it
    assert (volume / "inbound" / "other.zip").is_file()
    assert unmatched["status"] == "FAILED" and unmatched["src_file_name"] == "other.zip"
    assert unmatched["error_message"].startswith("archive: not matched: other.zip is in ")
    assert "matches none of: abs_*.zip" in unmatched["error_message"]


def test_a_delivery_in_a_date_folder_of_the_inbound_folder_is_taken_with_its_ack(tmp_path, volume):
    """The sender writes inbound/<date>/X.zip and X.ctl.ok: read one level down, acks beside the zip."""

    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n")
    config = _local(_table(tmp_path, spec), volume)
    dated = volume / "inbound" / "20261101"
    dated.mkdir()
    path = _arrived(
        _zip(dated, "abs_1.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}),
        timedelta(minutes=10),
    )
    (volume / "inbound" / "20261102").mkdir()  # empty folders are fine
    # an acknowledgement in another folder does not release the zip: it must be beside it
    (volume / "inbound" / "abs_01730.ctl.ok").write_text("")
    assert list(zip_ingest.find_zips([config])) == [path]

    (waiting,) = zip_ingest.unpack_zip(path, [config], NOW, {})
    assert waiting.status == "FAILED" and "abs_01730.ctl.OK not arrived" in waiting.message

    (dated / "abs_01730.ctl.ok").write_text("")
    spark = _Spark()
    (taken,) = zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)

    assert taken.status == "PROCESSED" and "acknowledged by abs_01730.ctl.ok" in taken.message
    assert (volume / "things" / GRAIN / "abs_01730.dat").is_file()
    assert (volume / "_archive" / GRAIN / "abs_1.zip").is_file()
    assert (volume / "_archive" / GRAIN / "abs_01730.ctl.ok").is_file()
    assert not path.exists() and not (dated / "abs_01730.ctl.ok").exists()


def test_files_two_levels_below_the_inbound_folder_are_reported_not_ignored(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    deep = volume / "inbound" / "2026" / "20261101"
    deep.mkdir(parents=True)
    _zip(deep, "abs_1.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL})
    (deep / "abs_01730.ctl.ok").write_text("")
    spark = _Spark()

    outcomes = zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)

    assert outcomes == []
    (row,) = _appended(spark)
    assert row["status"] == "FAILED" and row["src_file_name"] == "20261101/"
    message = row["error_message"]
    assert message.startswith("archive: not matched: 20261101/ is a folder inside ")
    assert "two levels below inbound/" in message and "Move them up one level" in message
    assert "abs_01730.ctl.ok, abs_1.zip" in message and "2 file(s)" in message
    assert (deep / "abs_1.zip").is_file()  # nothing moved


def test_a_backfill_finds_a_corrected_copy_in_a_date_folder(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    dated = volume / "inbound" / "20261101"
    dated.mkdir()
    path = _zip(dated, "abs_1.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL})

    found, _ = zip_ingest.find_archive(config, "abs_1.zip")

    assert found == path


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
    # the zip's row is the parent: the id of the pipeline update that loaded its files, and their
    # counts and recon figures added up
    assert summary["status"] == "PROCESSED" and summary["update_id"] == "upd-1"
    assert (summary["rows_read"], summary["rows_inserted"]) == (4, 4)
    assert (summary["recon_count"], summary["recon_actual_count"]) == (4, 4)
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
    assert rows[1]["error_message"].startswith("recon sum: control 30.50000, file 30.49000")
    assert summary["status"] == "FAILED" and "1 did not" in summary["error_message"]
    # a file that does not reconcile does not stay loaded, whatever on_fail says; with continue the
    # good file is kept
    deletes = [sql for sql in spark.sql_seen if sql.startswith("DELETE")]
    assert deletes and all(second in sql and first not in sql for sql in deletes)
    assert rows[0]["status"] == "PROCESSED" and rows[0]["rows_inserted"] == 2
    assert rows[1]["rows_inserted"] == 0 and rows[1]["rows_dropped"] == 2
    assert "rows of the file(s) that did not were taken out" in summary["error_message"]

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

    member = volume / "things" / "202611011805" / "abs_01730.dat"
    assert (
        plan.grain == "202611011805" and files == (str(member),) and member.read_text() == ABS_DAT
    )
    (row,) = _appended(spark)
    assert (
        row["update_id"] == "zip-backfill-7" and "extracted 1 file(s) again" in row["error_message"]
    )


def test_a_processed_zip_reprocessed_from_archive_replaces_its_files_and_drops_one_it_lost(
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
    assert archived.is_file()  # already in _archive under its grain: stays there
    assert len(zip_ingest.read_manifest(archived)["tables"][config.pipeline_id]) == 1
    assert not _appended(
        spark
    )  # nothing is added; the zip's row, written when it was taken, changes
    # no file failed, so no status is touched: one merge fills which zip and the control figures on the
    # files the backfill wrote, and one updates the zip
    assert len(_merges(spark)) == 2
    summary = _staged(spark, extra=("was_at",))
    assert summary["status"] == "PROCESSED" and summary["was_at"] == str(archived)
    assert summary["error_message"].startswith(zip_ingest.EXTRACTED)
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
    aside = volume / "_backfilled" / "things" / "202611011805" / "abs_01730.dat"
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


def test_an_extracted_file_keeps_the_name_it_has_in_the_zip(tmp_path, volume):
    config = _local(_table(tmp_path, BARE_ZIP), volume)
    path = _zip(volume / "inbound", "cm_1.zip", {"cm_1.csv": TI_CSV, "sub/cm_2.csv": TI_CSV})

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    names = sorted(Path(m.path).name for m in outcome.members)
    assert names == ["cm_1.csv", "cm_2.csv"]  # no zip name in front, no folder from the zip
    assert (volume / "things" / GRAIN / "cm_1.csv").is_file()
    assert config.path_glob == "cm_*.csv"  # the pipeline reads by the same pattern


def test_a_second_zip_with_a_file_of_the_same_name_is_refused_and_overwrites_nothing(
    tmp_path, volume
):
    config = _local(_table(tmp_path, BARE_ZIP), volume)
    first = _zip(volume / "inbound", "cm_1.zip", {"cm_1.csv": TI_CSV})
    zip_ingest.unpack_zip(first, [config], NOW, {})
    second = _zip(volume / "inbound", "cm_2.zip", {"cm_1.csv": "thing_id,amount\nZ,9.99\n"})

    (outcome,) = zip_ingest.unpack_zip(second, [config], NOW, {})

    assert outcome.status == "FAILED" and "already processed" in outcome.message
    assert "Files keep the name they have in the zip" in outcome.message
    assert (volume / "things" / GRAIN / "cm_1.csv").read_text() == TI_CSV  # the first is untouched
    assert (volume / "_failed" / GRAIN / "cm_2.zip").is_file()


@pytest.mark.parametrize("name", ["_cm_1.csv", ".cm_1.csv"])
def test_a_file_the_pipeline_would_skip_is_refused_not_lost_in_silence(tmp_path, volume, name):
    config = _local(_table(tmp_path, BARE_ZIP.replace("cm_*.csv", "*.csv")), volume)
    path = _zip(volume / "inbound", "cm_1.zip", {name: TI_CSV})

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED"
    assert (
        "starting with . or _ is skipped" in outcome.message
        and "rename it in the zip" in outcome.message
    )
    assert not (volume / "things").exists()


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

    assert waiting.status == "FAILED" and waiting.message.startswith(zip_ingest.WAITING)
    assert ack in waiting.message and "2026-11-01 19:55 UTC" in waiting.message
    assert path.is_file() and not (volume / "things").exists()

    (volume / "inbound" / ack.replace(".OK", ".ok")).write_text("")  # any case
    (taken,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert taken.status == "PROCESSED" and f"acknowledged by {ack.replace('.OK', '.ok')}" in (
        taken.message
    )
    assert (volume / "_archive" / GRAIN / ack.replace(".OK", ".ok")).is_file()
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
    assert path.is_file() and not (volume / "_failed").exists()  # left in place, not moved
    assert not (volume / "things").exists()

    # it fails again on the next run, and is taken as soon as the acknowledgement arrives
    (again,) = zip_ingest.unpack_zip(path, [config], NOW + timedelta(hours=1), {})
    assert again.status == "FAILED" and path.is_file()
    (volume / "inbound" / "abs_1.zip.ok").write_text("")
    (taken,) = zip_ingest.unpack_zip(path, [config], NOW + timedelta(hours=2), {})
    assert taken.status == "PROCESSED" and not path.exists()


CTL_ZIP = {
    "abs_01730.dat": ABS_DAT,
    "abs_01730.ctl": ABS_CTL,
    "abs_01731.dat": ABS_DAT,
    "abs_01731.ctl": ABS_CTL,
}


def test_a_zip_can_be_acknowledged_by_a_ctl_ok_per_control_file(tmp_path, volume):
    """The sender writes <control file>.ok (X.ctl.ok) beside the zip, not <zip name>.OK."""

    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n")
    config = _local(_table(tmp_path, spec), volume)
    assert config.zip.acknowledge.of == "control"
    path = _arrived(_zip(volume / "inbound", "abs_1.zip", CTL_ZIP), timedelta(minutes=10))

    (waiting,) = zip_ingest.unpack_zip(path, [config], NOW, {})
    assert waiting.status == "FAILED"
    assert "abs_01730.ctl.OK, abs_01731.ctl.OK not arrived" in waiting.message

    # the zip's own .OK is not what this table waits for, and one of two is not enough
    (volume / "inbound" / "abs_1.zip.OK").write_text("")
    (volume / "inbound" / "abs_01730.ctl.ok").write_text("")  # any case
    (partly,) = zip_ingest.unpack_zip(path, [config], NOW, {})
    assert partly.status == "FAILED" and "abs_01731.ctl.OK not arrived" in partly.message
    assert "abs_01730.ctl.OK" not in partly.message and path.is_file()

    (volume / "inbound" / "abs_01731.ctl.ok").write_text("")
    (taken,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert taken.status == "PROCESSED" and len(taken.members) == 2
    assert "acknowledged by abs_01730.ctl.ok, abs_01731.ctl.ok" in taken.message
    for ack in ("abs_01730.ctl.ok", "abs_01731.ctl.ok"):
        assert (volume / "_archive" / GRAIN / ack).is_file()
    assert zip_ingest.read_manifest(taken.path)["acknowledged_by"] == [
        "abs_01730.ctl.ok",
        "abs_01731.ctl.ok",
    ]


def test_a_ctl_ok_that_never_comes_fails_the_zip_and_names_it(tmp_path, volume):
    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n")
    config = _local(_table(tmp_path, spec), volume)
    path = _arrived(_zip(volume / "inbound", "abs_1.zip", CTL_ZIP), timedelta(hours=3))
    (volume / "inbound" / "abs_01730.ctl.ok").write_text("")

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED" and outcome.message.startswith(zip_ingest.ACK_MISSING)
    assert "abs_01731.ctl.OK did not arrive within 2h" in outcome.message
    assert path.is_file() and not (volume / "_failed").exists()
    assert (volume / "inbound" / "abs_01730.ctl.ok").is_file()  # the one that came stays beside it


def test_an_of_control_acknowledgement_survives_the_round_trip(tmp_path):
    config = _table(tmp_path, _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n"))

    document = config.canonical()["source_to_raw"]["source"]["zip"]["acknowledge"]

    assert document == {"wait": "2h", "of": "control"}


def test_no_file_is_placed_until_every_file_of_the_zip_has_been_verified(
    tmp_path, volume, monkeypatch
):
    """Stage all, check all, then place all: the pipeline never sees half a delivery."""

    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(volume / "inbound", "abs_1.zip", CTL_ZIP)
    seen: list[list[str]] = []
    real = zip_ingest._commit

    def spy(partial, target):
        seen.append(sorted(p.name for p in target.parent.iterdir()))
        real(partial, target)

    monkeypatch.setattr(zip_ingest, "_commit", spy)

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "PROCESSED"
    # at the first rename both files are written and checked, and neither is visible yet
    assert seen[0] == [".abs_01730.dat.part", ".abs_01731.dat.part"]
    assert sorted(p.name for p in (volume / "things" / GRAIN).iterdir()) == [
        "abs_01730.dat",
        "abs_01731.dat",
    ]


def test_one_file_that_does_not_match_its_control_places_none_of_the_zip(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    members = {**CTL_ZIP, "abs_01731.ctl": ABS_CTL.replace("000000002", "000000003")}
    path = _zip(volume / "inbound", "abs_1.zip", members)

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED"
    assert "recon count: control 3, file 2" in outcome.message
    # not the good file, and no hidden leftover (an empty date folder is all that remains)
    assert not [p for p in (volume / "things").rglob("*") if p.is_file()]
    assert (volume / "_failed" / GRAIN / "abs_1.zip").is_file()


def test_every_member_of_the_zip_is_checksummed_even_one_nothing_reads(tmp_path, volume):
    """A damaged README is no use to the table, but a zip that is damaged anywhere is not trusted."""

    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = volume / "inbound" / "abs_1.zip"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_STORED) as archive:
        for member, text in {**CTL_ZIP, "README.txt": "CLEAN-PAYLOAD-0123"}.items():
            archive.writestr(member, text)
    path.write_bytes(path.read_bytes().replace(b"CLEAN-PAYLOAD-0123", b"DIRTY-PAYLOAD-0123"))

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED"
    assert "corrupt or truncated zip: bad checksum for README.txt" in outcome.message
    assert not list((volume / "things").rglob("*"))


def test_the_control_files_are_kept_and_the_ledger_says_what_was_verified(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    path = _zip(volume / "inbound", "abs_1.zip", CTL_ZIP)

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    archive = volume / "_archive" / GRAIN
    # the control files are written out beside the zip, as sent, and never into the raw path
    assert (archive / "abs_01730.ctl").read_text() == ABS_CTL
    assert (archive / "abs_01731.ctl").read_text() == ABS_CTL
    assert not list((volume / "things" / GRAIN).glob("*.ctl"))
    assert "control file(s) kept in" in outcome.message and "abs_01730.ctl" in outcome.message
    # what each data file held, as checked before it was placed
    assert "verified against its control before loading: " in outcome.message
    assert "abs_01730.dat: 2 rows, sum 30.50 = control abs_01730.ctl" in outcome.message
    first = outcome.members[0]
    assert (first.verified_count, first.verified_sum) == (2, "30.50")
    manifest = zip_ingest.read_manifest(outcome.path)
    assert manifest["controls"] == ["abs_01730.ctl", "abs_01731.ctl"]
    assert manifest["tables"]["files_things"][0]["verified_count"] == 2


def test_an_archive_in_the_old_folder_name_can_still_be_reloaded(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    old = volume / "_unpacked" / GRAIN
    old.mkdir(parents=True)
    kept = _zip(old, "abs_1.zip", CTL_ZIP)

    found, grain = zip_ingest.find_archive(config, "abs_1.zip")

    assert (found, grain) == (kept, GRAIN)


def test_a_waiting_delivery_neither_fails_the_task_nor_counts_as_seen(tmp_path, volume):
    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 1d}\n")
    config = _local(_table(tmp_path, spec), volume)
    members = {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    _arrived(_zip(volume / "inbound", "abs_1.zip", members), timedelta(hours=1))
    spark = _Spark()

    (outcome,) = zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)

    assert outcome.status == "FAILED"
    assert _appended(spark)[0]["status"] == "FAILED"
    assert any(f"NOT LIKE '{zip_ingest.WAITING}%'" in sql for sql in spark.sql_seen)


def test_the_unpack_task_polls_for_the_acknowledgement_and_then_takes_the_delivery(
    tmp_path, volume
):
    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h}\n")
    config = _local(_table(tmp_path, spec), volume)
    members = {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    _arrived(_zip(volume / "inbound", "abs_1.zip", members), timedelta(minutes=10))
    slept: list[float] = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        if len(slept) == 2:  # the acknowledgement lands during the second wait
            (volume / "inbound" / "abs_1.zip.OK").write_text("")

    outcomes = zip_ingest.unpack_zips(
        _Spark(),
        "framework_dev",
        [config],
        run_id="42",
        poll_seconds=30,
        now=NOW,
        sleep=sleep,
        clock=lambda: NOW,
    )

    assert slept == [30, 30]
    assert [o.status for o in outcomes] == ["PROCESSED"]


def test_the_unpack_task_fails_when_the_acknowledgement_has_not_come_by_the_end_of_the_wait(
    tmp_path, volume
):
    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h}\n")
    config = _local(_table(tmp_path, spec), volume)
    members = {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}
    path = _arrived(_zip(volume / "inbound", "abs_1.zip", members), timedelta(minutes=10))
    clock_now = [NOW]

    def sleep(seconds: float) -> None:
        clock_now[0] += timedelta(seconds=seconds)

    with pytest.raises(zip_ingest.ZipFailure) as failure:
        zip_ingest.unpack_zips(
            _Spark(),
            "framework_dev",
            [config],
            run_id="42",
            poll_seconds=1800,
            now=NOW,
            sleep=sleep,
            clock=lambda: clock_now[0],
        )

    assert "did not arrive within 2h" in str(failure.value)
    assert path.is_file() and not (volume / "_failed").exists()  # left for the next run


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
    written = (volume / "things" / GRAIN / "abs_01730.dat").read_text()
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
    assert (volume / "_archive" / GRAIN / "TI_20261101180000AU.csv.OK").is_file()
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
    assert (volume / "_archive" / GRAIN / "TI_1AU.csv").is_file()


def test_a_plain_inbound_file_with_a_padded_header_name_is_loaded_with_the_name_trimmed(
    tmp_path, volume
):
    spec = (
        TI_FILE
        + "    control: {where: inline, line: first, count: 3, sum: 4, sum_column: amount}\n"
    )
    config = _local(_table(tmp_path, spec), volume)
    path = volume / "inbound" / "TI_1AU.csv"
    path.write_text("T,x,2,3.00\nthing_id,amount            \nA001,1.00\nA002,2.00\n")

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    (member,) = outcome.members
    assert outcome.status == "PROCESSED"
    assert Path(member.path).read_text() == "thing_id,amount\nA001,1.00\nA002,2.00\n"
    # the sender's file is archived as it came, padded name and recon line included
    archived = (volume / "_archive" / GRAIN / "TI_1AU.csv").read_text()
    assert archived == "T,x,2,3.00\nthing_id,amount            \nA001,1.00\nA002,2.00\n"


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
        (_acked(BARE_ZIP, "    acknowledge: {wait: 2h, of: control}\n"), "of control needs a zip"),
        (_acked(TI_FILE, "    acknowledge: {wait: 2h, of: control}\n"), "of control needs a zip"),
        (_acked(BARE_ZIP, "    acknowledge: {wait: 2h, of: data}\n"), "of must be one of"),
        (_acked(TI_FILE, "    acknowledge: {wait: 2h, of: data}\n"), "of must be one of"),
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


def test_blanks_around_a_header_name_are_trimmed_in_the_copy_the_pipeline_reads(tmp_path):
    import io

    config = _table(tmp_path, _acked(TI_FILE, "    acknowledge: {wait: 1h}\n"))
    clean = zip_ingest._header_cleaner(config)
    assert clean is not None
    padded = b"A,B ,CLAIM_YEAR_IND            \r\n"
    assert clean(padded) == b"A,B,CLAIM_YEAR_IND\r\n"
    assert clean(b"\xef\xbb\xbfA, B\n") == b"\xef\xbb\xbfA,B\n"
    clean_line = b"A,B,C\r\n"
    assert clean(clean_line) is clean_line  # a header with nothing to trim is left as it was

    rows = b"1,2,3  \r\n4,5,6\r\n"
    recon = b'"POLISY",8,x\r\n'
    for skip, data in (
        ("first", recon + padded + rows),
        ("last", padded + rows + recon),
        (None, padded + rows),
    ):
        out = io.BytesIO()
        zip_ingest._copy(io.BytesIO(data), out, skip, clean)
        assert (
            out.getvalue() == b"A,B,CLAIM_YEAR_IND\r\n" + rows
        )  # values and the rest as they were


def test_an_acknowledgement_can_replace_the_extension_instead_of_adding_to_it(tmp_path, volume):
    spec = _acked(TI_FILE, "    acknowledge: {wait: 1h, replace_extension: true}\n")
    config = _table(tmp_path, spec)

    document = config.canonical()["source_to_raw"]["source"]["inbound"]
    assert document["acknowledge"] == {"wait": "1h", "replace_extension": True}
    ack = config.zip.acknowledge
    assert ack.companion("TI_1AU.csv") == "TI_1AU.OK"
    assert ack.companion("noextension") == "noextension.OK"
    assert ack.companion("a.b.csv") == "a.b.OK"
    # the default is unchanged: the suffix is added to the whole name
    plain = _table(tmp_path, _acked(TI_FILE, "    acknowledge: {wait: 1h}\n")).zip.acknowledge
    assert plain.companion("TI_1AU.csv") == "TI_1AU.csv.OK"

    # the delivery waits for TI_1AU.OK, and takes it in any case
    local = _local(config, volume)
    data = volume / "inbound" / "TI_1AU.csv"
    data.parent.mkdir(parents=True, exist_ok=True)
    data.write_text("x")
    missing, present = zip_ingest._acknowledgements(data, [local], None)
    assert missing == ["TI_1AU.OK"] and present == []
    (volume / "inbound" / "ti_1au.ok").write_text("")
    missing, present = zip_ingest._acknowledgements(data, [local], None)
    assert missing == [] and [p.name for p in present] == ["ti_1au.ok"]

    with pytest.raises(ConfigValidationError, match="replace_extension"):
        _table(tmp_path, _acked(TI_FILE, "    acknowledge: {wait: 1h, replace_extension: maybe}\n"))


# ------------------------------------------------------------- a delivery stays whole, and is checked


def _acknowledged_delivery(tmp_path, volume):
    """A zip of two data/control pairs, released by one .ctl.ok each, taken into the archive."""

    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n")
    config = _local(_table(tmp_path, spec), volume)
    path = _arrived(_zip(volume / "inbound", "abs_1.zip", CTL_ZIP), timedelta(minutes=10))
    for name in ("abs_01730.ctl.ok", "abs_01731.ctl.ok"):
        (volume / "inbound" / name).write_text("")
    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})
    assert outcome.status == "PROCESSED", outcome.message
    return config, outcome


WHOLE = [
    "abs_01730.ctl",
    "abs_01730.ctl.ok",
    "abs_01731.ctl",
    "abs_01731.ctl.ok",
    "abs_1.zip",
    "abs_1.zip.json",
]


def _names(folder: Path) -> list[str]:
    return sorted(p.name for p in folder.iterdir()) if folder.is_dir() else []


def test_a_delivery_is_archived_whole_with_its_control_and_ok_files(tmp_path, volume):
    _acknowledged_delivery(tmp_path, volume)

    assert _names(volume / "_archive" / GRAIN) == WHOLE
    assert _names(volume / "inbound") == []


def test_a_blocked_data_file_takes_its_zip_control_and_ok_files_to_failed_with_it(tmp_path, volume):
    config, outcome = _acknowledged_delivery(tmp_path, volume)
    data = outcome.members[0].path

    parked = zip_ingest.park_delivery_of(config, "dbfs:" + data)

    assert parked == volume / "_failed" / GRAIN / "abs_1.zip"
    assert _names(volume / "_failed" / GRAIN) == WHOLE
    assert _names(volume / "_archive" / GRAIN) == []  # nothing of it left behind


def test_a_file_that_came_from_no_delivery_parks_nothing_else(tmp_path, volume):
    config, _ = _acknowledged_delivery(tmp_path, volume)

    other = str(volume / "things" / GRAIN / "other.dat")

    assert zip_ingest.park_delivery_of(config, other) is None
    assert _names(volume / "_archive" / GRAIN) == WHOLE


def test_a_delivery_that_fails_the_recon_task_leaves_nothing_but_in_failed(
    tmp_path, volume, monkeypatch
):
    config, outcome = _acknowledged_delivery(tmp_path, volume)
    monkeypatch.setattr(zip_ingest, "_settle", lambda *args, **kwargs: None)
    monkeypatch.setattr(zip_ingest, "_loaded_rows", lambda *args: {})  # the pipeline loaded none
    archive_row = {
        "dataflow": config.pipeline_id,
        "src_file_path": outcome.path,
        "src_file_name": "abs_1.zip",
        "status": "PROCESSED",
        "error_message": f"{zip_ingest.EXTRACTED}2 file(s) into x",
    }
    spark = _Spark([("update_id = 'zip-42'", [archive_row])])

    with pytest.raises(zip_ingest.ZipFailure, match="not loaded"):
        zip_ingest.reconcile_zips(
            spark, "framework_dev", [config], run_id="42", now=NOW, sleep=lambda s: None
        )

    assert _names(volume / "_failed" / GRAIN) == WHOLE
    assert _names(volume / "_archive" / GRAIN) == []
    # the data files that never loaded are out of the raw path too, so a later run cannot load them
    assert _names(volume / "things" / GRAIN) == []
    assert _names(volume / "_failed" / "things" / GRAIN) == ["abs_01730.dat", "abs_01731.dat"]
    # the zip's row, written at unpack, is updated in place to FAILED, at its new place in _failed
    parent = _staged(spark, extra=("was_at",))
    assert parent["status"] == "FAILED" and "_failed" in parent["src_file_path"]
    assert parent["was_at"] == outcome.path and parent["src_file_name"] == "abs_1.zip"
    assert parent["error_message"].startswith(zip_ingest.EXTRACTED)  # it still reads as extracted
    assert "failed after the load: " in parent["error_message"]
    assert len(_merges(spark)) == 2  # the two files, then the zip


def test_a_backfill_will_not_start_when_a_file_that_came_with_the_zip_is_missing(tmp_path, volume):
    config, outcome = _acknowledged_delivery(tmp_path, volume)
    (volume / "_archive" / GRAIN / "abs_01731.ctl.ok").unlink()
    spark = _Spark()

    for dry_run in (True, False):
        with pytest.raises(zip_ingest.ZipFailure, match="cannot be reprocessed") as raised:
            zip_ingest.prepare_backfill(
                spark,
                "framework_dev",
                config,
                "files",
                ("abs_1.zip",),
                run_id="b",
                dry_run=dry_run,
                now=NOW,
            )
        assert "abs_01731.ctl.ok" in str(raised.value) and "abs_01730" not in str(raised.value)

    assert spark.appended == []  # nothing recorded and nothing moved
    assert (volume / "_archive" / GRAIN / "abs_1.zip").is_file()
    assert Path(outcome.members[0].path).is_file()


def test_a_reprocess_returns_the_zip_to_the_archive_with_everything_that_came_with_it(
    tmp_path, volume
):
    config, outcome = _acknowledged_delivery(tmp_path, volume)
    zip_ingest.park_package(config, Path(outcome.path))  # it failed: the whole delivery is parked
    assert _names(volume / "_failed" / GRAIN) == WHOLE

    _, plans = zip_ingest.prepare_backfill(
        _Spark(), "framework_dev", config, "files", ("abs_1.zip",), run_id="b", now=NOW
    )
    members = [m.path for plan in plans for m in plan.members]
    loaded = [_hook_row(path, 2) | {"src_file_path": path} for path in members]
    sums = [{"path": path, "total": "30.50"} for path in members]
    failed = zip_ingest.finish_backfill(
        _Spark([("sum(value)", sums)]),
        "framework_dev",
        config,
        plans,
        loaded,
        update_id="b",
        since=NOW,
        now=NOW,
    )

    assert failed == []
    assert _names(volume / "_archive" / GRAIN) == WHOLE  # whole again, in one place
    assert _names(volume / "_failed" / GRAIN) == []
    manifest = zip_ingest.read_manifest(volume / "_archive" / GRAIN / "abs_1.zip")
    assert manifest["controls"] == ["abs_01730.ctl", "abs_01731.ctl"]
    assert manifest["acknowledged_by"] == ["abs_01730.ctl.ok", "abs_01731.ctl.ok"]


# ----------------------------------------- recon is matched before anything is processed, and logged


def _detail_rows(spark) -> list[dict]:
    """The rows written to ledger_detail, and not the load_ledger rows a refusal also writes."""

    from lakeflow_framework.pipeline_metrics import DETAIL_COLUMNS

    columns = DETAIL_COLUMNS
    return [
        dict(zip(columns, row, strict=False))
        for table, records in spark.writes
        if table.endswith(".ledger_detail")
        for row in records
    ]


def _refused(spark, config, zip_name: str, members: dict[str, str], volume: Path):
    _zip(volume / "inbound", zip_name, members)
    with pytest.raises(zip_ingest.ZipFailure):
        zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)
    return _detail_rows(spark)


def test_a_control_file_that_does_not_match_is_refused_upfront_with_every_file_logged(
    tmp_path, volume
):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    members = {**CTL_ZIP, "abs_01731.ctl": ABS_CTL.replace("000000002", "000000003")}

    rows = _refused(_Spark(), config, "abs_1.zip", members, volume)

    by_name = {r["src_file_name"]: r for r in rows}
    assert set(by_name) == {"abs_1.zip", "abs_01730.dat", "abs_01731.dat"}
    zip_row = by_name["abs_1.zip"]
    assert zip_row["status"] == "FAILED" and zip_row["error_message"].startswith("archive: ")
    assert (
        "recon count: control 3, file 2 in abs_01731.dat (control abs_01731.ctl)"
        in (zip_row["error_message"])
    )
    bad = by_name["abs_01731.dat"]
    assert bad["status"] == "FAILED" and not bad["error_message"].startswith("archive:")
    assert "recon count: control 3, file 2" in bad["error_message"]
    assert (bad["recon_where"], bad["recon_source"]) == ("file", "abs_01731.ctl")
    assert (bad["recon_count"], bad["recon_actual_count"]) == (3, 2)
    assert bad["src_file_path"].endswith(f"things/{GRAIN}/abs_01731.dat")
    held = by_name["abs_01730.dat"]  # a good file is held back with the rest, and says so
    assert held["status"] == "FAILED" and "abs_01731.dat does not pass" in held["error_message"]
    # it did match its control (2 rows against 2): the row says so, and that it was held back anyway
    assert (held["recon_source"], held["recon_count"], held["recon_actual_count"]) == (
        "abs_01730.ctl",
        2,
        2,
    )
    assert not list((volume / "things").rglob("*.dat"))  # nothing was placed


def test_a_sum_that_does_not_match_the_control_is_refused_upfront_and_logged(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    members = {**CTL_ZIP, "abs_01730.ctl": ABS_CTL.replace("000000000030.50", "000000000030.51")}

    rows = _refused(_Spark(), config, "abs_1.zip", members, volume)

    bad = {r["src_file_name"]: r for r in rows}["abs_01730.dat"]
    assert "recon sum: control 30.51000, file 30.50000" in bad["error_message"]
    assert (Decimal(str(bad["recon_sum"])), Decimal(str(bad["recon_actual_sum"]))) == (
        Decimal("30.51"),
        Decimal("30.50"),
    )


def test_a_trailer_line_that_does_not_match_is_refused_upfront_and_logged(tmp_path, volume):
    """No control file: the figure is on the file's last line, and is matched all the same."""

    config = _local(_table(tmp_path, CM_ZIP), volume)
    wrong = "thing_id,amount\nA001,1.00\nA002,2.00\nCLUB MARINE ,31/03/2026,5,\n"

    rows = _refused(_Spark(), config, "cm_1.zip", {"cm_1.csv": wrong}, volume)

    by_name = {r["src_file_name"]: r for r in rows}
    bad = by_name["cm_1.csv"]
    assert bad["status"] == "FAILED"
    assert (
        "recon count: control 5, file 2 in cm_1.csv (control last line)"
        in (by_name["cm_1.zip"]["error_message"])
    )
    assert (bad["recon_where"], bad["recon_source"]) == ("inline", "last line")
    assert (bad["recon_count"], bad["recon_actual_count"]) == (5, 2)
    assert not list((volume / "things").rglob("*.csv"))


def test_a_trailer_that_matches_lets_the_file_through_without_its_trailer(tmp_path, volume):
    config = _local(_table(tmp_path, CM_ZIP), volume)
    path = _zip(volume / "inbound", "cm_1.zip", {"cm_1.csv": CM_CSV})

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "PROCESSED"
    assert "cm_1.csv: 2 rows = control last line" in outcome.message
    assert (volume / "things" / GRAIN / "cm_1.csv").read_text() == (
        "thing_id,amount\nA001,1.00\nA002,2.00\n"
    )


def test_a_plain_file_whose_trailer_does_not_match_is_refused_upfront_and_logged(tmp_path, volume):
    source = (
        TI_FILE + "    control: {where: inline, line: last, count: 2, sum: 3, sum_column: amount}\n"
    )
    config = _local(_table(tmp_path, source), volume)
    (volume / "inbound" / "TI_1AU.csv").write_text(TI_CSV + "T,9,3.00\n")
    spark = _Spark()

    with pytest.raises(zip_ingest.ZipFailure):
        zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)

    (row,) = [r for r in _detail_rows(spark) if r["status"] == "FAILED"]
    assert row["src_file_name"] == "TI_1AU.csv"
    assert (
        "recon count: control 9, file 2 in TI_1AU.csv (control last line)" in row["error_message"]
    )
    assert (row["recon_count"], row["recon_actual_count"]) == (9, 2)
    assert not list((volume / "things").rglob("*.csv"))  # not placed
    assert (volume / "_failed" / GRAIN / "TI_1AU.csv").is_file()  # parked whole


def _reconcile_stored(tmp_path, volume, stored, dropped=(0, 0), **zip_changes):
    """Reconcile a two-file zip whose tables hold ``stored`` rows for each file."""

    config, archive, manifest = _extracted(tmp_path, volume, **zip_changes)
    first, second = (m["path"] for m in manifest["tables"][config.pipeline_id])
    spark = _Spark(
        [
            ("sum(value)", [{"path": first, "total": "30.50"}, {"path": second, "total": "30.50"}]),
            ("count(*) AS n", [{"path": first, "n": stored[0]}, {"path": second, "n": stored[1]}]),
        ]
    )
    loaded = {
        first: _hook_row(first, 2) | {"rows_dropped": dropped[0]},
        second: _hook_row(second, 2) | {"rows_dropped": dropped[1]},
    }
    rows, summary = zip_ingest.reconcile(
        spark,
        "framework_dev",
        config,
        archive,
        manifest,
        update_id="zip-42",
        since=NOW,
        now=NOW,
        loaded_rows=lambda wanted: loaded,
    )
    return rows, summary, spark, (first, second)


def test_a_load_that_stores_fewer_rows_than_the_control_says_is_a_failure(tmp_path, volume):
    rows, summary, spark, (first, second) = _reconcile_stored(tmp_path, volume, stored=(2, 1))

    assert [r["status"] for r in rows] == ["PROCESSED", "FAILED"]
    message = rows[1]["error_message"]
    assert message.startswith("incomplete load: abs_01731.ctl says 2 row(s) for abs_01731.dat")
    assert "1 are stored in bronze and quarantine and 0 were dropped (1 in all" in message
    assert "the pipeline read 2" in message
    assert (rows[1]["recon_count"], rows[1]["recon_actual_count"]) == (2, 2)  # the figures stay
    assert summary["status"] == "FAILED"
    # a straight failure: that file's rows are taken out, and the good file is kept
    deletes = [sql for sql in spark.sql_seen if sql.startswith("DELETE")]
    assert deletes and all(second in sql and first not in sql for sql in deletes)
    assert rows[1]["rows_inserted"] == 0 and rows[0]["rows_inserted"] == 2


def test_a_load_that_stores_more_rows_than_the_control_says_is_a_failure_too(tmp_path, volume):
    rows, summary, _, _ = _reconcile_stored(tmp_path, volume, stored=(3, 2))

    assert [r["status"] for r in rows] == ["FAILED", "PROCESSED"]
    assert (
        "3 are stored in bronze and quarantine and 0 were dropped (3 in all"
        in (rows[0]["error_message"])
    )
    assert summary["status"] == "FAILED"


def test_rows_dropped_by_a_rule_are_part_of_a_complete_load(tmp_path, volume):
    # 1 stored and 1 dropped is the 2 rows the control says; a dropped row is not stored anywhere
    rows, summary, spark, _ = _reconcile_stored(tmp_path, volume, stored=(2, 1), dropped=(0, 1))

    assert [r["status"] for r in rows] == ["PROCESSED", "PROCESSED"]
    assert summary["status"] == "PROCESSED"
    assert not any(sql.startswith("DELETE") for sql in spark.sql_seen)


def test_an_incomplete_load_under_block_zip_takes_the_whole_zip_out(tmp_path, volume):
    rows, summary, spark, _ = _reconcile_stored(
        tmp_path, volume, stored=(2, 1), on_fail="block_zip"
    )

    assert [r["status"] for r in rows] == ["FAILED", "FAILED"]
    assert rows[0]["error_message"].startswith("zip blocked: another file failed (incomplete load")
    assert "every file of the zip taken out" in summary["error_message"]


# --------------------------------------------------------------- a sum is checked to 5 decimal places


@pytest.mark.parametrize(
    ("control", "file_sum", "agrees"),
    [
        ("30.50", "30.50", True),
        ("30.50", "30.500004", True),  # differs only after the 5th place
        ("30.50", "30.50001", False),  # differs at the 5th place
        ("30.50", "30.50004", False),
        ("30.50", "30.5", True),  # same value, fewer places
        ("30", "30.4", False),  # a control written to fewer places is not a looser check
        ("30.123456", "30.12345", True),  # 30.123456 rounds to 30.12346; the file to 30.12345? no
    ],
)
def test_a_sum_is_compared_to_five_decimal_places(control, file_sum, agrees):
    message = zip_ingest._sum_disagreement(control, Decimal(file_sum))

    if control == "30.123456":
        # both are rounded to 5 places first: 30.12346 against 30.12345 is a difference
        assert message and "30.12346" in message and "30.12345" in message
    else:
        assert (message == "") is agrees, message
    if not agrees:
        assert "compared to 5 decimal places" in message


def test_a_sum_far_larger_than_the_default_precision_still_compares():
    big = "123456789012345678901234567890.12345"

    assert zip_ingest._sum_disagreement(big, Decimal(big)) == ""
    assert "recon sum" in zip_ingest._sum_disagreement(big, Decimal(big) + Decimal("0.00001"))


def test_a_control_sum_that_is_off_in_the_fourth_decimal_refuses_the_delivery(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    members = {**CTL_ZIP, "abs_01730.ctl": ABS_CTL.replace("000000000030.50", "000000000030.5001")}

    rows = _refused(_Spark(), config, "abs_1.zip", members, volume)

    bad = {r["src_file_name"]: r for r in rows}["abs_01730.dat"]
    assert "recon sum: control 30.50010, file 30.50000" in bad["error_message"]


# ------------------------------------------------ the inbound folder is left ready for the next batch


def _already_extracted(config) -> dict:
    return {
        (config.pipeline_id, "abs_1.zip"): {"status": "PROCESSED", "message": "", "extracted": True}
    }


def _dated_delivery(volume: Path, config, acks=("abs_01730.ctl.ok", "abs_01731.ctl.ok")) -> Path:
    dated = volume / "inbound" / "20261101"
    dated.mkdir(exist_ok=True)
    path = _arrived(_zip(dated, "abs_1.zip", CTL_ZIP), timedelta(minutes=10))
    for name in acks:
        (dated / name).write_text("")
    return path


def test_a_zip_refused_as_already_processed_takes_its_ok_and_control_files_with_it(
    tmp_path, volume
):
    """The first copy was taken; the same zip arrives again with its .ctl.ok. Nothing is left behind."""

    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n")
    config = _local(_table(tmp_path, spec), volume)
    path = _dated_delivery(volume, config)

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, _already_extracted(config))

    assert outcome.status == "FAILED" and outcome.message.startswith(zip_ingest.ALREADY)
    assert "acknowledgement file(s) moved with it: abs_01730.ctl.ok, abs_01731.ctl.ok" in (
        outcome.message
    )
    failed = volume / "_failed" / GRAIN
    assert _names(failed) == [
        "abs_01730.ctl",  # its control files, kept so the failed folder can be checked
        "abs_01730.ctl.ok",
        "abs_01731.ctl",
        "abs_01731.ctl.ok",
        "abs_1.zip",
    ]
    assert _names(volume / "inbound") == []  # not even the emptied date folder


def test_an_emptied_date_folder_is_removed_and_the_inbound_folder_is_kept(tmp_path, volume):
    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n")
    config = _local(_table(tmp_path, spec), volume)
    path = _dated_delivery(volume, config)
    (volume / "inbound" / "20261102").mkdir()  # someone else's empty folder: not ours to remove

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "PROCESSED"
    assert _names(volume / "_archive" / GRAIN) == WHOLE
    assert _names(volume / "inbound") == ["20261102"]


def test_a_date_folder_that_still_holds_a_waiting_delivery_is_kept(tmp_path, volume):
    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n")
    config = _local(_table(tmp_path, spec), volume)
    path = _dated_delivery(volume, config, acks=())  # no acknowledgement yet

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "FAILED"
    assert _names(volume / "inbound" / "20261101") == ["abs_1.zip"]


def test_an_acknowledgement_with_no_delivery_beside_it_is_reported_and_left(tmp_path, volume):
    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n")
    config = _local(_table(tmp_path, spec), volume)
    stale = volume / "inbound" / "20261101"
    stale.mkdir()
    (stale / "abs_01730.ctl.ok").write_text("")
    spark = _Spark()

    assert zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW) == []

    (row,) = _detail_rows(spark)
    assert row["status"] == "FAILED" and row["src_file_name"] == "abs_01730.ctl.ok"
    assert row["error_message"].startswith("archive: not matched: abs_01730.ctl.ok is an ack")
    assert "no delivery beside it" in row["error_message"]
    assert (stale / "abs_01730.ctl.ok").is_file()  # reported, never deleted


def test_an_acknowledgement_beside_its_delivery_is_not_an_orphan(tmp_path, volume):
    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n")
    config = _local(_table(tmp_path, spec), volume)
    _dated_delivery(volume, config)

    assert zip_ingest.scan_inbound([config]).orphans == []


# ----------------------- a zip's ledger row is the parent of its files' rows, and says the same as them


def test_a_zip_with_several_files_is_one_parent_row_with_its_files_added_up(tmp_path, volume):
    config, archive, manifest = _extracted(tmp_path, volume)
    first, second = (m["path"] for m in manifest["tables"][config.pipeline_id])
    spark = _Spark(
        [("sum(value)", [{"path": first, "total": "30.50"}, {"path": second, "total": "30.50"}])]
    )
    loaded = {
        first: _hook_row(first, 2) | {"update_id": "upd-9"},
        second: _hook_row(second, 2) | {"update_id": "upd-9"},
    }

    rows, summary = zip_ingest.reconcile(
        spark,
        "framework_dev",
        config,
        archive,
        manifest,
        update_id="zip-42",
        since=NOW,
        now=NOW,
        loaded_rows=lambda wanted: loaded,
    )

    # each file says which zip it came from, under the same pipeline update as the zip's own row
    assert {r["src_object"] for r in rows} == {archive}
    assert {r["update_id"] for r in rows} == {summary["update_id"]} == {"upd-9"}
    # the parent is the files added up, in every count and every recon figure
    for key in ("rows_read", "rows_inserted", "rows_quarantined", "rows_dropped"):
        assert summary[key] == sum(r[key] for r in rows), key
    assert (summary["rows_read"], summary["rows_inserted"]) == (4, 4)
    assert (summary["recon_count"], summary["recon_actual_count"]) == (4, 4)
    assert (summary["recon_sum"], summary["recon_actual_sum"]) == (
        Decimal("61.00"),
        Decimal("61.00"),
    )


def test_a_failed_file_is_in_the_parent_too_and_the_figures_still_add_up(tmp_path, volume):
    config, archive, manifest = _extracted(tmp_path, volume)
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
        loaded_rows=lambda wanted: {first: _hook_row(first, 2), second: _hook_row(second, 3)},
    )

    assert [r["status"] for r in rows] == ["PROCESSED", "FAILED"]
    assert summary["status"] == "FAILED"  # the worst of its files
    for key in ("rows_read", "rows_inserted", "rows_quarantined", "rows_dropped"):
        assert summary[key] == sum(r[key] for r in rows), key
    assert (summary["rows_inserted"], summary["rows_dropped"]) == (
        2,
        3,
    )  # kept 2; the other's 3 out


def test_a_refused_zip_and_its_files_agree_on_every_count(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    members = {**CTL_ZIP, "abs_01731.ctl": ABS_CTL.replace("000000002", "000000003")}
    spark = _Spark()

    rows = _refused(spark, config, "abs_1.zip", members, volume)

    parent = next(r for r in rows if r["src_file_name"] == "abs_1.zip")
    files = [r for r in rows if r["src_file_name"] != "abs_1.zip"]
    assert len(files) == 2
    # the file that did not match was read (its 2 rows counted) and none of it was kept
    bad = next(r for r in files if r["src_file_name"] == "abs_01731.dat")
    assert (bad["rows_read"], bad["rows_inserted"], bad["rows_dropped"]) == (2, 0, 2)
    # the zip's row counts no rows (the files' rows have them); its recon figures are theirs added up
    for key in ("rows_read", "rows_inserted", "rows_quarantined", "rows_dropped"):
        assert parent[key] == 0, key
    assert parent["recon_count"] == sum(r["recon_count"] for r in files)
    assert parent["recon_actual_count"] == sum(r["recon_actual_count"] or 0 for r in files)
    # the zip task's own id: no pipeline update exists for a delivery refused before the load
    assert {r["update_id"] for r in rows} == {"zip-42"}


def test_the_load_ledger_row_of_a_refused_zip_names_the_job_run_and_every_file(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    members = {**CTL_ZIP, "abs_01731.ctl": ABS_CTL.replace("000000002", "000000003")}
    spark = _Spark()

    _refused(spark, config, "abs_1.zip", members, volume)

    table, records = next((t, r) for t, r in spark.writes if t.endswith(".load_ledger"))
    assert table.endswith("framework_meta.load_ledger") and len(records) == 1
    from lakeflow_framework.pipeline_metrics import LEDGER_SCHEMA

    names = [column.split()[0] for column in LEDGER_SCHEMA.split(", ")]
    row = dict(zip(names, records[0], strict=False))
    assert row["job_run_id"] == "42" and row["update_id"] == "zip-42"
    assert (row["files_read"], row["files_failed"]) == (2, 2)
    assert (row["rows_read"], row["rows_dropped"]) == (4, 4)  # what the two files held, none kept


def test_a_sum_is_exact_so_the_ledger_shows_no_rounding_noise(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    spark = _Spark()

    zip_ingest._sums(spark, config, ["/v/a.dat"], NOW)

    assert "try_cast(`amount` AS DECIMAL(38,9))" in spark.sql_seen[0]  # never summed as a double


def test_a_zip_row_is_still_found_by_history_under_the_pipeline_update_id(tmp_path, volume):
    """A retry and a hold read zip rows by their message, not by a zip- update id."""

    spark = _Spark()

    zip_ingest.zip_history(spark, "framework_dev", ["files_things"])

    sql = spark.sql_seen[0]
    assert "error_message LIKE 'archive:%'" in sql and "update_id LIKE" not in sql


# --------------------------------------- two rows per file: the parent, and the file. A failure updates.


def _success_run(tmp_path, volume, monkeypatch):
    """A two-file delivery unpacked, and reconciled with everything loaded and matching."""

    config, outcome = _acknowledged_delivery(tmp_path, volume)
    first, second = (m.path for m in outcome.members)
    monkeypatch.setattr(zip_ingest, "_settle", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        zip_ingest,
        "_loaded_rows",
        lambda *args: {first: _hook_row(first, 2), second: _hook_row(second, 2)},
    )
    archive_row = {
        "dataflow": config.pipeline_id,
        "src_file_path": outcome.path,
        "src_file_name": "abs_1.zip",
        "status": "PROCESSED",
        "error_message": f"{zip_ingest.EXTRACTED}2 file(s) into x",
    }
    answers = [
        ("update_id = 'zip-42'", [archive_row]),
        ("sum(value)", [{"path": first, "total": "30.50"}, {"path": second, "total": "30.50"}]),
    ]
    return config, outcome, _Spark(answers)


def test_a_zip_that_loaded_and_reconciled_writes_nothing_after_the_load(
    tmp_path, volume, monkeypatch
):
    """Two rows mean it worked: the parent unpack wrote, and the file the pipeline wrote."""

    config, outcome, spark = _success_run(tmp_path, volume, monkeypatch)

    written = zip_ingest.reconcile_zips(
        spark, "framework_dev", [config], run_id="42", now=NOW, sleep=lambda s: None
    )

    assert written == [] and spark.appended == [] and _merges(spark) == []
    assert _names(volume / "_archive" / GRAIN) == WHOLE  # and the delivery stays where it was put


def test_the_parent_row_carries_what_unpack_verified_so_a_success_needs_no_other_row(
    tmp_path, volume
):
    config = _local(
        _table(tmp_path, _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n")), volume
    )
    path = _arrived(_zip(volume / "inbound", "abs_1.zip", CTL_ZIP), timedelta(minutes=10))
    for name in ("abs_01730.ctl.ok", "abs_01731.ctl.ok"):
        (volume / "inbound" / name).write_text("")
    spark = _Spark()

    zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)

    (parent,) = _detail_rows(spark)
    assert path.name == parent["src_file_name"] and parent["status"] == "PROCESSED"
    assert parent["error_message"].startswith("archive: extracted 2 file(s) into ")
    assert "verified against its control before loading: " in parent["error_message"]
    # the controls' figures and what the files held, added up: 2 files of 2 rows and 30.50 each
    assert (parent["recon_count"], parent["recon_actual_count"]) == (4, 4)
    assert (Decimal(str(parent["recon_sum"])), Decimal(str(parent["recon_actual_sum"]))) == (
        Decimal("61.00"),
        Decimal("61.00"),
    )
    assert (parent["rows_read"], parent["rows_inserted"]) == (0, 0)  # the files' counts


def test_a_file_that_fails_after_the_load_is_updated_in_place_with_its_details(
    tmp_path, volume, monkeypatch
):
    config, outcome, spark = _success_run(tmp_path, volume, monkeypatch)
    first, second = (m.path for m in outcome.members)
    # the pipeline read 3 rows of the second file, and the control said 2
    monkeypatch.setattr(
        zip_ingest,
        "_loaded_rows",
        lambda *args: {first: _hook_row(first, 2), second: _hook_row(second, 3)},
    )

    with pytest.raises(zip_ingest.ZipFailure, match="recon count: control 2, file 3"):
        zip_ingest.reconcile_zips(
            spark, "framework_dev", [config], run_id="42", now=NOW, sleep=lambda s: None
        )

    assert spark.appended == []  # nothing is added: rows are updated
    files, zip_row = _merges(spark)
    # the file row is found by the update that loaded it and its path, and only failure columns change
    assert "ON t.dataflow = s.dataflow AND t.update_id = s.update_id" in files
    assert "WHEN MATCHED THEN UPDATE SET recorded_at = s.recorded_at, status = s.status" in files
    assert "job_name = s." not in files and "update_id = s.update_id," not in files
    staged = _staged(spark, extra=("was_at",))
    assert staged["status"] == "FAILED" and staged["src_file_name"] == "abs_1.zip"


def test_a_failed_zip_keeps_reading_as_extracted_and_says_it_again_when_repaired(
    tmp_path, volume, monkeypatch
):
    """The 'extracted before' memory is kept by that prefix, and a repair run must not stack text."""

    config, outcome, spark = _success_run(tmp_path, volume, monkeypatch)
    first, second = (m.path for m in outcome.members)
    monkeypatch.setattr(
        zip_ingest,
        "_loaded_rows",
        lambda *args: {first: _hook_row(first, 2), second: _hook_row(second, 3)},
    )
    with pytest.raises(zip_ingest.ZipFailure):
        zip_ingest.reconcile_zips(
            spark, "framework_dev", [config], run_id="42", now=NOW, sleep=lambda s: None
        )
    once = _staged(spark, extra=("was_at",))["error_message"]

    assert once.startswith(zip_ingest.EXTRACTED) and once.count("; failed after the load: ") == 1
    assert zip_ingest._failed_message(once, "archive: 1 of 2 file(s) loaded and reconciled") == (
        zip_ingest._failed_message(
            once.split("; failed after the load: ")[0],
            "archive: 1 of 2 file(s) loaded and reconciled",
        )
    )


def test_a_failed_file_with_no_row_from_the_pipeline_gets_one(tmp_path, volume, monkeypatch):
    config, outcome, spark = _success_run(tmp_path, volume, monkeypatch)
    first, second = (m.path for m in outcome.members)
    monkeypatch.setattr(zip_ingest, "_loaded_rows", lambda *args: {first: _hook_row(first, 2)})

    with pytest.raises(zip_ingest.ZipFailure, match="not loaded"):
        zip_ingest.reconcile_zips(
            spark, "framework_dev", [config], run_id="42", now=NOW, sleep=lambda s: None
        )

    files, _ = _merges(spark)
    assert "WHEN NOT MATCHED THEN INSERT *" in files  # the MERGE inserts it when no row matches


# ------------------------ the pipeline's file row says which zip it came from, and what its control said


def test_the_pipeline_file_row_names_its_zip_and_its_control_figures_when_it_is_written(
    tmp_path, volume
):
    """So a file that loaded and reconciled is a whole row at once, with nothing written after it."""

    config, outcome = _acknowledged_delivery(tmp_path, volume)
    first, second = (m.path for m in outcome.members)
    items = [
        {"src_file_path": "dbfs:" + first, "rows_read": 2, "status": "PROCESSED"},
        {"src_file_path": second, "rows_read": 2, "status": "PROCESSED"},
        {
            "src_file_path": "/Volumes/c/s/v/other/20261101/x.csv",
            "rows_read": 9,
            "status": "PROCESSED",
        },
    ]

    zip_ingest.describe_zip_files(config.pipeline_id, items)

    one = items[0]
    assert one["src_object"] == outcome.path  # the zip it came from
    assert (one["recon_where"], one["recon_source"]) == ("file", "abs_01730.ctl")
    assert (one["recon_count"], one["recon_sum"]) == (2, "30.50")
    assert one["recon_actual_count"] == 2  # what the pipeline read
    assert one["recon_actual_sum"] == "30.50"  # what the file held when it was checked
    assert items[1]["recon_source"] == "abs_01731.ctl"
    assert "src_object" not in items[2]  # a file from no zip is left as it is


def test_a_file_of_another_table_is_not_described_by_a_zip_that_holds_a_file_of_that_name(
    tmp_path, volume
):
    config, outcome = _acknowledged_delivery(tmp_path, volume)
    items = [{"src_file_path": outcome.members[0].path, "rows_read": 2, "status": "PROCESSED"}]

    zip_ingest.describe_zip_files("some_other_table", items)

    assert "src_object" not in items[0]


def test_the_detail_row_the_pipeline_writes_has_the_recon_columns(tmp_path, volume):
    from lakeflow_framework.pipeline_metrics import DETAIL_COLUMNS, RECON_COLUMNS, file_records

    config, outcome = _acknowledged_delivery(tmp_path, volume)
    item = {
        "src_file_path": outcome.members[0].path,
        "src_file_name": "abs_01730.dat",
        "status": "PROCESSED",
        "rows_read": 2,
        "rows_inserted": 2,
    }
    zip_ingest.describe_zip_files(config.pipeline_id, [item])
    row = {
        "update_id": "upd-1",
        "dataflow": config.pipeline_id,
        "job_name": "j",
        "layer": "bronze",
        "target_table": "t",
        "_files": [item],
    }

    (record,) = file_records([row], NOW)

    made = dict(zip(DETAIL_COLUMNS, record, strict=True))
    assert tuple(RECON_COLUMNS) == zip_ingest.RECON_COLUMNS
    assert made["src_object"] == outcome.path and made["status"] == "PROCESSED"
    assert (made["rows_read"], made["rows_inserted"]) == (2, 2)
    assert (made["recon_where"], made["recon_source"], made["recon_count"]) == (
        "file",
        "abs_01730.ctl",
        2,
    )
    assert (made["recon_sum"], made["recon_actual_sum"]) == (Decimal("30.50"), Decimal("30.50"))
    assert made["recon_actual_count"] == 2


def test_a_file_with_no_zip_has_empty_recon_columns_in_its_detail_row():
    from lakeflow_framework.pipeline_metrics import DETAIL_COLUMNS, file_records

    row = {
        "update_id": "upd-1",
        "dataflow": "t",
        "job_name": "j",
        "layer": "bronze",
        "target_table": "t",
        "_files": [
            {"src_file_path": "/Volumes/c/s/v/a.csv", "status": "PROCESSED", "rows_read": 3}
        ],
    }

    (record,) = file_records([row], NOW)

    made = dict(zip(DETAIL_COLUMNS, record, strict=True))
    assert [made[c] for c in zip_ingest.RECON_COLUMNS] == ["none", "", 0, 0, 0, 0] and made[
        "rows_read"
    ] == 3


def test_a_zip_with_one_file_is_two_rows_and_a_failure_changes_those_two(
    tmp_path, volume, monkeypatch
):
    """The whole story for one file: the parent from unpack, the file from the pipeline, and nothing
    after the load. Fail it, and the same two rows change."""

    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h, of: control}\n")
    config = _local(_table(tmp_path, spec), volume)
    _arrived(
        _zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT, "abs_01730.ctl": ABS_CTL}),
        timedelta(minutes=10),
    )
    (volume / "inbound" / "abs_01730.ctl.ok").write_text("")
    spark = _Spark()

    (outcome,) = zip_ingest.unpack_zips(spark, "framework_dev", [config], run_id="42", now=NOW)
    (parent,) = _detail_rows(spark)  # 1 row, for the zip
    data = outcome.members[0].path
    hook_item = {
        "src_file_path": data,
        "src_file_name": "abs_01730.dat",
        "status": "PROCESSED",
        "rows_read": 2,
        "rows_inserted": 2,
    }
    zip_ingest.describe_zip_files(
        config.pipeline_id, [hook_item]
    )  # what the pipeline writes: 1 row

    assert parent["status"] == "PROCESSED" and parent["rows_read"] == 0
    assert (parent["recon_count"], parent["recon_actual_count"]) == (2, 2)
    assert hook_item["recon_source"] == "abs_01730.ctl" and hook_item["src_object"] == outcome.path

    # the reconcile task, with everything loaded and matching, writes nothing
    monkeypatch.setattr(zip_ingest, "_settle", lambda *a, **k: None)
    monkeypatch.setattr(zip_ingest, "_loaded_rows", lambda *a: {data: _hook_row(data, 2)})
    archive_row = {**parent, "dataflow": config.pipeline_id, "src_file_path": outcome.path}
    answers = [
        ("update_id = 'zip-42'", [archive_row]),
        ("sum(value)", [{"path": data, "total": "30.50"}]),
    ]
    after = _Spark(answers)
    zip_ingest.reconcile_zips(
        after, "framework_dev", [config], run_id="42", now=NOW, sleep=lambda s: None
    )
    assert after.appended == [] and _merges(after) == []


# ------------------------------------------------ every ledger field has a value, and ids agree


def test_the_job_run_is_stamped_on_the_pipelines_own_ledger_row_only_where_empty():
    spark = _Spark()

    zip_ingest._stamp_job_run(spark, "framework_dev", "42", {"abs": {"u-2", "u-1"}, "none": set()})

    (statement,) = [s for s in spark.sql_seen if s.startswith("UPDATE")]
    assert "SET job_run_id = '42'" in statement
    assert "dataflow = 'abs'" in statement and "IN ('u-1', 'u-2')" in statement
    assert statement.endswith("(job_run_id IS NULL OR job_run_id = '')")


def test_who_it_runs_as_is_asked_once_and_empty_when_it_cannot_be_asked():
    from lakeflow_framework.pipeline_metrics import effective_run_as

    class Asked:
        calls = 0

        def sql(self, text):
            Asked.calls += 1
            return _Result([("svc",)])

    class Broken:
        def sql(self, text):
            raise RuntimeError("no")

    asked = Asked()
    assert effective_run_as(asked) == "svc" and effective_run_as(asked) == "svc"
    assert Asked.calls == 1
    assert effective_run_as(Broken()) == ""


def test_a_refused_zips_ledger_row_has_source_kind_run_as_and_job_run(tmp_path, volume):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    outcome = zip_ingest.Outcome(
        config.pipeline_id, "a.zip", "/v/inbound/a.zip", "FAILED", "bad", "20261201"
    )

    row = zip_ingest._ledger_row(config, outcome, "zip-42", NOW, run_as="me")

    assert row["source_kind"] == (config.source_kind or "volume_files")
    assert row["run_as"] == (config.run_as or "me") and row["job_run_id"] == "42"


def test_a_delivery_the_load_already_parked_still_fails_for_its_real_reason(
    tmp_path, volume, monkeypatch
):
    """A fail rule blocked a file, the load parked the whole delivery in _failed, and only then did
    the recon task run: it must still find the manifest, fail for what the load said, and not say
    the manifest is missing."""

    config, outcome = _acknowledged_delivery(tmp_path, volume)
    zip_ingest.park_delivery_of(config, "dbfs:" + outcome.members[0].path)
    monkeypatch.setattr(zip_ingest, "_settle", lambda *args, **kwargs: None)
    monkeypatch.setattr(zip_ingest, "_loaded_rows", lambda *args: {})
    archive_row = {
        "dataflow": config.pipeline_id,
        "src_file_path": outcome.path,
        "src_file_name": "abs_1.zip",
        "status": "PROCESSED",
        "error_message": f"{zip_ingest.EXTRACTED}2 file(s) into x",
    }
    spark = _Spark([("update_id = 'zip-42'", [archive_row])])

    with pytest.raises(zip_ingest.ZipFailure) as raised:
        zip_ingest.reconcile_zips(
            spark, "framework_dev", [config], run_id="42", now=NOW, sleep=lambda s: None
        )

    assert "manifest is missing" not in str(raised.value)
    assert _names(volume / "_failed" / GRAIN) == WHOLE
    parent = _staged(spark, extra=("was_at",))
    assert parent["status"] == "FAILED" and "_failed" in parent["src_file_path"]


def test_backfill_of_every_failed_zip_leaves_one_still_waiting_for_its_acknowledgement(
    tmp_path, volume
):
    spec = _acked(ABS_ZIP, "    acknowledge: {wait: 2h}\n")
    config = _local(_table(tmp_path, spec), volume)
    _arrived(_zip(volume / "inbound", "abs_1.zip", {"abs_01730.dat": ABS_DAT}), timedelta(hours=3))
    waiting = {
        "dataflow": config.pipeline_id,
        "src_file_name": "abs_1.zip",
        "status": "FAILED",
        "error_message": f"{zip_ingest.ACK_MISSING}abs_1.zip.OK did not arrive",
        "extracted": 0,
    }
    spark = _Spark([("ledger_detail_archive", [waiting])])

    files, plans = zip_ingest.prepare_backfill(
        spark, "framework_dev", config, "failed", (), run_id="b", now=NOW
    )

    assert plans == [] and (volume / "inbound" / "abs_1.zip").is_file()
    assert (volume / "things").exists() is False


def test_a_delivery_parked_when_refused_goes_back_whole_under_its_own_names(tmp_path, volume):
    """Refused before it was extracted, a delivery sits in _failed with no manifest and with
    timestamped names. Taking it back moves the control and acknowledgement files with it, under the
    names they came with."""

    config, outcome = _acknowledged_delivery(tmp_path, volume)
    archive = volume / "_archive" / GRAIN
    failed = volume / "_failed" / GRAIN
    failed.mkdir(parents=True)
    stamps = {"abs_1.zip": "20261202T042409079064", "abs_01730.ctl": "20261202T042409399415"}
    for entry in sorted(archive.iterdir()):
        if entry.suffix == ".json":
            entry.unlink()  # a delivery refused before extraction has no manifest
            continue
        stamp = stamps.get(entry.name, "20261202T042409275332")
        entry.rename(failed / f"{entry.name}.{stamp}")
    parked = failed / f"abs_1.zip.{stamps['abs_1.zip']}"

    target = zip_ingest._move_package(config, parked, "_archive", GRAIN)

    assert target == archive / "abs_1.zip"
    assert "abs_01730.ctl" in _names(archive) and "abs_01730.ctl.ok" in _names(archive)
    assert [n for n in _names(failed) if "abs_01731" in n or n.startswith("abs_1")] == []


def test_a_file_taken_out_after_the_load_fails_the_pipelines_own_ledger_row_too(
    tmp_path, volume, monkeypatch
):
    """The pipeline said COMPLETED; the recon then failed the file. The update's load_ledger row says
    FAILED too, so the run and its files agree."""

    config, outcome = _acknowledged_delivery(tmp_path, volume)
    monkeypatch.setattr(zip_ingest, "_settle", lambda *args, **kwargs: None)
    first = outcome.members[0].path
    monkeypatch.setattr(zip_ingest, "_loaded_rows", lambda *args: {first: _hook_row(first, 2)})
    archive_row = {
        "dataflow": config.pipeline_id,
        "src_file_path": outcome.path,
        "src_file_name": "abs_1.zip",
        "status": "PROCESSED",
        "error_message": f"{zip_ingest.EXTRACTED}2 file(s) into x",
    }
    spark = _Spark([("update_id = 'zip-42'", [archive_row])])

    with pytest.raises(zip_ingest.ZipFailure):
        zip_ingest.reconcile_zips(
            spark, "framework_dev", [config], run_id="42", now=NOW, sleep=lambda s: None
        )

    updates = [s for s in spark.sql_seen if s.startswith("UPDATE") and "load_ledger" in s]
    assert any(
        "target_status = 'FAILED'" in s and s.endswith("AND target_status <> 'FAILED'")
        for s in updates
    )


def _with_sums(path, loaded, quarantined, dropped, unparsable=0, **row):
    return {
        **_hook_row(path, 2),
        "sum_breakdown": {
            "loaded": Decimal(loaded),
            "quarantined": Decimal(quarantined),
            "dropped": Decimal(dropped),
            "unparsable": unparsable,
        },
        **row,
    }


def _reconcile_with(tmp_path, volume, make):
    config, archive, manifest = _extracted(tmp_path, volume)
    first, second = (m["path"] for m in manifest["tables"][config.pipeline_id])
    return zip_ingest.reconcile(
        _Spark(),
        "framework_dev",
        config,
        archive,
        manifest,
        update_id="zip-42",
        since=NOW,
        now=NOW,
        loaded_rows=lambda wanted: {first: make(first), second: make(second)},
    )


def test_loaded_quarantined_and_dropped_rows_that_add_up_to_the_control_reconcile(tmp_path, volume):
    """A dropped row is kept nowhere, so its amount comes from the load's own record of the file."""

    rows, summary = _reconcile_with(
        tmp_path, volume, lambda path: _with_sums(path, "20.50", "5.00", "5.00", status="WARNING")
    )

    assert summary["status"] == "WARNING"
    assert [r["status"] for r in rows] == ["WARNING", "WARNING"]
    assert all(r["recon_actual_sum"] == Decimal("30.50") for r in rows)
    assert rows[0]["sum_breakdown"]["dropped"] == Decimal("5.00")
    assert rows[0]["sum_breakdown"]["quarantined"] == Decimal("5.00")


def test_a_sum_that_does_not_add_up_says_how_the_rows_added_up(tmp_path, volume):
    rows, summary = _reconcile_with(
        tmp_path, volume, lambda path: _with_sums(path, "20.50", "0", "5.00")
    )

    assert summary["status"] == "FAILED"
    message = rows[0]["error_message"]
    assert message.startswith("recon sum: control 30.50000, file 25.50000")
    assert "loaded 20.50 + quarantined 0 + dropped 5.00" in message
    # taken out of the tables, all of its amount is dropped
    assert rows[0]["sum_breakdown"]["dropped"] == Decimal("25.50")
    assert rows[0]["sum_breakdown"]["loaded"] == 0


def test_a_value_that_is_not_a_number_fails_the_file_and_says_so(tmp_path, volume):
    rows, summary = _reconcile_with(
        tmp_path, volume, lambda path: _with_sums(path, "30.50", "0", "0", unparsable=1)
    )

    assert summary["status"] == "FAILED"
    assert "1 value(s) in amount of abs_01730.dat" in rows[0]["error_message"]
    assert "are not numbers, so the sum cannot be checked" in rows[0]["error_message"]


def test_a_file_blocked_by_a_fail_rule_fails_for_the_rule_not_the_figures(tmp_path, volume):
    rows, summary = _reconcile_with(
        tmp_path,
        volume,
        lambda path: _with_sums(
            path,
            "0",
            "5.00",
            "10.00",
            status="FAILED",
            error_message="blocked by fail rule(s): RISK_STATE",
        ),
    )

    assert rows[0]["error_message"] == "blocked by fail rule(s): RISK_STATE"
    assert summary["status"] == "FAILED"


def test_files_sql_adds_up_each_bucket_in_the_control_sum_column():
    from lakeflow_framework.pipeline import files_sql

    sql = files_sql("staged", [], sum_column="TWBTRG")

    for name in (
        "sum_loaded",
        "sum_quarantined",
        "sum_dropped",
        "sum_blocked",
        "sum_unparsable",
    ):  # the per-file dataset
        assert f"AS {name}" in sql
    assert "try_cast(`TWBTRG` AS DECIMAL(38,9))" in sql
    assert "sum_loaded" not in files_sql("staged", [])


def test_a_file_with_nothing_to_add_up_has_zeros_in_the_breakdown():
    from decimal import Decimal as D

    from lakeflow_framework.pipeline_metrics import breakdown_tuple, detail_value

    zero = D("0.000000000")
    assert breakdown_tuple(None) == (zero, zero, zero, 0)
    assert detail_value("sum_breakdown", None) == (zero, zero, zero, 0)
    assert breakdown_tuple({"dropped": "5.5"}) == (zero, zero, D("5.500000000"), 0)


def test_a_table_with_no_per_file_dataset_still_adds_up_its_sums_from_bronze_and_quarantine():
    from lakeflow_framework.pipeline_metrics import read_files_sql

    row = {
        "_file_load": True,
        "batch_id": "b1",
        "target_table": "c.s.bronze",
        "_quarantine_table": "c.s.qrntn",
        "_sum_column": "TWBTRG",
    }

    sql = read_files_sql(row)

    for name in ("sum_loaded", "sum_quarantined", "sum_unparsable"):
        assert f"AS {name}" in sql
    assert sql.count("try_cast(`TWBTRG` AS DECIMAL(38,9))") >= 3
    assert "try_cast" not in read_files_sql({**row, "_sum_column": ""})


def test_a_recorded_zero_breakdown_is_checked_against_the_tables_instead(tmp_path, volume):
    """An older pipeline records no sums, so zeros are not a figure to compare: the tables are."""

    config, archive, manifest = _extracted(tmp_path, volume)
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
            first: _with_sums(first, "0", "0", "0"),
            second: _with_sums(second, "0", "0", "0"),
        },
    )

    assert summary["status"] == "PROCESSED"


# --------------------------------------------------------------------------------- business date


def _control(**kwargs):
    from lakeflow_framework.config import Control

    return Control(where="inline", line="last", count=3, **kwargs)


def test_the_business_date_is_read_from_the_control_in_the_format_it_is_written():
    footer = ["CLUB MARINE   ", "31/01/2021   ", "27631  "]
    assert zip_ingest._business_date(_control(date=2), footer, None, "last line") == "2021-01-31"

    file_control = _control(date="DLV_DATE", date_format="yyyyMMdd")
    header = ["FS", "DLV_DATE", "RECCOUNT"]
    row = ["0716", "20260926", "15"]
    assert zip_ingest._business_date(file_control, row, header, "control") == "2026-09-26"
    assert zip_ingest._business_date(_control(), footer, None, "last line") is None


def test_a_business_date_that_is_not_a_date_fails_the_file_and_says_what_it_found():
    with pytest.raises(
        zip_ingest._Refused, match=r"not a date written as dd/MM/yyyy: '2021-01-31'"
    ):
        zip_ingest._business_date(_control(date=2), ["x", "2021-01-31", "5"], None, "last line")


def test_a_control_that_says_it_is_another_file_is_refused_and_the_name_comes_from_the_spec():
    control = _control(name=1, name_value="club marine")
    zip_ingest._check_name(control, ["CLUB MARINE   ", "d", "5"], None, "last line")  # any case

    with pytest.raises(zip_ingest._Refused, match="says 'SOMEONE ELSE', not 'club marine'"):
        zip_ingest._check_name(control, ["SOMEONE ELSE", "d", "5"], None, "last line")


def test_the_business_date_and_name_checks_survive_the_spec_round_trip_and_are_validated(tmp_path):
    spec = TI_FILE.replace(
        "    glob",
        "    glob",
    )
    config = _table(
        tmp_path,
        spec
        + "    control: {where: inline, line: last, count: 3, date: 2, name: 1, name_value: CLUB}\n",
    )
    document = config.canonical()["source_to_raw"]["source"]["inbound"]["control"]
    assert document["date"] == 2 and document["name"] == 1 and document["name_value"] == "CLUB"
    with pytest.raises(ConfigValidationError, match="name and name_value go together"):
        _table(
            tmp_path / "b", spec + "    control: {where: inline, line: last, count: 3, name: 1}\n"
        )
    with pytest.raises(ConfigValidationError, match="date_format must use dd, MM and yyyy"):
        _table(
            tmp_path / "c",
            spec
            + "    control: {where: inline, line: last, count: 3, date: 2, date_format: foo}\n",
        )


def test_the_unpack_step_tells_the_pipeline_each_files_business_date_before_it_reads_it(
    tmp_path, volume
):
    config = _local(_table(tmp_path, ABS_ZIP), volume)
    members = [
        zip_ingest.Member(
            "a.dat", "/Volumes/c/s/v/things/20261202/a.dat", "file", business_date="2026-09-26"
        ),
        zip_ingest.Member("b.dat", "/Volumes/c/s/v/things/20261202/b.dat", "file"),
    ]
    spark = _Spark()

    zip_ingest.write_business_dates(spark, "framework_dev", config, members, NOW)

    ((name, records),) = spark.writes
    assert name.endswith("framework_meta.business_dates")
    assert [(r[0], r[1]) for r in records] == [(config.pipeline_id, members[0].path)]  # b has none
    assert records[0][2].isoformat() == "2026-09-26"


def test_a_ledger_row_with_no_business_date_takes_the_load_day():
    from lakeflow_framework.pipeline_metrics import file_records

    started = datetime(2026, 12, 2, 8, 0, tzinfo=UTC)
    base = {
        "update_id": "u",
        "dataflow": "d",
        "job_name": "j",
        "layer": "bronze",
        "target_table": "t",
        "started_at": started,
    }
    file = {"status": "PROCESSED", "src_file_path": "/p", "src_file_name": "p"}
    (kept,) = file_records(
        [{**base, "_files": [{**file, "load_business_date": "2021-01-31"}]}], started
    )
    (default,) = file_records([{**base, "_files": [file]}], started)

    from lakeflow_framework.pipeline_metrics import DETAIL_COLUMNS

    position = DETAIL_COLUMNS.index("load_business_date")
    assert kept[position].isoformat() == "2021-01-31"
    assert default[position] == started.date()


# ------------------------------------------------------------------ source.glob, short form


def _short(tmp_path, source: str, name: str = "a"):
    return _table(tmp_path / name, source)


def test_glob_is_the_file_name_of_a_plain_table_and_path_glob_still_works(tmp_path):
    new = _short(tmp_path, '  format: csv\n  glob: "TI_*.csv"\n', "new")
    old = _short(tmp_path, '  format: csv\n  path_glob: "TI_*.csv"\n', "old")

    assert new.path_glob == old.path_glob == "TI_*.csv"
    assert new.zip is None  # nothing about delivery changes for a plain table
    with pytest.raises(ConfigValidationError, match="glob, or its older name path_glob, not both"):
        _short(tmp_path, '  format: csv\n  glob: "a*.csv"\n  path_glob: "b*.csv"\n', "both")


def test_a_plain_file_with_an_ok_is_a_glob_and_an_acknowledge_under_source(tmp_path):
    short = _short(
        tmp_path, '  format: csv\n  glob: "TI_*.csv"\n  acknowledge: {wait: 2h}\n', "short"
    )
    long = _short(
        tmp_path,
        '  format: csv\n  inbound:\n    glob: "TI_*.csv"\n    acknowledge: {wait: 2h}\n',
        "long",
    )

    assert short.zip is not None and not short.zip.packed
    assert short.zip.glob == "TI_*.csv" and short.zip.acknowledge.wait.total_seconds() == 7200
    assert short.canonical() == long.canonical()  # the same table, written shorter


def test_a_zip_is_a_glob_for_the_zip_and_members_inside_it(tmp_path):
    short = _short(
        tmp_path,
        '  format: delimited\n  delimiter: "|"\n  glob: "abs_*.zip"\n'
        '  zip: {members: "abs_{token}.dat"}\n'
        "  control: {where: file, file: 'abs_{token}.ctl', count: RECCOUNT, sum: RECSUM, "
        "sum_column: amount}\n"
        "  acknowledge: {wait: 1h, of: control}\n",
        "short",
    )

    assert short.zip.packed and short.zip.glob == "abs_*.zip"
    assert short.zip.members == "abs_{token}.dat"
    assert short.zip.control.where == "file" and short.zip.acknowledge.of == "control"


def test_the_same_setting_in_two_places_is_refused(tmp_path):
    with pytest.raises(ConfigValidationError, match="set acknowledge once"):
        _short(
            tmp_path,
            '  format: csv\n  glob: "a*.csv"\n  acknowledge: {wait: 1h}\n'
            "  inbound: {acknowledge: {wait: 2h}}\n",
            "twice",
        )
    with pytest.raises(ConfigValidationError, match="set the file name once"):
        _short(
            tmp_path,
            '  format: csv\n  glob: "a*.csv"\n  inbound: {glob: "b*.csv"}\n',
            "twice_name",
        )
