"""The zip examples in framework_examples/zip_formats: every file format with every recon it takes."""

from __future__ import annotations

import dataclasses
import os
import re
import shutil
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

from lakeflow_framework import zip_ingest
from lakeflow_framework.config import (
    INLINE_FORMATS,
    TOKEN,
    ConfigValidationError,
    validate_configs,
)
from lakeflow_framework.ingestion import BUILD_DIR, generate

EXAMPLES = Path(__file__).resolve().parents[1] / "framework_examples" / "zip_formats"
SOURCE = EXAMPLES / "sources" / "zipdemo"
SPECS = SOURCE / "finance"
FORMATS = ("csv", "delimited", "text", "fixed_width", "json", "parquet", "avro", "excel")
NOW = datetime(2026, 11, 1, 6, 0, tzinfo=UTC)


def _configs():
    return validate_configs(sorted(SPECS.glob("zipdemo_*.yaml")), catalog="framework_dev")


def _recon(config) -> str:
    control = config.zip.control
    if control.where == "inline":
        return control.line
    if control.where == "file":
        return "manifest" if control.file_column else "ctl"
    return "none"


def test_the_spec_guide_names_every_zip_and_control_option():
    from lakeflow_framework.config import _CONTROL_KEYS, _ZIP_KEYS

    guide = (EXAMPLES.parent / "SPEC_GUIDE.md").read_text(encoding="utf-8")
    missing = sorted(key for key in _ZIP_KEYS | _CONTROL_KEYS if f"`{key}`" not in guide)
    assert not missing, f"SPEC_GUIDE.md does not describe: {', '.join(missing)}"


def test_every_format_has_every_recon_it_can_take():
    found = {(c.file_format, _recon(c)) for c in _configs()}
    expected = {
        (fmt, recon)
        for fmt in FORMATS
        for recon in ("ctl", "manifest", "none", "first", "last")
        if recon not in ("first", "last") or fmt in INLINE_FORMATS
    }
    assert found == expected


def test_the_examples_generate_one_job_that_unpacks_and_reconciles(tmp_path: Path):
    shutil.copytree(SOURCE, tmp_path / "sources" / "zipdemo")
    generate(tmp_path)
    document = yaml.safe_load(
        (tmp_path / BUILD_DIR / "resources" / "zipdemo_daily.job.yml").read_text()
    )
    job = document["resources"]["jobs"]["zipdemo_daily"]
    tasks = {task["task_key"]: task for task in job["tasks"]}
    assert ["unpack_zips", "refresh_pipeline", "reconcile_zips"] == [
        key for key in tasks if key in {"unpack_zips", "refresh_pipeline", "reconcile_zips"}
    ]
    assert len(tasks["unpack_zips"]["spark_python_task"]["parameters"]) == 4 + len(_configs())


def _member(config) -> str:
    return config.zip.members.replace(TOKEN, "0001").replace("*", "20261101")


def _rows(config) -> str:
    """Two data rows, led by a header naming the sum column where the format has one."""

    if config.file_format in ("csv", "delimited") and config.header:
        d = config.delimiter
        return f"record_id{d}amount\nA00001{d}10.25\nA00002{d}20.25\n"
    if config.file_format == "json":
        return (
            '{"record_id": "A00001", "amount": 10.25}\n{"record_id": "A00002", "amount": 20.25}\n'
        )
    return "A00001     10.25\nA00002     20.25\n"


def _members(config) -> dict[str, bytes]:
    """A zip holding one data file this table takes, and its recon, as the spec describes."""

    control = config.zip.control
    name = _member(config)
    summed = control.sum is not None
    if config.file_format in INLINE_FORMATS and control.where == "inline":
        joiner = config.delimiter or " "
        recon = joiner.join(["T", "2", "30.50"] if summed else ["T", "2"]) + "\n"
        rows = _rows(config)
        body = recon + rows if control.line == "first" else rows + recon
        return {name: body.encode()}
    text_like = config.file_format in ("csv", "delimited", "json", "text", "fixed_width")
    files = {name: _rows(config).encode() if text_like else b"bytes the pipeline reads"}
    if control.where == "file":
        values = ["2", "30.50"] if summed else ["2"]
        header = ["RECCOUNT", "RECSUM"] if summed else ["RECCOUNT"]
        if control.file_column:
            header, values = [control.file_column, *header], [name, *values]
        ctl = control.file.replace(TOKEN, "0001")
        files[ctl] = ("|".join(header) + "\n" + "|".join(values) + "\n").encode()
    return files


@pytest.mark.parametrize("config", _configs(), ids=lambda c: c.pipeline_id)
def test_every_example_unpacks_a_zip_it_matches(tmp_path, monkeypatch, config):
    root = tmp_path / "vol"
    (root / "inbound").mkdir(parents=True)
    monkeypatch.setattr(zip_ingest, "volume_root", lambda path: root)
    config = dataclasses.replace(
        config, path=f"{root / config.path.rstrip('/').rsplit('/', 1)[1]}/"
    )
    path = root / "inbound" / config.zip.glob.replace("*", "20261101")
    with zipfile.ZipFile(path, "w") as archive:
        for member, data in _members(config).items():
            archive.writestr(member, data)

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "PROCESSED", outcome.message
    (member,) = outcome.members
    written = Path(member.path)
    assert written.parent.name == "20261101" and written.name == _member(config)
    if config.zip.control.where != "none":
        assert member.recon_count == 2
    if config.zip.control.sum is not None:
        assert member.recon_sum == "30.50"
    if config.zip.control.where == "inline":
        assert written.read_text() == _rows(config)


@pytest.mark.parametrize("folder", ["incoming", "landing/zips", "ZIPS-In", "abs zips"])
def test_a_team_can_name_the_folder_its_zips_land_in(tmp_path, monkeypatch, folder):
    """`inbound` is only the default: zip.folder takes any name (and a/b), and nothing else needs it."""

    (config,) = [c for c in _configs() if c.pipeline_id == "zipdemo_csv_ctl"]
    root = tmp_path / "vol"
    (root / folder).mkdir(parents=True)
    monkeypatch.setattr(zip_ingest, "volume_root", lambda path: root)
    config = dataclasses.replace(
        config,
        path=f"{root / 'csv_ctl'}/",
        zip=dataclasses.replace(config.zip, folder=folder),
    )
    path = root / folder / config.zip.glob.replace("*", "20261101")
    with zipfile.ZipFile(path, "w") as archive:
        for member, data in _members(config).items():
            archive.writestr(member, data)

    assert list(zip_ingest.find_zips([config])) == [path]
    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "PROCESSED", outcome.message
    assert (root / "_archive" / "20261101" / path.name).is_file()
    assert not path.exists()


GRAINS = {"day": "20261101", "minute": "202611010600", "month": "202611"}


@pytest.mark.parametrize("grain", sorted(GRAINS))
@pytest.mark.parametrize("packed", [True, False], ids=["zip", "plain file"])
def test_every_delivery_is_written_under_its_processed_date_folder(
    tmp_path, monkeypatch, grain, packed
):
    """<raw_path>/<yyyymmdd | yyyymmddhhmi | yyyymm>/..., so the volume shows when a file was taken."""

    pipeline = "zipdemo_csv_ctl" if packed else "ackdemo_inbound_regular"
    pool = [*_configs(), *_ack_configs()]
    (config,) = [c for c in pool if c.pipeline_id == pipeline]
    root = tmp_path / "vol"
    folder = "any_name_you_like"
    (root / folder).mkdir(parents=True)
    monkeypatch.setattr(zip_ingest, "volume_root", lambda path: root)
    config = dataclasses.replace(
        config,
        path=f"{root / 'extracted'}/",
        zip=dataclasses.replace(config.zip, folder=folder, grain=grain),
    )
    name = config.zip.glob.replace("*", "20261101")
    path = root / folder / name
    if packed:
        with zipfile.ZipFile(path, "w") as archive:
            for member, data in _members(config).items():
                archive.writestr(member, data)
    else:
        path.write_text("broker_id,amount\nB1,10.25\n")

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "PROCESSED", outcome.message
    stamp = GRAINS[grain]
    assert outcome.grain == stamp
    (member,) = outcome.members
    written = Path(member.path)
    assert written.parent == root / "extracted" / stamp
    assert written.is_file()
    assert not path.exists()  # taken out of the landing folder
    if packed:
        assert (root / "_archive" / stamp / name).is_file()
    else:
        # a plain file with nothing to strip is moved, not copied: the dated folder holds it
        assert written.read_text() == "broker_id,amount\nB1,10.25\n"


def _csv_ctl_with(tmp_path: Path, old: str, new: str) -> list[str]:
    spec = (SPECS / "zipdemo_csv_ctl.yaml").read_text().replace(old, new)
    assert new in spec
    folder = tmp_path / "zipdemo"
    shutil.copytree(SOURCE, folder, ignore=shutil.ignore_patterns("zipdemo_*.yaml"))
    (folder / "finance" / "spec.yaml").write_text(spec)
    with pytest.raises(ConfigValidationError) as raised:
        validate_configs([folder / "finance" / "spec.yaml"], catalog="framework_dev")
    return raised.value.errors


def test_the_zip_folder_and_the_raw_path_must_be_different_folders(tmp_path):
    errors = _csv_ctl_with(tmp_path, "raw_path: csv_ctl/", "raw_path: inbound/")
    assert any("must not hold the files the table reads" in e and "any names" in e for e in errors)


@pytest.mark.parametrize("folder", ["_hidden", ".hidden", "../up", "a//b"])
def test_a_zip_folder_cannot_be_hidden_or_leave_the_volume(tmp_path, folder):
    errors = _csv_ctl_with(tmp_path, "    glob: ", f'    folder: "{folder}"\n    glob: ')
    assert any(
        "zip.folder is a folder of the volume that does not start with _" in e for e in errors
    )


ACK_SOURCE = EXAMPLES / "sources" / "ackdemo"


def _ack_configs():
    return validate_configs(
        sorted((ACK_SOURCE / "finance").glob("ackdemo_*.yaml")), catalog="framework_dev"
    )


ACK_DELIVERIES = {
    "ackdemo_bpc_ctl_ok": (
        "BPC_GRP_260427_060000_1.ZIP",
        {
            "BCAB_GRP_PRD_260427_01730.dat": "SALES_UNIT|PRODUCT_CODE|TWBTRG\nV1|P1|10.25\nV2|P2|20.25\n",
            "BCAB_GRP_PRD_260427_01730.ctl": "FS|RECSUM|RECCOUNT\n0710|30.50|2\n",
        },
        ["BPC_GRP_260427_060000_1.ZIP.OK"],
    ),
    "ackdemo_zip_delivery_ok": (
        "CLAIMS_20261101.zip",
        {
            "claims_nsw.csv": "claim_id,amount\nC1,1.00\n",
            "claims_vic.csv": "claim_id,amount\nC2,2\n",
        },
        ["CLAIMS_20261101.zip.ok"],
    ),
    "ackdemo_zip_data_ok": (
        "POLICY_20261101.zip",
        {"policy_01.csv": "policy_id,premium\nP1,1.50\nP2,2.50\nT,2,4.00\n"},
        ["POLICY_20261101.zip.OK"],
    ),
    "ackdemo_zip_manifest_done": (
        "LEDGER_20261101.zip",
        {
            "ledger_a.json": '{"entry_id": "E1", "amount": 5}\n',
            "ledger.ctl": "FILE_NAME|RECCOUNT|RECSUM\nledger_a.json|1|5\n",
        },
        ["LEDGER_20261101.zip.done"],
    ),
    "ackdemo_zip_regular": (
        "BROKER_20261101.zip",
        {"a.csv": "broker_id,amount\nB1,1\n"},
        [],
    ),
    "ackdemo_ti_csv_ok": (
        "TI_20261101060000AU.csv",
        "txn_id,amount\nT1,1.00\n",
        ["TI_20261101060000AU.csv.OK"],
    ),
    "ackdemo_ti_csv_trailer_ok": (
        "TI_20261101060000NZ.csv",
        "txn_id,amount\nT1,1.00\nT2,2.00\nT,2,3.00\n",
        ["TI_20261101060000NZ.csv.OK"],
    ),
    "ackdemo_inbound_fixed_first": (
        "GL_20261101.txt",
        "H 2\nE00001     10.25\nE00002     20.25\n",
        [],
    ),
    "ackdemo_inbound_parquet_ok": ("RISK_20261101.parquet", b"PAR1", ["RISK_20261101.parquet.ok"]),
    "ackdemo_inbound_regular": ("BROKER_20261101.csv", "broker_id,amount\nB1,1.00\n", []),
    "ackdemo_inbound_rowcount": ("ROWCOUNT_20261101.parquet", b"PAR1", []),
    "ackdemo_finmwbnr_csv_last": (
        "finmwbnr_csv_last.20260425.160032",
        "policy_no,amount\nP1,1.00\nP2,2.00\nT,2,3.00\n",
        ["finmwbnr_csv_last.20260425.160032.OK"],
    ),
    "ackdemo_finmwbnr_csv_first": (
        "finmwbnr_csv_first.20260425.160032",
        "T,2,3.00\npolicy_no,amount\nP1,1.00\nP2,2.00\n",
        ["finmwbnr_csv_first.20260425.160032.OK"],
    ),
    "ackdemo_finmwbnr_delimited_last": (
        "finmwbnr_delimited_last.20260425.160032",
        "policy_no|amount\nP1|1.00\nP2|2.00\nT|2|3.00\n",
        ["finmwbnr_delimited_last.20260425.160032.OK"],
    ),
    "ackdemo_finmwbnr_delimited_first": (
        "finmwbnr_delimited_first.20260425.160032",
        "T|2|3.00\npolicy_no|amount\nP1|1.00\nP2|2.00\n",
        ["finmwbnr_delimited_first.20260425.160032.OK"],
    ),
}


def test_every_acknowledgement_example_has_a_sample_delivery():
    assert {c.pipeline_id for c in _ack_configs()} == set(ACK_DELIVERIES)


def test_the_acknowledgement_examples_generate_one_job_for_zips_and_plain_files(tmp_path: Path):
    shutil.copytree(ACK_SOURCE, tmp_path / "sources" / "ackdemo")
    generate(tmp_path)
    document = yaml.safe_load(
        (tmp_path / BUILD_DIR / "resources" / "ackdemo_half_hourly.job.yml").read_text()
    )
    tasks = {
        t["task_key"]: t for t in document["resources"]["jobs"]["ackdemo_half_hourly"]["tasks"]
    }
    taken = tasks["unpack_zips"]["spark_python_task"]["parameters"][4:]
    assert sorted(taken) == sorted(ACK_DELIVERIES)
    assert "reconcile_zips" in tasks


@pytest.mark.parametrize("config", _ack_configs(), ids=lambda c: c.pipeline_id)
def test_every_acknowledgement_example_waits_then_takes_its_delivery(tmp_path, monkeypatch, config):
    root = tmp_path / "vol"
    inbound = root / "inbound"
    inbound.mkdir(parents=True)
    monkeypatch.setattr(zip_ingest, "volume_root", lambda path: root)
    config = dataclasses.replace(
        config, path=f"{root / config.path.rstrip('/').rsplit('/', 1)[1]}/"
    )
    name, body, acks = ACK_DELIVERIES[config.pipeline_id]
    path = inbound / name
    if isinstance(body, dict):
        with zipfile.ZipFile(path, "w") as archive:
            for member, data in body.items():
                archive.writestr(member, data)
    else:
        path.write_bytes(body if isinstance(body, bytes) else body.encode())
    stamp = NOW.timestamp() - 60
    os.utime(path, (stamp, stamp))

    if acks:
        (waiting,) = zip_ingest.unpack_zip(path, [config], NOW, {})
        assert waiting.status == "FAILED" and all(
            a.upper() in waiting.message.upper() for a in acks
        )
        for ack in acks:
            (inbound / ack).write_text("")

    (outcome,) = zip_ingest.unpack_zip(path, [config], NOW, {})

    assert outcome.status == "PROCESSED", outcome.message
    assert not list(inbound.iterdir())  # the delivery and its acknowledgements all moved
    for member in outcome.members:
        assert Path(member.path).is_file()
        if config.zip.control.where != "none":
            assert member.recon_count is not None


@pytest.mark.parametrize("fmt", sorted(set(FORMATS) - INLINE_FORMATS))
def test_a_format_with_no_lines_cannot_take_an_inline_recon(tmp_path, fmt):
    spec = (SPECS / f"zipdemo_{fmt}_none.yaml").read_text()
    spec = re.sub(
        r"      where: none[^\n]*\n",
        "      where: inline\n      line: last\n      count: 2\n",
        spec,
    )
    assert "where: inline" in spec
    folder = tmp_path / "zipdemo"
    shutil.copytree(SOURCE, folder, ignore=shutil.ignore_patterns("zipdemo_*.yaml"))
    (folder / "finance" / "spec.yaml").write_text(spec)
    with pytest.raises(ConfigValidationError, match=f"needs a line format .* not {fmt}"):
        validate_configs([folder / "finance" / "spec.yaml"], catalog="framework_dev")
