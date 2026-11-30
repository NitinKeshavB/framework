"""The zip examples in framework_examples/zip_formats: every file format with every recon it takes."""

from __future__ import annotations

import dataclasses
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


def _members(config) -> dict[str, bytes]:
    """A zip holding one data file this table takes, and its recon, as the spec describes."""

    control = config.zip.control
    name = _member(config)
    summed = control.sum is not None
    if config.file_format in INLINE_FORMATS and control.where == "inline":
        joiner = config.delimiter or " "
        recon = joiner.join(["T", "2", "30.50"] if summed else ["T", "2"]) + "\n"
        rows = "A00001     10.25\nA00002     20.25\n"
        body = recon + rows if control.line == "first" else rows + recon
        return {name: body.encode()}
    files = {name: b"bytes the pipeline reads, whatever the format"}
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
    assert written.parent.name == "20261101" and written.name == f"{path.name}__{_member(config)}"
    if config.zip.control.where != "none":
        assert member.recon_count == 2
    if config.zip.control.sum is not None:
        assert member.recon_sum == "30.50"
    if config.zip.control.where == "inline":
        assert written.read_text() == "A00001     10.25\nA00002     20.25\n"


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
