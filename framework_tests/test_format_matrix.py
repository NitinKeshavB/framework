"""framework_examples/format_matrix: every file format with every quarantine style and schema evolution."""

from __future__ import annotations

import importlib.util
import shutil
from pathlib import Path

import pytest
import yaml

from lakeflow_framework.config import SCHEMA_EVOLUTION, validate_configs
from lakeflow_framework.ingestion import BUILD_DIR, generate
from lakeflow_framework.load import get_strategy
from lakeflow_framework.quality import compile_rules

ROOT = Path(__file__).resolve().parents[1] / "framework_examples" / "format_matrix"
SOURCE = ROOT / "sources" / "fmtdemo"
SPECS = SOURCE / "finance"
FORMATS = ("csv", "text", "fixed_width", "parquet", "avro", "excel")
SKIPPED = {("text", "add_new_columns"), ("fixed_width", "add_new_columns")}


def _builder():
    spec = importlib.util.spec_from_file_location("build_specs", ROOT / "build_specs.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _configs():
    return validate_configs(sorted(SPECS.glob("fmtdemo_*.yaml")), catalog="framework_dev")


def _style(config) -> str:
    if not config.rules:
        return "quarblock" if config.has_quarantine else "noquar"
    actions = {rule.action for rule in config.rules}
    return {
        frozenset({"quarantine"}): "rules_quar",
        frozenset({"drop"}): "rules_drop",
        frozenset({"warn"}): "rules_warn",
        frozenset({"fail"}): "rules_fail",
        frozenset({"quarantine", "fail"}): "rules_mixed",
    }[frozenset(actions)]


def test_the_files_on_disk_are_what_the_builder_writes():
    built = _builder().matrix()
    on_disk = {path.name: path.read_text(encoding="utf-8") for path in SPECS.glob("fmtdemo_*.yaml")}
    assert on_disk == built


def test_every_format_has_every_quarantine_style_and_every_evolution_it_can_take():
    found = {(c.file_format, _style(c), c.schema_evolution) for c in _configs()}
    styles = set(_builder().STYLES)
    expected = {
        (fmt, style, evolution)
        for fmt in FORMATS
        for style in styles
        for evolution in SCHEMA_EVOLUTION
        if (fmt, evolution) not in SKIPPED
    }
    assert found == expected


@pytest.mark.parametrize("config", _configs(), ids=lambda c: c.pipeline_id)
def test_a_spec_means_what_its_name_says(config):
    style = _style(config)
    assert config.has_quarantine == (style != "noquar")
    options = get_strategy("volume_files").options(config)
    if config.file_format == "fixed_width":
        # read as text and cut by column; evolution is the new_columns check, not an Auto Loader mode
        assert options["cloudFiles.format"] == "text"
        actions = {rule.name: rule.action for rule in compile_rules(config)}
        # none ignores the extra text, so there is nothing to check
        assert actions.get("new_columns") == {"rescue": "warn", "fail": "fail"}.get(
            config.schema_evolution
        )
    else:
        mode = SCHEMA_EVOLUTION[config.schema_evolution]
        assert options["cloudFiles.schemaEvolutionMode"] == mode
    assert config.pipeline_id.startswith(f"fmtdemo_{config.file_format}_{style}_")


def test_a_table_with_no_rules_and_no_block_has_no_quarantine_table():
    plain = [c for c in _configs() if _style(c) == "noquar"]
    assert plain and all(not c.has_quarantine for c in plain)


def test_the_matrix_generates_one_job(tmp_path: Path):
    shutil.copytree(SOURCE, tmp_path / "sources" / "fmtdemo")
    generate(tmp_path)
    document = yaml.safe_load(
        (tmp_path / BUILD_DIR / "resources" / "fmtdemo_daily.job.yml").read_text()
    )
    assert "fmtdemo_daily" in document["resources"]["jobs"]
